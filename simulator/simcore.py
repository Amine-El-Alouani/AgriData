"""Cœur de la simulation AgriData (partagé par sensor_simulator.py et kafka_publisher.py).

Modèle d'humidité du sol, par pas de 15 minutes :
    h(t+1) = h(t) - ETP(t) * besoin_culture * k_séchage + pluie(t) * k_sol + irrigation(t)
La pluie et l'ETP viennent de la météo réelle téléchargée (data/raw/meteo/<zone>.csv).
"""

import calendar
import csv
import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

TICK_MINUTES = 15
TICKS_PER_DAY = 96
SCHEMA_VERSION = "2"
FIELDS = ["sensor_id", "parcel_id", "ts", "soil_moisture", "soil_temp", "irrigation_mm", "schema_version"]

# Paramètres par type de sol : rétention de la pluie, vitesse de séchage, capacité au champ (%).
SOIL = {
    "sableux": {"k_rain": 0.5, "k_dry": 1.3, "field_capacity": 46.0},
    "limoneux": {"k_rain": 0.8, "k_dry": 1.0, "field_capacity": 54.0},
    "argileux": {"k_rain": 1.0, "k_dry": 0.8, "field_capacity": 60.0},
}
PCT_PER_MM_RAIN = 2.5   # % d'humidité gagnés par mm de pluie (avant k_sol)
PCT_PER_MM_ET = 0.9     # % d'humidité perdus par mm d'ETP
IRRIGATION_TICK = 24    # 06:00 : décision quotidienne d'irrigation


def read_csv(path: Path, columns: set[str]) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames is None or not columns.issubset(reader.fieldnames):
            raise ValueError(f"{path} doit contenir les colonnes : {', '.join(sorted(columns))}")
        rows = list(reader)
    if not rows:
        raise ValueError(f"{path} ne contient aucune ligne de configuration.")
    return rows


def fmt_ts(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def load_config(zones_path: Path, cultures_path: Path, parcels_path: Path):
    """Lit et valide zones, cultures et parcelles. Retourne (parcelles, config_cultures)."""
    zones = read_csv(zones_path, {"zone", "lat", "lon", "climat"})
    cultures = read_csv(cultures_path, {"culture", "seuil_humidite", "eau_besoin_mm_jour"})
    parcels = read_csv(parcels_path, {"parcel_id", "zone", "culture"})
    configured_zones: set[str] = set()
    for zone in zones:
        latitude, longitude = float(zone["lat"]), float(zone["lon"])
        if not zone["zone"] or zone["zone"] in configured_zones:
            raise ValueError("Chaque ligne de zones.csv doit avoir une zone unique et non vide.")
        if not -90 <= latitude <= 90 or not -180 <= longitude <= 180 or not zone["climat"]:
            raise ValueError(f"Configuration invalide pour la zone {zone['zone']!r}.")
        configured_zones.add(zone["zone"])

    culture_cfg: dict[str, dict[str, float]] = {}
    for culture in cultures:
        threshold = float(culture["seuil_humidite"])
        water_need = float(culture["eau_besoin_mm_jour"])
        if (
            not culture["culture"]
            or culture["culture"] in culture_cfg
            or not math.isfinite(threshold)
            or not math.isfinite(water_need)
            or not 0 <= threshold <= 100
            or water_need < 0
        ):
            raise ValueError(f"Configuration invalide pour la culture {culture['culture']!r}.")
        culture_cfg[culture["culture"]] = {"threshold": threshold, "need": water_need}

    if not configured_zones or not culture_cfg:
        raise ValueError("Les fichiers de zones et de cultures doivent contenir des lignes.")
    for parcel in parcels:
        if parcel["zone"] not in configured_zones:
            raise ValueError(f"Zone non configurée pour la parcelle {parcel['parcel_id']!r}.")
        if parcel["culture"] not in culture_cfg:
            raise ValueError(f"Culture non configurée pour la parcelle {parcel['parcel_id']!r}.")
    return parcels, culture_cfg


def load_weather(directory: Path, zones: set[str]) -> dict[str, dict[str, tuple[float, float, float]]]:
    """Charge <dossier>/<zone>.csv -> {zone: {jour: (température, pluie_mm, etp_mm)}}."""
    result: dict[str, dict[str, tuple[float, float, float]]] = {}
    for zone in sorted(zones):
        path = directory / f"{zone}.csv"
        if not path.exists():
            raise FileNotFoundError(f"Météo absente : {path}. Lance d'abord download_weather.py.")
        result[zone] = {
            row["ts"][:10]: (float(row["temp"] or 0), float(row["rain"] or 0), float(row["et0"] or 0))
            for row in read_csv(path, {"ts", "temp", "rain", "et0"})
        }
    return result


def common_days(weather: dict[str, dict[str, tuple[float, float, float]]]) -> list[str]:
    """Jours pour lesquels toutes les zones ont une météo."""
    return sorted(set.intersection(*(set(days) for days in weather.values())))


def et_weights() -> list[float]:
    """Répartition de l'ETP journalière sur 96 pas : nulle la nuit, maximale à midi."""
    raw = [max(0.0, math.sin(math.pi * (tick / 4 - 6) / 12)) for tick in range(TICKS_PER_DAY)]
    total = sum(raw)
    return [value / total for value in raw]


@dataclass
class Sensor:
    sensor_id: str
    moisture: float
    bias: float
    down_until: int = -1  # indice de pas jusqu'auquel le capteur est en panne


@dataclass
class ParcelState:
    parcel_id: str
    zone: str
    threshold: float
    need_factor: float
    k_rain: float
    k_dry: float
    field_capacity: float
    sensors: list[Sensor] = field(default_factory=list)


class Simulator:
    def __init__(self, parcels, culture_cfg, sensors_per_parcel: int, rng: random.Random,
                 outlier_rate: float = 0.005, duplicate_rate: float = 0.015, outage_rate: float = 0.005):
        self.rng = rng
        self.outlier_rate = outlier_rate
        self.duplicate_rate = duplicate_rate
        self.outage_rate = outage_rate  # probabilité par capteur et par jour de démarrer une panne
        self.weights = et_weights()
        self.parcels: list[ParcelState] = []
        for parcel in parcels:
            soil = SOIL.get(parcel.get("type_sol") or "limoneux", SOIL["limoneux"])
            cfg = culture_cfg[parcel["culture"]]
            state = ParcelState(
                parcel_id=parcel["parcel_id"], zone=parcel["zone"], threshold=cfg["threshold"],
                need_factor=max(0.2, cfg["need"] / 3.5), k_rain=soil["k_rain"], k_dry=soil["k_dry"],
                field_capacity=soil["field_capacity"],
            )
            low = min(cfg["threshold"] + 5, soil["field_capacity"])
            for number in range(1, sensors_per_parcel + 1):
                state.sensors.append(Sensor(
                    sensor_id=f"{parcel['parcel_id']}-sensor-{number:03d}",
                    moisture=rng.uniform(low, soil["field_capacity"]),
                    bias=rng.gauss(0, 1.0),
                ))
            self.parcels.append(state)

    def restore(self, last_moisture: dict[str, float]) -> None:
        for parcel in self.parcels:
            for sensor in parcel.sensors:
                if sensor.sensor_id in last_moisture:
                    sensor.moisture = last_moisture[sensor.sensor_id]

    def tick(self, moment: datetime, tick_index: int, weather: dict[str, tuple[float, float, float]]) -> list[dict]:
        """Avance d'un pas de 15 min. weather : zone -> (température, pluie mm/jour, ETP mm/jour)."""
        rng = self.rng
        tod = tick_index % TICKS_PER_DAY
        ts = fmt_ts(moment)
        rows: list[dict] = []
        for parcel in self.parcels:
            temp, rain, et0 = weather[parcel.zone]
            et_loss = et0 * self.weights[tod] * parcel.need_factor * parcel.k_dry * PCT_PER_MM_ET
            rain_gain = rain / TICKS_PER_DAY * parcel.k_rain * PCT_PER_MM_RAIN
            for sensor in parcel.sensors:
                sensor.moisture = min(parcel.field_capacity, max(0.0, sensor.moisture - et_loss + rain_gain))
            irrigation_mm = 0.0
            if tod == IRRIGATION_TICK:  # décision quotidienne sur l'humidité moyenne de la parcelle
                mean = sum(s.moisture for s in parcel.sensors) / len(parcel.sensors)
                if mean < parcel.threshold:
                    jump = max(0.0, parcel.field_capacity - 3 - mean)
                    for sensor in parcel.sensors:
                        sensor.moisture = min(parcel.field_capacity, sensor.moisture + jump)
                    irrigation_mm = jump / PCT_PER_MM_RAIN
            soil_temp = temp + 3.0 * math.sin(2 * math.pi * (tod / 4 - 9) / 24)
            for sensor in parcel.sensors:
                if tick_index < sensor.down_until:
                    continue  # capteur en panne : aucun message
                if tod == 0 and rng.random() < self.outage_rate:
                    sensor.down_until = tick_index + rng.randint(4, 48)
                    continue
                moisture = sensor.moisture + sensor.bias + rng.gauss(0, 0.3)
                temperature = soil_temp + rng.gauss(0, 0.4)
                if rng.random() < self.outlier_rate:
                    moisture = rng.choice([rng.uniform(-8, -0.5), rng.uniform(100.5, 140)])
                    if rng.random() < 0.3:
                        temperature = rng.choice([rng.uniform(-40, -12), rng.uniform(65, 90)])
                row = {"sensor_id": sensor.sensor_id, "parcel_id": parcel.parcel_id, "ts": ts,
                       "soil_moisture": f"{moisture:.2f}", "soil_temp": f"{temperature:.2f}",
                       "irrigation_mm": f"{irrigation_mm:.2f}", "schema_version": SCHEMA_VERSION}
                rows.append(row)
                if rng.random() < self.duplicate_rate:
                    rows.append(dict(row))
        return rows


def subtract_months(moment: datetime, months: int) -> datetime:
    index = moment.year * 12 + moment.month - 1 - months
    year, month_zero = divmod(index, 12)
    month = month_zero + 1
    return moment.replace(year=year, month=month, day=min(moment.day, calendar.monthrange(year, month)[1]))


def history_days(weather, months: int = 0, days: int = 0) -> list[str]:
    """Jours à simuler : toute la météo commune, ou les N derniers mois / jours."""
    available = common_days(weather)
    if not available:
        raise ValueError("Aucun jour de météo commun à toutes les zones.")
    end = datetime.fromisoformat(available[-1])
    if months:
        start = subtract_months(end, months)
    elif days:
        start = end - timedelta(days=days - 1)
    else:
        return available
    return [day for day in available if day >= start.strftime("%Y-%m-%d")]


def read_last_state(path: Path, tail_bytes: int = 400_000) -> dict[str, float]:
    """Dernière humidité valide par capteur, lue en fin de fichier (le CSV est trié par ts)."""
    last: dict[str, float] = {}
    with path.open("rb") as file:
        file.seek(0, 2)
        size = file.tell()
        file.seek(max(0, size - tail_bytes))
        lines = file.read().decode("utf-8", errors="ignore").splitlines()[1:]  # 1re ligne éventuellement tronquée
    for line in lines:
        parts = line.split(",")
        if len(parts) >= 4:
            try:
                value = float(parts[3])
            except ValueError:
                continue
            if 0 <= value <= 100:
                last[parts[0]] = value
    return last


def live_weather(weather, zones, days: int = 7) -> dict[str, tuple[float, float, float]]:
    """Météo « temps réel » : moyennes des derniers jours disponibles (la pluie est tirée au hasard)."""
    result = {}
    for zone in zones:
        values = [weather[zone][day] for day in sorted(weather[zone])[-days:]]
        result[zone] = (sum(v[0] for v in values) / len(values), 0.0, sum(v[2] for v in values) / len(values))
    return result


def live_ticks(simulator: Simulator, base_weather: dict[str, tuple[float, float, float]], clock=None):
    """Générateur infini : un pas par appel, horodaté à l'heure réelle (arrondie à 15 min)."""
    clock = clock or (lambda: datetime.now(timezone.utc))
    weather = dict(base_weather)
    tick_index = 0
    current_day = None
    while True:
        now = clock()
        moment = now.replace(minute=(now.minute // TICK_MINUTES) * TICK_MINUTES, second=0, microsecond=0)
        if current_day != moment.date():
            current_day = moment.date()
            for zone, (temp, _, et0) in base_weather.items():
                rain = simulator.rng.uniform(2, 15) if simulator.rng.random() < 0.15 else 0.0
                weather[zone] = (temp, rain, et0)
        tick_index += (moment.hour * 4 + moment.minute // 15 - tick_index) % TICKS_PER_DAY  # recalage sur l'heure du jour
        yield moment, simulator.tick(moment, tick_index, weather)
        tick_index += 1
