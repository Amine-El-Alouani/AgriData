"""Génération d'un lot de mesures à partir des référentiels configurables."""

import argparse
import calendar
import csv
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def subtract_months(timestamp: datetime, months: int) -> datetime:
    month_index = timestamp.year * 12 + timestamp.month - 1 - months
    year, month_zero_based = divmod(month_index, 12)
    month = month_zero_based + 1
    day = min(timestamp.day, calendar.monthrange(year, month)[1])
    return timestamp.replace(year=year, month=month, day=day)


def read_csv(path: Path, columns: set[str]) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames is None or not columns.issubset(reader.fieldnames):
            raise ValueError(f"{path} doit contenir les colonnes : {', '.join(sorted(columns))}")
        rows = list(reader)
    if not rows:
        raise ValueError(f"{path} ne contient aucune ligne de configuration.")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Simule des mesures pour les parcelles configurées.")
    parser.add_argument("--zones", type=Path, default=ROOT / "config" / "zones.csv")
    parser.add_argument("--cultures", type=Path, default=ROOT / "config" / "cultures.csv")
    parser.add_argument("--parcels", type=Path, default=ROOT / "data" / "raw" / "parcelles.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "data" / "raw" / "capteurs.csv")
    parser.add_argument("--sensors-per-parcel", type=int, default=1)
    parser.add_argument("--moisture-variation", type=float, default=20.0)
    parser.add_argument("--soil-temp-min", type=float, default=-10.0)
    parser.add_argument("--soil-temp-max", type=float, default=50.0)
    parser.add_argument("--history-days", type=int, default=0)
    parser.add_argument("--history-months", type=int, default=0)
    parser.add_argument("--interval-minutes", type=int, default=15)
    parser.add_argument("--outlier-rate", type=float, default=0.0005)
    parser.add_argument("--outage-rate", type=float, default=0.005)
    parser.add_argument("--seed", type=int)
    args = parser.parse_args()

    if args.sensors_per_parcel < 1:
        parser.error("--sensors-per-parcel doit être supérieur ou égal à 1.")
    if args.moisture_variation < 0:
        parser.error("--moisture-variation doit être positive ou nulle.")
    if args.soil_temp_min > args.soil_temp_max:
        parser.error("--soil-temp-min ne peut pas dépasser --soil-temp-max.")
    if (
        args.history_days < 0
        or args.history_months < 0
        or (args.history_days and args.history_months)
        or args.interval_minutes < 1
        or 1440 % args.interval_minutes
    ):
        parser.error("Choisir une durée historique positive et un intervalle qui divise 1440 minutes.")
    if not 0 <= args.outlier_rate <= 1 or not 0 <= args.outage_rate < 1:
        parser.error("Les taux d'anomalie et de panne doivent être compris entre 0 et 1.")

    zones = read_csv(args.zones, {"zone", "lat", "lon", "climat"})
    cultures = read_csv(args.cultures, {"culture", "seuil_humidite", "eau_besoin_mm_jour"})
    parcels = read_csv(args.parcels, {"parcel_id", "zone", "culture"})
    configured_zones: set[str] = set()
    for zone in zones:
        latitude, longitude = float(zone["lat"]), float(zone["lon"])
        if not zone["zone"] or zone["zone"] in configured_zones:
            raise ValueError("Chaque ligne de zones.csv doit avoir une zone unique et non vide.")
        if not -90 <= latitude <= 90 or not -180 <= longitude <= 180 or not zone["climat"]:
            raise ValueError(f"Configuration invalide pour la zone {zone['zone']!r}.")
        configured_zones.add(zone["zone"])

    moisture_thresholds: dict[str, float] = {}
    for culture in cultures:
        threshold = float(culture["seuil_humidite"])
        water_need = float(culture["eau_besoin_mm_jour"])
        if (
            not culture["culture"]
            or culture["culture"] in moisture_thresholds
            or not math.isfinite(threshold)
            or not math.isfinite(water_need)
            or not 0 <= threshold <= 100
            or water_need < 0
        ):
            raise ValueError(f"Configuration invalide pour la culture {culture['culture']!r}.")
        moisture_thresholds[culture["culture"]] = threshold

    if not configured_zones or not moisture_thresholds:
        raise ValueError("Les fichiers de zones et de cultures doivent contenir des lignes.")

    for parcel in parcels:
        if parcel["zone"] not in configured_zones:
            raise ValueError(f"Zone non configurée pour la parcelle {parcel['parcel_id']!r}.")
        if parcel["culture"] not in moisture_thresholds:
            raise ValueError(f"Culture non configurée pour la parcelle {parcel['parcel_id']!r}.")

    randomizer = random.Random(args.seed)
    end_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    history_start = None
    if args.history_days or args.history_months:
        end_time = end_time.replace(minute=(end_time.minute // args.interval_minutes) * args.interval_minutes)
        history_start = (
            subtract_months(end_time, args.history_months)
            if args.history_months
            else end_time - timedelta(days=args.history_days)
        )
        periods = int((end_time - history_start).total_seconds() // (args.interval_minutes * 60)) + 1
        timestamps = [history_start + timedelta(minutes=args.interval_minutes * index) for index in range(periods)]
    else:
        timestamps = [end_time]
    daily_rain: dict[tuple[str, str], float] = {}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "sensor_id",
                "parcel_id",
                "ts",
                "soil_moisture",
                "soil_temp",
                "irrigation_mm",
                "schema_version",
            ],
        )
        writer.writeheader()
        for parcel in parcels:
            threshold = moisture_thresholds[parcel["culture"]]
            water_need = float(next(culture["eau_besoin_mm_jour"] for culture in cultures if culture["culture"] == parcel["culture"]))
            lower = max(0.0, threshold - args.moisture_variation)
            upper = min(100.0, threshold + args.moisture_variation)
            for sensor_number in range(1, args.sensors_per_parcel + 1):
                moisture = randomizer.uniform(lower, upper)
                for timestamp in timestamps:
                    irrigation_mm = 0.0
                    seasonal_temperature = 17 + 9 * math.sin(2 * math.pi * (timestamp.timetuple().tm_yday - 80) / 365)
                    diurnal_temperature = 5 * math.sin(2 * math.pi * (timestamp.hour - 6) / 24)
                    if history_start is not None:
                        soil_temp = seasonal_temperature + diurnal_temperature + randomizer.gauss(0, 2)
                        rain_key = (parcel["zone"], timestamp.date().isoformat())
                        if rain_key not in daily_rain:
                            daily_rain[rain_key] = randomizer.uniform(0.2, 8.0) if randomizer.random() < 0.24 else 0.0
                        rain_effect = daily_rain[rain_key] * 0.35 if timestamp.hour == 0 and timestamp.minute == 0 else 0.0
                        if timestamp.hour == 6 and moisture < threshold:
                            irrigation_mm = min(water_need, max(0.0, (threshold - moisture) / 0.8))
                        drainage = 0.015 + max(soil_temp, 0) * 0.0007
                        moisture = min(
                            100.0,
                            max(0.0, moisture - drainage + rain_effect + irrigation_mm * 0.8 + randomizer.gauss(0, 0.12)),
                        )
                        if randomizer.random() < args.outage_rate:
                            continue
                    else:
                        moisture = randomizer.uniform(lower, upper)
                        soil_temp = randomizer.uniform(args.soil_temp_min, args.soil_temp_max)

                    if randomizer.random() < args.outlier_rate:
                        moisture = randomizer.choice([randomizer.uniform(-8, -0.1), randomizer.uniform(100.1, 110)])
                    if history_start is not None and randomizer.random() < args.outlier_rate:
                        soil_temp = randomizer.choice([randomizer.uniform(-20, -10.1), randomizer.uniform(60.1, 75)])
                    writer.writerow(
                        {
                            "sensor_id": f"{parcel['parcel_id']}-sensor-{sensor_number:03d}",
                            "parcel_id": parcel["parcel_id"],
                            "ts": timestamp.isoformat(timespec="seconds").replace("+00:00", "Z"),
                            "soil_moisture": f"{moisture:.2f}",
                            "soil_temp": f"{soil_temp:.2f}",
                            "irrigation_mm": f"{irrigation_mm:.2f}",
                            "schema_version": "2",
                        }
                    )


if __name__ == "__main__":
    main()
