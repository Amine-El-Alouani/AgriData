"""Génération des mesures de capteurs à partir des référentiels configurables.

Sans option d'historique, écrit un seul lot (une mesure par capteur), comme avant.
Avec --history-months ou --history-days, simule des mesures toutes les 15 minutes à partir
de la météo réelle (data/raw/meteo/), triées par horodatage, prêtes à être rejouées dans Kafka.
"""

import argparse
import csv
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

from simcore import (FIELDS, SCHEMA_VERSION, TICK_MINUTES, TICKS_PER_DAY, Simulator, fmt_ts,
                     history_days, load_config, load_weather)

ROOT = Path(__file__).resolve().parents[1]


def write_snapshot(args, parcels, culture_cfg) -> None:
    randomizer = random.Random(args.seed)
    timestamp = fmt_ts(datetime.now(timezone.utc))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        for parcel in parcels:
            threshold = culture_cfg[parcel["culture"]]["threshold"]
            lower = max(0.0, threshold - args.moisture_variation)
            upper = min(100.0, threshold + args.moisture_variation)
            for number in range(1, args.sensors_per_parcel + 1):
                writer.writerow({
                    "sensor_id": f"{parcel['parcel_id']}-sensor-{number:03d}",
                    "parcel_id": parcel["parcel_id"],
                    "ts": timestamp,
                    "soil_moisture": f"{randomizer.uniform(lower, upper):.2f}",
                    "soil_temp": f"{randomizer.uniform(args.soil_temp_min, args.soil_temp_max):.2f}",
                    "irrigation_mm": "0.00",
                    "schema_version": SCHEMA_VERSION,
                })


def write_history(args, parcels, culture_cfg) -> None:
    zones = {parcel["zone"] for parcel in parcels}
    weather = load_weather(args.weather_dir, zones)
    days = history_days(weather, months=args.history_months, days=args.history_days)
    simulator = Simulator(parcels, culture_cfg, args.sensors_per_parcel, random.Random(args.seed),
                          outlier_rate=args.outlier_rate, duplicate_rate=args.duplicate_rate,
                          outage_rate=args.outage_rate)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    total = 0
    with args.output.open("w", newline="", encoding="utf-8") as out:
        writer = csv.DictWriter(out, fieldnames=FIELDS)
        writer.writeheader()
        tick_index = 0
        for day in days:  # boucle temps puis capteurs : le fichier est trié par ts
            midnight = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
            day_weather = {zone: weather[zone][day] for zone in zones}
            for tod in range(TICKS_PER_DAY):
                rows = simulator.tick(midnight + timedelta(minutes=TICK_MINUTES * tod), tick_index, day_weather)
                writer.writerows(rows)
                total += len(rows)
                tick_index += 1
    print(f"{total} mesures sur {len(days)} jours ({days[0]} -> {days[-1]}) écrites dans {args.output}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Simule des mesures pour les parcelles configurées.")
    parser.add_argument("--zones", type=Path, default=ROOT / "config" / "zones.csv")
    parser.add_argument("--cultures", type=Path, default=ROOT / "config" / "cultures.csv")
    parser.add_argument("--parcels", type=Path, default=ROOT / "data" / "raw" / "parcelles.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "data" / "raw" / "capteurs.csv")
    parser.add_argument("--weather-dir", type=Path, default=ROOT / "data" / "raw" / "meteo")
    parser.add_argument("--sensors-per-parcel", type=int, default=1)
    parser.add_argument("--moisture-variation", type=float, default=20.0, help="Mode lot : écart autour du seuil")
    parser.add_argument("--soil-temp-min", type=float, default=-10.0)
    parser.add_argument("--soil-temp-max", type=float, default=50.0)
    parser.add_argument("--history-days", type=int, default=0)
    parser.add_argument("--history-months", type=int, default=0)
    parser.add_argument("--outlier-rate", type=float, default=0.005)
    parser.add_argument("--duplicate-rate", type=float, default=0.015)
    parser.add_argument("--outage-rate", type=float, default=0.005, help="Probabilité de panne par capteur et par jour")
    parser.add_argument("--seed", type=int, help="Graine aléatoire (reproductibilité)")
    args = parser.parse_args()

    if args.sensors_per_parcel < 1:
        parser.error("--sensors-per-parcel doit être supérieur ou égal à 1.")
    if args.moisture_variation < 0:
        parser.error("--moisture-variation doit être positive ou nulle.")
    if args.soil_temp_min > args.soil_temp_max:
        parser.error("--soil-temp-min ne peut pas dépasser --soil-temp-max.")
    if args.history_days < 0 or args.history_months < 0 or (args.history_days and args.history_months):
        parser.error("Choisir --history-days ou --history-months (valeur positive), pas les deux.")
    for name in ("outlier_rate", "duplicate_rate", "outage_rate"):
        if not 0 <= getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} doit être compris entre 0 et 1.")

    parcels, culture_cfg = load_config(args.zones, args.cultures, args.parcels)
    if args.history_days or args.history_months:
        write_history(args, parcels, culture_cfg)
    else:
        write_snapshot(args, parcels, culture_cfg)


if __name__ == "__main__":
    main()
