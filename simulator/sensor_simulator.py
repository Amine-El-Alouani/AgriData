"""Génération d'un lot de mesures à partir des référentiels configurables."""

import argparse
import csv
import math
import random
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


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
    parser.add_argument("--seed", type=int)
    args = parser.parse_args()

    if args.sensors_per_parcel < 1:
        parser.error("--sensors-per-parcel doit être supérieur ou égal à 1.")
    if args.moisture_variation < 0:
        parser.error("--moisture-variation doit être positive ou nulle.")
    if args.soil_temp_min > args.soil_temp_max:
        parser.error("--soil-temp-min ne peut pas dépasser --soil-temp-max.")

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
    timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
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
                "schema_version",
            ],
        )
        writer.writeheader()
        for parcel in parcels:
            threshold = moisture_thresholds[parcel["culture"]]
            lower = max(0.0, threshold - args.moisture_variation)
            upper = min(100.0, threshold + args.moisture_variation)
            for sensor_number in range(1, args.sensors_per_parcel + 1):
                writer.writerow(
                    {
                        "sensor_id": f"{parcel['parcel_id']}-sensor-{sensor_number:03d}",
                        "parcel_id": parcel["parcel_id"],
                        "ts": timestamp,
                        "soil_moisture": f"{randomizer.uniform(lower, upper):.2f}",
                        "soil_temp": f"{randomizer.uniform(args.soil_temp_min, args.soil_temp_max):.2f}",
                        "schema_version": "1",
                    }
                )


if __name__ == "__main__":
    main()
