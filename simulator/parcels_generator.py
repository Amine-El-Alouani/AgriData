"""Génération de parcelles à partir des référentiels configurables."""

import argparse
import csv
import math
import random
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOILS = ["sableux", "limoneux", "argileux"]
FIRST_NAMES = ["Alice", "Bruno", "Chloé", "David", "Elena", "Farid", "Greta", "Hugo", "Inès", "Jorge",
               "Karim", "Laura", "Marco", "Nadia", "Oscar", "Paula", "Quentin", "Rosa", "Samir", "Tania"]
LAST_NAMES = ["Martin", "Garcia", "Lopez", "Moreau", "Rossi", "Haddad", "Silva", "Bernard", "Costa",
              "Dubois", "Fernandez", "Girard", "Hernandez", "Ibrahim", "Lambert", "Navarro", "Petit", "Roche"]
JITTER_DEG = 0.05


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
    parser = argparse.ArgumentParser(description="Génère les parcelles depuis les fichiers de configuration.")
    parser.add_argument("--zones", type=Path, default=ROOT / "config" / "zones.csv")
    parser.add_argument("--cultures", type=Path, default=ROOT / "config" / "cultures.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "data" / "raw" / "parcelles.csv")
    parser.add_argument("--parcels-per-combination", type=int, default=1)
    parser.add_argument("--n-parcelles", type=int, default=None,
                        help="Nombre total de parcelles (ex. 100) ; remplace --parcels-per-combination.")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if args.parcels_per_combination < 1:
        parser.error("--parcels-per-combination doit être supérieur ou égal à 1.")
    if args.n_parcelles is not None and args.n_parcelles < 1:
        parser.error("--n-parcelles doit être supérieur ou égal à 1.")

    zones = read_csv(args.zones, {"zone", "lat", "lon", "climat"})
    cultures = read_csv(args.cultures, {"culture", "seuil_humidite", "eau_besoin_mm_jour"})
    seen_zones: set[str] = set()
    for zone in zones:
        if not zone["zone"] or zone["zone"] in seen_zones:
            raise ValueError("Chaque ligne de zones.csv doit avoir une zone unique et non vide.")
        seen_zones.add(zone["zone"])
        latitude, longitude = float(zone["lat"]), float(zone["lon"])
        if (
            not math.isfinite(latitude)
            or not math.isfinite(longitude)
            or not -90 <= latitude <= 90
            or not -180 <= longitude <= 180
        ):
            raise ValueError(f"Coordonnées hors limites pour la zone {zone['zone']!r}.")
        if not zone["climat"]:
            raise ValueError(f"Le climat de la zone {zone['zone']!r} est vide.")

    seen_cultures: set[str] = set()
    for culture in cultures:
        if not culture["culture"] or culture["culture"] in seen_cultures:
            raise ValueError("Chaque ligne de cultures.csv doit avoir une culture unique et non vide.")
        seen_cultures.add(culture["culture"])
        threshold = float(culture["seuil_humidite"])
        water_need = float(culture["eau_besoin_mm_jour"])
        if (
            not math.isfinite(threshold)
            or not math.isfinite(water_need)
            or not 0 <= threshold <= 100
            or water_need < 0
        ):
            raise ValueError(f"Paramètres hors limites pour la culture {culture['culture']!r}.")

    rng = random.Random(args.seed)
    combinations = [(z, c) for z in zones for c in cultures]
    if args.n_parcelles is None:
        chosen = [combo for combo in combinations for _ in range(args.parcels_per_combination)]
    else:  # toutes les combinaisons d'abord, puis tirage aléatoire du reste
        chosen = combinations[: args.n_parcelles]
        chosen += [rng.choice(combinations) for _ in range(args.n_parcelles - len(chosen))]
        rng.shuffle(chosen)
    # Un exploitant possède plusieurs parcelles (utile pour démontrer l'effacement RGPD).
    farmers = [f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)} {index:02d}"
               for index in range(max(3, len(chosen) // 4))]

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["parcel_id", "zone", "culture", "lat", "lon", "climat", "seuil_humidite",
                        "eau_besoin_mm_jour", "type_sol", "surface_ha", "exploitant"],
        )
        writer.writeheader()
        for number, (zone, culture) in enumerate(chosen, start=1):
            writer.writerow(
                {
                    "parcel_id": f"parcel-{number:06d}",
                    "zone": zone["zone"],
                    "culture": culture["culture"],
                    "lat": f"{float(zone['lat']) + rng.uniform(-JITTER_DEG, JITTER_DEG):.4f}",
                    "lon": f"{float(zone['lon']) + rng.uniform(-JITTER_DEG, JITTER_DEG):.4f}",
                    "climat": zone["climat"],
                    "seuil_humidite": culture["seuil_humidite"],
                    "eau_besoin_mm_jour": culture["eau_besoin_mm_jour"],
                    "type_sol": rng.choice(SOILS),
                    "surface_ha": f"{rng.uniform(2, 50):.1f}",
                    "exploitant": rng.choice(farmers),  # donnée personnelle fictive, pseudonymisée dans Silver
                }
            )


if __name__ == "__main__":
    main()
