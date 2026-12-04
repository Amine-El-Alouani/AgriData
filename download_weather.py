"""Téléchargement de l'historique météorologique Open-Meteo par zone."""

import argparse
import csv
import json
import os
import re
import ssl
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import certifi


ROOT = Path(__file__).resolve().parent
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
DAILY_FIELDS = (
    "temperature_2m_mean",
    "precipitation_sum",
    "shortwave_radiation_sum",
    "et0_fao_evapotranspiration",
)


def subtract_months(value: date, months: int) -> date:
    month_index = value.year * 12 + value.month - 1 - months
    year, month_zero_based = divmod(month_index, 12)
    month = month_zero_based + 1
    last_day = (date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)).day
    return date(year, month, min(value.day, last_day))


def history_window(today: date | None = None) -> tuple[date, date]:
    """Retourne début/fin : fin à J-6, début neuf mois calendaires plus tôt."""
    end = (today or date.today()) - timedelta(days=6)
    return subtract_months(end, 9), end


def read_zones(path: Path) -> list[dict[str, str]]:
    required = {"zone", "lat", "lon", "climat"}
    with path.open(newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames is None or not required.issubset(reader.fieldnames):
            raise ValueError(f"{path} doit contenir les colonnes : {', '.join(sorted(required))}")
        zones = list(reader)
    if not zones:
        raise ValueError(f"{path} ne contient aucune zone.")

    seen_names: set[str] = set()
    seen_filenames: set[str] = set()
    for zone in zones:
        name = zone["zone"].strip()
        if not name or name in seen_names:
            raise ValueError("Chaque ligne doit avoir un nom de zone unique et non vide.")
        seen_names.add(name)
        latitude, longitude = float(zone["lat"]), float(zone["lon"])
        if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
            raise ValueError(f"Coordonnées hors limites pour la zone {name!r}.")
        filename = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._-")
        if not filename or filename.casefold() in seen_filenames:
            raise ValueError(f"Le nom de fichier généré pour la zone {name!r} est vide ou ambigu.")
        seen_filenames.add(filename.casefold())
    return zones


def fetch_daily_weather(
    zone: dict[str, str],
    start: date,
    end: date,
    timeout: float,
    ssl_context: ssl.SSLContext,
) -> dict:
    query = urlencode(
        {
            "latitude": zone["lat"],
            "longitude": zone["lon"],
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "daily": ",".join(DAILY_FIELDS),
            "timezone": "auto",
        }
    )
    request = Request(f"{ARCHIVE_URL}?{query}", headers={"User-Agent": "AgriData/1.0"})
    with urlopen(request, timeout=timeout, context=ssl_context) as response:
        payload = json.load(response)

    daily = payload.get("daily")
    if not isinstance(daily, dict) or "time" not in daily:
        raise ValueError(f"Réponse Open-Meteo invalide pour la zone {zone['zone']!r}.")
    if not daily["time"]:
        raise ValueError(f"Aucune donnée météo retournée pour la zone {zone['zone']!r}.")
    if any(len(daily.get(field, [])) != len(daily["time"]) for field in DAILY_FIELDS):
        raise ValueError(f"Réponse Open-Meteo incomplète pour la zone {zone['zone']!r}.")
    return daily


def write_zone_csv(path: Path, zone_name: str, daily: dict) -> None:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["zone", "ts", "temp", "rain", "radiation", "et0"])
        writer.writeheader()
        for index, timestamp in enumerate(daily["time"]):
            writer.writerow(
                {
                    "zone": zone_name,
                    "ts": timestamp,
                    "temp": daily["temperature_2m_mean"][index],
                    "rain": daily["precipitation_sum"][index],
                    "radiation": daily["shortwave_radiation_sum"][index],
                    "et0": daily["et0_fao_evapotranspiration"][index],
                }
            )


def main() -> None:
    parser = argparse.ArgumentParser(description="Télécharge neuf mois d'historique météo par zone.")
    parser.add_argument("--zones", type=Path, default=ROOT / "config" / "zones.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "data" / "raw" / "meteo")
    parser.add_argument("--as-of", type=date.fromisoformat, help="Date de référence ISO (AAAA-MM-JJ).")
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument(
        "--ca-bundle",
        type=Path,
        default=Path(os.environ.get("SSL_CERT_FILE") or certifi.where()),
        help="Bundle CA PEM (par défaut : certifi, ou SSL_CERT_FILE si défini).",
    )
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout doit être supérieur à zéro.")

    ssl_context = ssl.create_default_context(cafile=str(args.ca_bundle))
    start, end = history_window(args.as_of)
    zones = read_zones(args.zones)
    args.output.mkdir(parents=True, exist_ok=True)
    for zone in zones:
        daily = fetch_daily_weather(zone, start, end, args.timeout, ssl_context)
        filename = re.sub(r"[^A-Za-z0-9._-]+", "_", zone["zone"].strip()).strip("._-")
        output_path = args.output / f"{filename}.csv"
        write_zone_csv(output_path, zone["zone"].strip(), daily)
        print(f"{zone['zone']}: {start} à {end} -> {output_path}")


if __name__ == "__main__":
    main()
