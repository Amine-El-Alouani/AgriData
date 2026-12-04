import csv
import json
import ssl
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse
from io import BytesIO

from download_weather import history_window, main as download_weather_main, subtract_months
from simulator.parcels_generator import main as parcels_generator_main
from simulator.sensor_simulator import main as sensor_simulator_main


class ConfigurationDrivenInputsTests(unittest.TestCase):
    def test_history_window_uses_six_day_lag_and_calendar_months(self):
        self.assertEqual(
            history_window(date(2026, 12, 4)),
            (date(2026, 2, 28), date(2026, 11, 28)),
        )
        self.assertEqual(subtract_months(date(2025, 5, 31), 3), date(2025, 2, 28))

    def test_generators_use_arbitrary_configured_zone_and_culture(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            zones = root / "zones.csv"
            cultures = root / "cultures.csv"
            parcels = root / "parcels.csv"
            measures = root / "measures.csv"
            zones.write_text(
                "zone,lat,lon,climat\nvallee-nord,47.5,-2.1,océanique\n",
                encoding="utf-8",
            )
            cultures.write_text(
                "culture,seuil_humidite,eau_besoin_mm_jour\n"
                "sorgho,35,4.2\n",
                encoding="utf-8",
            )

            with patch(
                "sys.argv",
                [
                    "parcels_generator.py",
                    "--zones",
                    str(zones),
                    "--cultures",
                    str(cultures),
                    "--output",
                    str(parcels),
                ],
            ):
                parcels_generator_main()

            with patch(
                "sys.argv",
                [
                    "sensor_simulator.py",
                    "--zones",
                    str(zones),
                    "--cultures",
                    str(cultures),
                    "--parcels",
                    str(parcels),
                    "--output",
                    str(measures),
                    "--seed",
                    "1",
                ],
            ):
                sensor_simulator_main()

            with parcels.open(newline="", encoding="utf-8") as file:
                parcel = next(csv.DictReader(file))
            with measures.open(newline="", encoding="utf-8") as file:
                measure = next(csv.DictReader(file))
            self.assertEqual((parcel["zone"], parcel["culture"]), ("vallee-nord", "sorgho"))
            self.assertEqual(measure["parcel_id"], parcel["parcel_id"])
            self.assertTrue(15 <= float(measure["soil_moisture"]) <= 55)

    def test_weather_download_writes_one_csv_for_each_configured_zone(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            zones = root / "zones.csv"
            output = root / "meteo"
            zones.write_text(
                "zone,lat,lon,climat\n"
                "zone-a,12.5,-45.0,tropical\n"
                "zone-b,-22.0,130.0,aride\n",
                encoding="utf-8",
            )
            payload = {
                "daily": {
                    "time": ["2025-04-04"],
                    "temperature_2m_mean": [18.5],
                    "precipitation_sum": [1.2],
                    "shortwave_radiation_sum": [14.0],
                    "et0_fao_evapotranspiration": [3.1],
                }
            }
            requested_urls = []

            def fake_urlopen(request, timeout, context):
                requested_urls.append(request.full_url)
                self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
                self.assertTrue(context.check_hostname)
                return BytesIO(json.dumps(payload).encode("utf-8"))

            with patch(
                "sys.argv",
                [
                    "download_weather.py",
                    "--zones",
                    str(zones),
                    "--output",
                    str(output),
                    "--as-of",
                    "2026-01-10",
                ],
            ), patch("download_weather.urlopen", side_effect=fake_urlopen):
                download_weather_main()

            self.assertEqual(len(requested_urls), 2)
            first_query = parse_qs(urlparse(requested_urls[0]).query)
            self.assertEqual(first_query["start_date"], ["2025-04-04"])
            self.assertEqual(first_query["end_date"], ["2026-01-04"])
            self.assertEqual(first_query["latitude"], ["12.5"])
            with (output / "zone-a.csv").open(newline="", encoding="utf-8") as file:
                weather_row = next(csv.DictReader(file))
            self.assertEqual(
                weather_row,
                {
                    "zone": "zone-a",
                    "ts": "2025-04-04",
                    "temp": "18.5",
                    "rain": "1.2",
                    "radiation": "14.0",
                    "et0": "3.1",
                },
            )


if __name__ == "__main__":
    unittest.main()
