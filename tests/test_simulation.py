import csv
import json
import random
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from kafka_publisher import to_message
from parcels_generator import main as parcels_main
from sensor_simulator import main as simulator_main
from simcore import (Simulator, TICKS_PER_DAY, history_days, live_ticks, live_weather, load_config, load_weather,
                     read_last_state)

ROOT = Path(__file__).resolve().parents[1]


def write(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


class SimulationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        write(self.root / "zones.csv", "zone,lat,lon,climat\nza,40.0,-3.0,continental\nzb,37.0,-2.0,aride\n")
        write(self.root / "cultures.csv", "culture,seuil_humidite,eau_besoin_mm_jour\nble,35,3.0\nvigne,30,3.5\n")
        meteo = self.root / "meteo"
        meteo.mkdir()
        for zone in ("za", "zb"):
            lines = ["zone,ts,temp,rain,radiation,et0"]
            for day in range(1, 7):
                lines.append(f"{zone},2026-03-{day:02d},15.0,{8.0 if day == 3 else 0.0},12.0,{3.0 if day != 6 else ''}")
            write(meteo / f"{zone}.csv", "\n".join(lines) + "\n")

    def tearDown(self):
        self.tmp.cleanup()

    def run_main(self, func, *argv):
        with patch("sys.argv", ["x", *map(str, argv)]):
            func()

    def make_parcels(self, n):
        self.run_main(parcels_main, "--zones", self.root / "zones.csv", "--cultures", self.root / "cultures.csv",
                      "--output", self.root / "parcelles.csv", "--n-parcelles", n)
        with (self.root / "parcelles.csv").open(encoding="utf-8") as file:
            return list(csv.DictReader(file))

    def history(self, *extra):
        output = self.root / "history.csv"
        self.run_main(simulator_main, "--zones", self.root / "zones.csv", "--cultures", self.root / "cultures.csv",
                      "--parcels", self.root / "parcelles.csv", "--weather-dir", self.root / "meteo",
                      "--output", output, "--sensors-per-parcel", 2, "--seed", 1, *extra)
        with output.open(encoding="utf-8") as file:
            return list(csv.DictReader(file))

    def test_n_parcelles_exact_count_all_combinations_and_shared_farmers(self):
        rows = self.make_parcels(100)
        self.assertEqual(len(rows), 100)
        self.assertEqual({(r["zone"], r["culture"]) for r in rows}, {(z, c) for z in ("za", "zb") for c in ("ble", "vigne")})
        self.assertTrue(all(r["type_sol"] in ("sableux", "limoneux", "argileux") for r in rows))
        self.assertLess(len({r["exploitant"] for r in rows}), 100)  # un exploitant a plusieurs parcelles

    def test_history_is_sorted_weather_driven_and_has_realistic_anomalies(self):
        self.make_parcels(12)
        rows = self.history("--history-days", 5, "--outlier-rate", 0.02, "--duplicate-rate", 0.05)
        timestamps = [r["ts"] for r in rows]
        self.assertEqual(timestamps, sorted(timestamps))
        self.assertTrue(rows[0]["ts"].startswith("2026-03-02") and rows[-1]["ts"].startswith("2026-03-06"))
        self.assertTrue(10000 < len(rows) < 12500, len(rows))     # 12 x 2 x 96 x 5 = 11520 +/- pannes et doublons
        self.assertTrue(any(not 0 <= float(r["soil_moisture"]) <= 100 for r in rows))
        self.assertLess(len({(r["sensor_id"], r["ts"]) for r in rows}), len(rows))
        self.assertTrue(all(r["schema_version"] == "2" for r in rows))

    def test_rain_raises_moisture_and_dry_weather_lowers_it(self):
        parcels = self.make_parcels(4)
        _, culture_cfg = load_config(self.root / "zones.csv", self.root / "cultures.csv", self.root / "parcelles.csv")
        sim = Simulator(parcels, culture_cfg, 1, random.Random(0), outlier_rate=0, duplicate_rate=0, outage_rate=0)
        for parcel in sim.parcels:
            parcel.threshold = 0.0  # pas d'irrigation : on observe l'effet météo seul
            parcel.sensors[0].moisture = 30.0
        start = datetime(2026, 3, 1, tzinfo=timezone.utc)

        def moisture_after(weather_by_zone):
            for state in sim.parcels:
                state.sensors[0].moisture = 30.0
            for tod in range(TICKS_PER_DAY):
                sim.tick(start, tod, weather_by_zone)
            return [state.sensors[0].moisture for state in sim.parcels]

        dry = moisture_after({"za": (15.0, 0.0, 4.0), "zb": (15.0, 0.0, 4.0)})
        wet = moisture_after({"za": (15.0, 20.0, 4.0), "zb": (15.0, 20.0, 4.0)})
        self.assertTrue(all(d < 30.0 for d in dry))
        self.assertTrue(all(w > d for w, d in zip(wet, dry)))

    def test_irrigation_triggers_below_threshold_and_lifts_moisture(self):
        parcels = self.make_parcels(2)
        _, culture_cfg = load_config(self.root / "zones.csv", self.root / "cultures.csv", self.root / "parcelles.csv")
        sim = Simulator(parcels, culture_cfg, 2, random.Random(0), outlier_rate=0, duplicate_rate=0, outage_rate=0)
        parcel = sim.parcels[0]
        for sensor in parcel.sensors:
            sensor.moisture = parcel.threshold - 5
        rows = sim.tick(datetime(2026, 3, 1, 6, tzinfo=timezone.utc), 24, {"za": (15, 0, 0), "zb": (15, 0, 0)})
        mine = [r for r in rows if r["parcel_id"] == parcel.parcel_id]
        self.assertTrue(all(float(r["irrigation_mm"]) > 0 for r in mine))
        self.assertTrue(all(float(r["soil_moisture"]) > parcel.threshold for r in mine))

    def test_history_months_window_ends_on_last_weather_day(self):
        weather = load_weather(self.root / "meteo", {"za", "zb"})
        self.assertEqual(history_days(weather)[0], "2026-03-01")
        self.assertEqual(history_days(weather, days=2), ["2026-03-05", "2026-03-06"])
        self.assertEqual(len(history_days(weather, months=1)), 6)

    def test_live_ticks_follow_wall_clock_and_resume_from_history_state(self):
        parcels = self.make_parcels(4)
        self.history("--history-days", 2)
        _, culture_cfg = load_config(self.root / "zones.csv", self.root / "cultures.csv", self.root / "parcelles.csv")
        state = read_last_state(self.root / "history.csv")
        self.assertEqual(len(state), 8)
        self.assertTrue(all(0 <= v <= 100 for v in state.values()))
        sim = Simulator(parcels, culture_cfg, 2, random.Random(0), outlier_rate=0, duplicate_rate=0, outage_rate=0)
        sim.restore(state)
        for parcel in sim.parcels:
            for sensor in parcel.sensors:
                self.assertEqual(sensor.moisture, state[sensor.sensor_id])
        clock_values = iter([datetime(2026, 12, 12, 10, 7, 33, tzinfo=timezone.utc),
                             datetime(2026, 12, 12, 10, 22, 1, tzinfo=timezone.utc)])
        feed = live_ticks(sim, live_weather(load_weather(self.root / "meteo", {"za", "zb"}), {"za", "zb"}),
                          clock=lambda: next(clock_values))
        first_moment, first_rows = next(feed)
        second_moment, _ = next(feed)
        self.assertEqual((first_moment.hour, first_moment.minute), (10, 0))   # arrondi au pas de 15 min
        self.assertEqual((second_moment.hour, second_moment.minute), (10, 15))
        self.assertEqual(len(first_rows), 8)

    def test_kafka_message_matches_the_json_schema_contract(self):
        schema = json.loads((ROOT / "simulator" / "schemas" / "capteurs.schema.json").read_text(encoding="utf-8"))
        key, value = to_message("s1,p1,2026-03-01T00:00:00Z,31.20,12.5,0.00,2".split(","))
        message = json.loads(value)
        self.assertEqual(key, b"s1")
        self.assertEqual(set(message), set(schema["required"]))
        self.assertEqual(set(message), set(schema["properties"]))          # additionalProperties: false
        self.assertEqual(message["schema_version"], schema["properties"]["schema_version"]["const"])
        self.assertIsInstance(message["soil_moisture"], float)
        self.assertGreaterEqual(message["irrigation_mm"], schema["properties"]["irrigation_mm"]["minimum"])


if __name__ == "__main__":
    unittest.main()
