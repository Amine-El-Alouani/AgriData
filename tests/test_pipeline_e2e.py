"""Test de bout en bout : simulateur -> messages Kafka (forme) -> Bronze -> silver.py -> gold.py.

Kafka et Delta ne sont pas disponibles en test : Bronze est écrit en Parquet (même colonnes que le vrai Bronze)
et les jobs tournent avec --format parquet. Toute la logique (règles, pseudonymisation, incrémental, doublons
entre lots, gold, cube) est exécutée pour de vrai.
"""

import csv
import json
import os
import random
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("great_expectations")
if shutil.which("java") is None:
    pytest.skip("Java est nécessaire pour Spark", allow_module_level=True)

from pyspark.sql import SparkSession, functions as F, types as T  # noqa: E402

import gold  # noqa: E402
import silver  # noqa: E402
from kafka_publisher import to_message  # noqa: E402
from parcels_generator import main as parcels_main  # noqa: E402
from publish_weather import to_message as weather_message  # noqa: E402
from sensor_simulator import main as simulator_main  # noqa: E402

BRONZE_SCHEMA = T.StructType([
    T.StructField("source", T.StringType()), T.StructField("message_key", T.StringType()),
    T.StructField("payload", T.StringType()), T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()), T.StructField("event_time", T.TimestampType()),
    T.StructField("ingested_at", T.TimestampType()),
])
DAYS = 4


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("e2e").config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    root = tmp_path_factory.mktemp("agridata")
    (root / "zones.csv").write_text("zone,lat,lon,climat\nza,40.0,-3.0,continental\nzb,37.0,-2.0,aride\n", encoding="utf-8")
    (root / "cultures.csv").write_text("culture,seuil_humidite,eau_besoin_mm_jour\nble,35,3.0\nmais,40,5.0\n", encoding="utf-8")
    meteo = root / "meteo"
    meteo.mkdir()
    rng = random.Random(3)
    for zone in ("za", "zb"):
        lines = ["zone,ts,temp,rain,radiation,et0"]
        for day in range(1, DAYS + 1):
            lines.append(f"{zone},2026-03-{day:02d},14.0,{rng.choice([0.0, 0.0, 6.0])},12.0,{rng.uniform(2, 5):.2f}")
        (meteo / f"{zone}.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    with patch("sys.argv", ["x", "--zones", str(root / "zones.csv"), "--cultures", str(root / "cultures.csv"),
                            "--output", str(root / "parcelles.csv"), "--n-parcelles", "6"]):
        parcels_main()
    with patch("sys.argv", ["x", "--zones", str(root / "zones.csv"), "--cultures", str(root / "cultures.csv"),
                            "--parcels", str(root / "parcelles.csv"), "--weather-dir", str(meteo),
                            "--output", str(root / "history.csv"), "--sensors-per-parcel", "2",
                            "--history-days", str(DAYS), "--seed", "5", "--outlier-rate", "0.01"]):
        simulator_main()
    return root


def to_bronze_rows(csv_path: Path, start: int, stop: int, first_offset: int):
    """Lignes de l'historique [start, stop) -> enveloppes Bronze, publiées bien après la mesure (rejeu)."""
    published = datetime(2026, 12, 1, 10, 0, 0)
    with csv_path.open(newline="", encoding="utf-8") as file:
        reader = csv.reader(file)
        next(reader)
        rows = list(reader)[start:stop]
    out = []
    for index, row in enumerate(rows):
        key, value = to_message(row)
        out.append(("capteurs", key.decode(), value.decode(), 0, first_offset + index, published,
                    published + timedelta(seconds=3)))
    return out, rows


def run_silver(root, bronze, tag):
    args = ["silver.py", "--bronze", str(bronze), "--parcels", str(root / "parcelles.csv"),
            "--silver", str(root / "silver"), "--weather-silver", str(root / "silver_weather"),
            "--rejects", str(root / "rejects"), "--checkpoint", str(root / "chk"),
            "--report-dir", str(root / "reports"), "--format", "parquet"] + tag
    with patch("sys.argv", args), patch.dict(os.environ, {"PSEUDO_SALT": "e2e-salt"}):
        silver.main()


def test_pipeline_end_to_end(spark, world):
    root = world
    bronze = root / "bronze"
    with (root / "history.csv").open(encoding="utf-8") as file:
        total_rows = sum(1 for _ in file) - 1
    half = total_rows // 2

    # --- Bronze, premier lot : moitié de l'historique + toute la météo
    first, first_rows = to_bronze_rows(root / "history.csv", 0, half, 0)
    weather = []
    published = datetime(2026, 12, 1, 9, 0, 0)
    for number, path in enumerate(sorted((root / "meteo").glob("*.csv"))):
        with path.open(newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                key, value = weather_message(row)
                weather.append(("meteo", key.decode(), value.decode(), 0, number * 100 + len(weather), published,
                                published + timedelta(seconds=3)))
    spark.createDataFrame(first + weather, BRONZE_SCHEMA).write.partitionBy("source").parquet(str(bronze))

    run_silver(root, bronze, [])
    summary = json.loads((root / "reports" / "silver-summary.json").read_text(encoding="utf-8"))
    assert summary["totals"]["total"] == half
    assert summary["batches"] >= 1
    silver_df = spark.read.parquet(str(root / "silver"))
    rejects_df = spark.read.parquet(str(root / "rejects"))
    assert silver_df.count() + rejects_df.count() == half            # rien ne se perd
    assert silver_df.count() > 0 and rejects_df.count() > 0           # des valeurs aberrantes/doublons existent
    assert silver_df.groupBy("sensor_id", "ts").count().filter("count > 1").count() == 0   # unicité garantie
    assert silver_df.filter((F.col("soil_moisture") < 0) | (F.col("soil_moisture") > 100)).count() == 0
    assert "exploitant" not in silver_df.columns and "lat" not in silver_df.columns
    farmers = {r["exploitant"] for r in csv.DictReader((root / "parcelles.csv").open(encoding="utf-8"))}
    stored = json.dumps([r.asDict(recursive=True) for r in silver_df.limit(50).collect()], default=str)
    assert not any(name in stored for name in farmers)
    # Le rejeu historique ne doit PAS être rejeté pour fraîcheur (le message est publié 8 mois après la mesure)
    assert summary["totals"]["freshness_under_limit"] == 0
    assert (root / "reports" / "silver-validation.html").exists()
    assert any(not item["success"] for item in summary["great_expectations"][0]["results"])  # GE voit les anomalies
    weather_df = spark.read.parquet(str(root / "silver_weather"))
    assert weather_df.count() == 2 * DAYS

    # --- Bronze, second lot : le reste + 15 lignes recopiées du premier lot (doublons entre lots)
    second, _ = to_bronze_rows(root / "history.csv", half, total_rows, 10_000_000)
    clones = [(s, k, p, 1, 20_000_000 + i, e, ing) for i, (s, k, p, _, _, e, ing) in enumerate(first[:15])]
    spark.createDataFrame(second + clones, BRONZE_SCHEMA).write.mode("append").partitionBy("source").parquet(str(bronze))
    before = silver_df.count()
    run_silver(root, bronze, [])
    summary2 = json.loads((root / "reports" / "silver-summary.json").read_text(encoding="utf-8"))
    assert summary2["totals"]["total"] == (total_rows - half) + 15    # incrémental : seulement le nouveau
    assert summary2["totals"].get("cross_batch_duplicates", 0) >= 1    # doublons avec le lot précédent détectés
    silver2 = spark.read.parquet(str(root / "silver"))
    assert silver2.count() > before
    assert silver2.groupBy("sensor_id", "ts").count().filter("count > 1").count() == 0
    silver_rows = silver2.count()
    kept = silver_rows + spark.read.parquet(str(root / "rejects")).count()
    assert kept == total_rows + 15                                    # toutes les lignes sont soit en Silver soit rejetées

    # --- Gold
    with patch("sys.argv", ["gold.py", "--silver", str(root / "silver"), "--weather-silver", str(root / "silver_weather"),
                            "--gold-daily", str(root / "gold"), "--gold-cube", str(root / "cube"), "--format", "parquet"]):
        gold.main()
    daily = spark.read.parquet(str(root / "gold"))
    assert daily.count() == 6 * DAYS                                  # une ligne par parcelle et par jour
    assert daily.filter(F.col("rain_mm").isNull()).count() == 0       # la météo est bien jointe
    assert daily.agg(F.max("sensor_count")).first()[0] == 2
    cube = spark.read.parquet(str(root / "cube"))
    assert cube.filter("grouping_level = 15").count() == 1            # total général
    assert cube.filter("grouping_level = 0").count() == daily.count() # niveau le plus fin
    total_irrigation = daily.agg(F.sum("irrigation_mm")).first()[0]
    grand_total = cube.filter("grouping_level = 15").first()["irrigation_mm_total"]
    assert grand_total == pytest.approx(total_irrigation, abs=0.01)

    # --- Rejeu : full-refresh redonne exactement le même résultat
    run_silver(root, bronze, ["--full-refresh"])
    assert spark.read.parquet(str(root / "silver")).count() == silver_rows
