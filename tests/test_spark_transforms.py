"""Tests des transformations Spark sur de petits DataFrames (SparkSession local, sans Kafka ni Delta)."""

import json
import shutil
from datetime import date, datetime, timedelta

import pytest

pyspark = pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java est nécessaire pour Spark", allow_module_level=True)

from pyspark.sql import SparkSession, functions as F, types as T  # noqa: E402

import transforms as tf  # noqa: E402

SALT = "test-salt"
BRONZE_SCHEMA = T.StructType([
    T.StructField("source", T.StringType()), T.StructField("message_key", T.StringType()),
    T.StructField("payload", T.StringType()), T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()), T.StructField("event_time", T.TimestampType()),
    T.StructField("ingested_at", T.TimestampType()),
])
T0 = datetime(2026, 3, 1, 12, 0, 0)


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("tests")
               .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


@pytest.fixture(scope="module")
def parcels(spark):
    rows = [("p1", "zone-a", "ble", "limoneux", "Alice Martin", 35.0, 3.0, 43.1, -8.4),
            ("p2", "zone-b", "mais", "sableux", "Alice Martin", 40.0, 5.0, 36.8, -2.4)]
    df = spark.createDataFrame(rows, "parcel_id string, zone string, culture string, type_sol string, "
                                     "exploitant string, seuil_humidite double, eau_besoin_mm_jour double, "
                                     "lat double, lon double")
    return tf.prepare_parcels(df, SALT)


def msg(sensor="s1", parcel="p1", ts="2026-03-01T12:00:00Z", moisture=30.0, temp=15.0, irrigation=0.0):
    return json.dumps({"sensor_id": sensor, "parcel_id": parcel, "ts": ts, "soil_moisture": moisture,
                       "soil_temp": temp, "irrigation_mm": irrigation, "schema_version": "2"})


def bronze(spark, items):
    """items : (payload, event_time, ingested_at) ; offset croissant."""
    rows = [("capteurs", "k", payload, 0, index, event_time, ingested)
            for index, (payload, event_time, ingested) in enumerate(items)]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def errors_of(spark, parcels, items, **kwargs):
    checked = tf.validate_measurements(tf.parse_sensor_events(bronze(spark, items)), parcels, **kwargs)
    return [r.quality_errors for r in checked.orderBy("offset").collect()]


LIVE = (T0, T0 + timedelta(seconds=5))  # publié à l'heure de la mesure, ingéré 5 s plus tard


def test_valid_row_is_accepted(spark, parcels):
    assert errors_of(spark, parcels, [(msg(), *LIVE)]) == [""]


@pytest.mark.parametrize("payload,rule", [
    (msg(moisture=120.0), "soil_moisture_range"),
    (msg(moisture=-3.0), "soil_moisture_range"),
    (msg(temp=75.0), "soil_temp_range"),
    (msg(temp=-20.0), "soil_temp_range"),
    (msg(parcel="inconnue"), "known_parcel_required"),
    ("pas du json", "sensor_id_and_timestamp_required"),
])
def test_each_rule_rejects_its_violation(spark, parcels, payload, rule):
    result = errors_of(spark, parcels, [(payload, *LIVE)])[0]
    assert rule in result.split("|")


def test_duplicate_sensor_timestamp_keeps_first_copy_only(spark, parcels):
    result = errors_of(spark, parcels, [(msg(), *LIVE), (msg(), *LIVE), (msg(sensor="s2"), *LIVE)])
    assert result == ["", "sensor_timestamp_unique", ""]


def test_freshness_replay_is_exempt_but_late_live_data_is_rejected(spark, parcels):
    old_ts = "2026-01-01T00:00:00Z"
    replayed = (msg(ts=old_ts, sensor="r"), T0, T0 + timedelta(seconds=5))        # publié 2 mois après la mesure
    late_live = (msg(ts="2026-03-01T11:00:00Z", sensor="l"), T0, T0 + timedelta(seconds=5))  # 1 h de retard < seuil rejeu
    stalled = (msg(sensor="x"), T0, T0 + timedelta(minutes=45))                    # Spark en retard de 45 min
    result = errors_of(spark, parcels, [replayed, late_live, stalled])
    assert result[0] == ""
    assert "freshness_under_limit" in result[1]
    assert "freshness_under_limit" in result[2]


def test_failure_counts_and_split(spark, parcels):
    items = [(msg(), *LIVE), (msg(sensor="b", moisture=500.0), *LIVE), (msg(sensor="c", temp=99.0), *LIVE)]
    checked = tf.validate_measurements(tf.parse_sensor_events(bronze(spark, items)), parcels)
    counts = tf.rule_failure_counts(checked)
    assert counts["total"] == 3 and counts["rejected"] == 2
    assert counts["soil_moisture_range"] == 1 and counts["soil_temp_range"] == 1
    accepted, rejects = tf.split_valid(checked)
    assert accepted.count() == 1 and rejects.count() == 2
    assert accepted.columns == tf.MEASUREMENT_COLUMNS and rejects.columns == tf.REJECT_COLUMNS


def test_exploitant_is_pseudonymised_and_position_dropped(spark, parcels):
    row = parcels.filter("parcel_id = 'p1'").first()
    assert "exploitant" not in parcels.columns and "lat" not in parcels.columns
    assert row.exploitant_id and "Alice" not in row.exploitant_id
    # stable pour un même exploitant, y compris entre parcelles
    assert parcels.filter("parcel_id = 'p2'").first().exploitant_id == row.exploitant_id
    other = tf.prepare_parcels(spark.createDataFrame([("p1", "z", "ble", "x", "Alice Martin", 1.0, 1.0)],
        "parcel_id string, zone string, culture string, type_sol string, exploitant string, "
        "seuil_humidite double, eau_besoin_mm_jour double"), "autre-sel")
    assert other.first().exploitant_id != row.exploitant_id


def test_weather_keeps_latest_message_per_zone_and_day(spark):
    old = json.dumps({"zone": "zone-a", "ts": "2026-03-01", "temp": 1.0, "rain": 0.0, "radiation": 1.0, "et0": 1.0})
    new = json.dumps({"zone": "zone-a", "ts": "2026-03-01", "temp": 2.0, "rain": 5.0, "radiation": 1.0, "et0": 2.0})
    rows = [("meteo", "k", old, 0, 0, T0, T0), ("meteo", "k", new, 0, 1, T0, T0 + timedelta(minutes=1))]
    result = tf.parse_weather(spark.createDataFrame(rows, BRONZE_SCHEMA)).collect()
    assert len(result) == 1 and result[0].rain == 5.0 and result[0].ts == date(2026, 3, 1)


def test_daily_gold_does_not_double_count_irrigation(spark, parcels):
    # 2 capteurs x 3 pas ; irrigation de 4 mm à 06:00 enregistrée sur les deux capteurs
    items = []
    for sensor in ("s1", "s2"):
        for minute, irrigation in ((0, 0.0), (15, 4.0), (30, 0.0)):
            ts = (datetime(2026, 3, 1, 6, 0) + timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%SZ")
            items.append((msg(sensor=sensor, ts=ts, moisture=30.0 + minute / 15, irrigation=irrigation),
                          T0, T0 + timedelta(seconds=5)))
    checked = tf.validate_measurements(tf.parse_sensor_events(bronze(spark, items)), parcels)
    accepted, _ = tf.split_valid(checked)
    weather = spark.createDataFrame([("zone-a", date(2026, 3, 1), 12.0, 3.0, 10.0, 2.0)],
                                    "zone string, ts date, temp double, rain double, radiation double, et0 double")
    daily = tf.build_daily(accepted, weather).collect()
    assert len(daily) == 1
    row = daily[0]
    assert row.irrigation_mm == pytest.approx(4.0)            # et non 8.0 / 1.33 comme avec sum / avg
    assert row.sensor_count == 2 and row.reading_count == 6
    assert row.water_balance_mm == pytest.approx(3.0 + 4.0 - 2.0)
    assert row.below_threshold is True                        # min 30.0 < seuil 35
    assert row.rain_mm == 3.0 and row.air_temp_c == 12.0


def test_python_pseudonym_matches_spark_pseudonym(spark):
    """L'outil d'effacement RGPD (Python) doit retrouver exactement le pseudonyme calculé par Spark."""
    df = spark.createDataFrame([("  Alice Martin 03 ",)], "name string")
    from_spark = df.select(tf.pseudonymize(F.col("name"), SALT).alias("p")).first().p
    assert from_spark == tf.pseudonym_py("Alice Martin 03", SALT)
    assert len(from_spark) == 16
