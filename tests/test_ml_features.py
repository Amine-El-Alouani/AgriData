"""Tests de la préparation des features ML (SparkSession locale, sans Delta)."""

import shutil
from datetime import date, timedelta

import pytest

pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java est nécessaire pour Spark", allow_module_level=True)

from pyspark.sql import SparkSession  # noqa: E402

from features import build_features  # noqa: E402

COLUMNS = ("zone, day, parcel_id, culture, type_sol, soil_moisture_avg double, soil_moisture_min double, soil_moisture_max double, "
           "soil_temp_avg double, seuil_humidite double, water_need_mm double, irrigation_mm double, "
           "air_temp_c double, rain_mm double, et0_mm double, radiation double")


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("tests-ml").config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


def row(day: date, irrigation: float, rain, moisture: float = 30.0):
    return ("z", day, "p1", "ble", "limoneux", moisture, moisture - 2, moisture + 2, 18.0, 35.0, 3.0, irrigation,
            20.0, rain, 4.0 if rain is not None else None, 20.0 if rain is not None else None)


def test_target_is_next_day_irrigation_and_last_day_is_unlabeled(spark):
    d0 = date(2026, 3, 1)
    rows = [row(d0, 0.0, 0.0), row(d0 + timedelta(1), 5.0, 2.0), row(d0 + timedelta(2), 0.0, 0.0), row(d0 + timedelta(3), 0.0, None)]
    out = {r["day"]: r for r in build_features(spark.createDataFrame(rows, COLUMNS.replace("zone, day, parcel_id, culture, type_sol", "zone string, day date, parcel_id string, culture string, type_sol string")))
           .collect()}
    assert out[d0]["irrigate_next_day"] == 1.0            # irrigation le 2 mars
    assert out[d0 + timedelta(1)]["irrigate_next_day"] == 0.0
    assert out[d0 + timedelta(2)]["irrigate_next_day"] is None   # météo du 4 mars absente : pas de cible inventée
    assert out[d0 + timedelta(3)]["irrigate_next_day"] is None   # dernier jour : à scorer
    assert out[d0 + timedelta(3)]["forecast_missing"] == 1.0
    assert out[d0]["rain_next_day"] == 2.0                 # prévision = météo de J+1


def test_features_use_only_past_and_today(spark):
    d0 = date(2026, 3, 1)
    schema = COLUMNS.replace("zone, day, parcel_id, culture, type_sol", "zone string, day date, parcel_id string, culture string, type_sol string")
    base = [row(d0 + timedelta(i), 0.0, 0.0, moisture=30.0) for i in range(5)]
    changed = base[:4] + [row(d0 + timedelta(4), 9.0, 30.0, moisture=60.0)]  # on ne modifie que le dernier jour
    f1 = {r["day"]: r for r in build_features(spark.createDataFrame(base, schema)).collect()}
    f2 = {r["day"]: r for r in build_features(spark.createDataFrame(changed, schema)).collect()}
    for i in range(3):  # J..J+2 : lags et fenêtres ne voient pas le futur lointain
        day = d0 + timedelta(i)
        for col in ("moisture_avg_roll7", "rain_sum_7d", "irrigation_days_7d", "moisture_min_lag1"):
            assert f1[day][col] == f2[day][col]
