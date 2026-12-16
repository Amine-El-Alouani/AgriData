from __future__ import annotations
"""Silver -> Gold : agrégats journaliers par parcelle et cube analytique."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

import transforms as tf

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"


def main() -> None:
    parser = argparse.ArgumentParser(description="Agrégations Silver vers Gold Delta")
    parser.add_argument("--silver", default="/data/delta/silver/measurements")
    parser.add_argument("--weather-silver", default="/data/delta/silver/weather")
    parser.add_argument("--gold-daily", default="/data/delta/gold/daily_parcel")
    parser.add_argument("--gold-cube", default="/data/delta/gold/cube_irrigation")
    parser.add_argument("--cube-sql", default=str(SQL_DIR / "cube.sql"))
    parser.add_argument("--skip-cube", action="store_true")
    parser.add_argument("--format", default="delta", help=argparse.SUPPRESS)  # « parquet » dans les tests
    args = parser.parse_args()
    fmt = args.format

    spark = SparkSession.builder.appName("agridata-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    measurements = spark.read.format(fmt).load(args.silver).select(
        "day", "ts", "sensor_id", "parcel_id", "culture", "zone", "type_sol", "exploitant_id",
        "soil_moisture", "soil_temp", "irrigation_mm", "seuil_humidite", "eau_besoin_mm_jour")
    weather = spark.read.format(fmt).load(args.weather_silver)
    daily = tf.build_daily(measurements, weather).cache()  # réutilisé par l'écriture, le cube et l'aperçu

    daily.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(args.gold_daily)
    rows = daily.count()
    print(f"Gold daily_parcel : {rows} lignes.", flush=True)

    if not args.skip_cube:
        daily.createOrReplaceTempView("daily_parcel")
        query = Path(args.cube_sql).read_text(encoding="utf-8").strip().rstrip(";")
        cube = spark.sql(query)
        cube.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(args.gold_cube)
        print(f"Gold cube_irrigation : {cube.count()} lignes.", flush=True)

    last_day = daily.agg(F.max("day")).first()[0]
    daily.filter(F.col("day") == last_day).orderBy("soil_moisture_avg").select(
        "day", "parcel_id", "culture", "zone", "soil_moisture_avg", "seuil_humidite", "below_threshold"
    ).show(10, truncate=False)
    daily.unpersist()


if __name__ == "__main__":
    main()

