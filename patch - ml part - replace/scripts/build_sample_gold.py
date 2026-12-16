"""Construit une table Gold d'exemple (parquet) à partir des CSV du simulateur, sans Kafka ni Delta.

Reprend la logique de silver.py (plages valides, doublons) et gold.py (agrégats journaliers).
La météo est volontairement absente (null), comme dans le pipeline tant que NiFi n'est pas connecté.
Usage : python scripts/build_sample_gold.py --raw-dir /tmp/agri/raw --output /tmp/agri/gold/daily_parcel
"""

import argparse
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", required=True, help="dossier avec capteurs.csv et parcelles.csv")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("sample-gold").getOrCreate()
    sensors = spark.read.option("header", True).option("inferSchema", True).csv(f"{args.raw_dir}/capteurs.csv")
    parcels = spark.read.option("header", True).option("inferSchema", True).csv(f"{args.raw_dir}/parcelles.csv")
    valid = (
        sensors.withColumn("ts", F.to_timestamp("ts"))
        .filter(F.col("soil_moisture").between(0, 100) & F.col("soil_temp").between(-10, 60))
        .dropDuplicates(["sensor_id", "ts"])
        .join(parcels.select("parcel_id", "zone", "culture", "eau_besoin_mm_jour"), "parcel_id")
        .withColumn("day", F.to_date("ts"))
    )
    daily = (
        valid.groupBy("day", "parcel_id", "culture", "zone")
        .agg(
            F.avg("soil_moisture").alias("soil_moisture_avg"),
            F.min("soil_moisture").alias("soil_moisture_min"),
            F.max_by("soil_moisture", "ts").alias("soil_moisture_last"),
            F.lit(None).cast("double").alias("rain_mm"),
            F.lit(None).cast("double").alias("et0_mm"),
            F.avg("irrigation_mm").alias("irrigation_mm"),
            F.first("eau_besoin_mm_jour").alias("water_need_mm"),
            F.countDistinct("sensor_id").alias("sensor_count"),
        )
    )
    daily.write.mode("overwrite").parquet(args.output)
    print(f"[sample-gold] {daily.count()} lignes -> {args.output}")


if __name__ == "__main__":
    main()
