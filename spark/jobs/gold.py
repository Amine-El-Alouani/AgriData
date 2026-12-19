"""Construit les agrégats journaliers de la couche Gold."""

import argparse
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser(description="Agrégations Silver vers Gold Delta")
    parser.add_argument("--silver", default="/data/delta/silver/measurements")
    parser.add_argument("--weather-silver", default="/data/delta/silver/weather")
    parser.add_argument("--gold-daily", default="/data/delta/gold/daily_parcel")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("agridata-gold").getOrCreate()
    measurements = spark.read.format("delta").load(args.silver).withColumn("day", F.to_date("ts"))
    weather = spark.read.format("delta").load(args.weather_silver).withColumnRenamed("ts", "day")
    daily = (
        measurements.join(weather, on=["zone", "day"], how="left")
        .groupBy("day", "parcel_id", "culture", "zone")
        .agg(
            F.avg("soil_moisture").alias("soil_moisture_avg"),
            F.min("soil_moisture").alias("soil_moisture_min"),
            F.max_by("soil_moisture", "ts").alias("soil_moisture_last"),
            F.first("rain", ignorenulls=True).alias("rain_mm"),
            F.first("et0", ignorenulls=True).alias("et0_mm"),
            F.avg("irrigation_mm").alias("irrigation_mm"),
            F.first("eau_besoin_mm_jour", ignorenulls=True).alias("water_need_mm"),
            F.countDistinct("sensor_id").alias("sensor_count"),
        )
        .withColumn("water_balance_mm", F.coalesce("rain_mm", F.lit(0.0)) + F.coalesce("irrigation_mm", F.lit(0.0)) - F.coalesce("et0_mm", F.lit(0.0)))
    )
    daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(args.gold_daily)
    daily.orderBy(F.col("day").desc(), F.col("soil_moisture_avg").asc()).show(20, truncate=False)


if __name__ == "__main__":
    main()
