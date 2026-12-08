"""Nettoie et enrichit les événements Bronze dans les tables Silver Delta."""

import argparse
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T, Window


def main() -> None:
    parser = argparse.ArgumentParser(description="Nettoyage Bronze vers Silver Delta")
    parser.add_argument("--bronze", default="/data/delta/bronze/events")
    parser.add_argument("--parcels", default="/data/raw/parcelles.csv")
    parser.add_argument("--silver", default="/data/delta/silver/measurements")
    parser.add_argument("--weather-silver", default="/data/delta/silver/weather")
    parser.add_argument("--rejects", default="/data/delta/rejects/measurements")
    parser.add_argument("--max-lag-minutes", type=int, default=30)
    parser.add_argument("--quality-report", default="/data/reports/quality/silver-validation.json")
    args = parser.parse_args()

    sensor_schema = T.StructType(
        [
            T.StructField("sensor_id", T.StringType()),
            T.StructField("parcel_id", T.StringType()),
            T.StructField("ts", T.StringType()),
            T.StructField("soil_moisture", T.DoubleType()),
            T.StructField("soil_temp", T.DoubleType()),
            T.StructField("irrigation_mm", T.DoubleType()),
            T.StructField("schema_version", T.StringType()),
        ]
    )
    weather_schema = T.StructType(
        [
            T.StructField("zone", T.StringType()),
            T.StructField("ts", T.StringType()),
            T.StructField("temp", T.DoubleType()),
            T.StructField("rain", T.DoubleType()),
            T.StructField("radiation", T.DoubleType()),
            T.StructField("et0", T.DoubleType()),
        ]
    )

    spark = SparkSession.builder.appName("agridata-silver").getOrCreate()
    bronze = spark.read.format("delta").load(args.bronze)
    parcels = spark.read.option("header", True).option("inferSchema", True).csv(args.parcels)
    sensor_events = (
        bronze.filter(F.col("source") == "capteurs")
        .select(F.from_json("payload", sensor_schema).alias("record"), "event_time", "ingested_at")
        .select("record.*", "event_time", "ingested_at")
        .withColumn("ts", F.to_timestamp("ts"))
    )
    enriched = sensor_events.join(
        parcels.select("parcel_id", "zone", "culture", "seuil_humidite", "eau_besoin_mm_jour"),
        on="parcel_id",
        how="left",
    )
    duplicate_window = Window.partitionBy("sensor_id", "ts").orderBy(F.col("ingested_at").desc())
    checked = enriched.withColumn("duplicate_rank", F.row_number().over(duplicate_window))
    lag_seconds = F.unix_timestamp("ingested_at") - F.unix_timestamp("event_time")
    checked = (
        checked.withColumn("identity_present", F.col("sensor_id").isNotNull() & F.col("ts").isNotNull())
        .withColumn("parcel_known", F.col("zone").isNotNull())
        .withColumn("freshness_ok", (lag_seconds >= 0) & (lag_seconds <= args.max_lag_minutes * 60))
    )
    from great_expectations.dataset import SparkDFDataset

    expectations = SparkDFDataset(
        checked.select(
            "soil_moisture",
            "soil_temp",
            "identity_present",
            "sensor_id",
            "ts",
            "parcel_known",
            "freshness_ok",
        )
    )
    expectations.expect_column_values_to_be_between("soil_moisture", min_value=0, max_value=100)
    expectations.expect_column_values_to_be_between("soil_temp", min_value=-10, max_value=60)
    expectations.expect_column_values_to_be_in_set("identity_present", [True])
    expectations.expect_compound_columns_to_be_unique(column_list=["sensor_id", "ts"])
    expectations.expect_column_values_to_be_in_set("parcel_known", [True])
    expectations.expect_column_values_to_be_in_set("freshness_ok", [True])
    validation = expectations.validate()
    report_path = Path(args.quality_report)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    with report_path.open("w", encoding="utf-8") as report_file:
        json.dump(validation.to_json_dict(), report_file, indent=2, default=str)

    failed_rules = [
        F.when(F.col("soil_moisture").isNull() | (F.col("soil_moisture") < 0) | (F.col("soil_moisture") > 100), "soil_moisture_range"),
        F.when(F.col("soil_temp").isNull() | (F.col("soil_temp") < -10) | (F.col("soil_temp") > 60), "soil_temp_range"),
        F.when(~F.col("identity_present"), "sensor_id_and_timestamp_required"),
        F.when(F.col("duplicate_rank") > 1, "sensor_timestamp_unique"),
        F.when(F.col("zone").isNull(), "known_parcel_required"),
        F.when(~F.col("freshness_ok"), "freshness_under_limit"),
    ]
    checked = checked.withColumn("quality_errors", F.concat_ws("|", *failed_rules))
    rejects = checked.filter(F.col("quality_errors") != "").drop("duplicate_rank")
    accepted = checked.filter(F.col("quality_errors") == "").drop("duplicate_rank", "quality_errors")
    (
        accepted.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(args.silver)
    )
    (
        rejects.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(args.rejects)
    )

    weather_events = (
        bronze.filter(F.col("source") == "meteo")
        .select(F.from_json("payload", weather_schema).alias("record"))
        .select("record.*")
        .withColumn("ts", F.to_date("ts"))
        .filter(F.col("zone").isNotNull() & F.col("ts").isNotNull())
    )
    weather_events.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        args.weather_silver
    )


if __name__ == "__main__":
    main()
