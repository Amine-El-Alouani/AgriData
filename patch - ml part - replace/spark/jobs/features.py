"""Prépare la table de features ML à partir de Gold (une ligne par parcelle et par jour).

Cible : `irrigate_next_day` = 1 si la parcelle reçoit de l'irrigation le jour J+1.
Toutes les features sont calculées avec les données du jour J et des jours précédents
uniquement (aucune fuite du futur). La ligne du dernier jour n'a pas de cible : c'est
elle qu'on score pour recommander les parcelles à irriguer demain.
"""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

WEATHER_COLUMNS = {"temp": "w_temp", "rain": "w_rain", "radiation": "w_radiation", "et0": "w_et0"}


def read_table(spark: SparkSession, path: str, fmt: str):
    return spark.read.format(fmt).load(path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Préparation des variables ML AgriData")
    parser.add_argument("--gold-daily", default="/data/delta/gold/daily_parcel")
    parser.add_argument("--parcels", default="/data/raw/parcelles.csv")
    parser.add_argument("--weather-dir", default="/data/raw/meteo",
                        help="CSV Open-Meteo par zone, utilisés tant que le flux NiFi n'alimente pas Gold")
    parser.add_argument("--output", default="/data/delta/gold/ml_features")
    parser.add_argument("--format", choices=("delta", "parquet"), default="delta")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("agridata-features").getOrCreate()
    gold = read_table(spark, args.gold_daily, args.format)
    parcels = (
        spark.read.option("header", True).option("inferSchema", True).csv(args.parcels)
        .select("parcel_id", "seuil_humidite")
    )
    df = gold.join(parcels, on="parcel_id", how="left")

    # --- Météo : Gold d'abord, sinon CSV Open-Meteo ---------------------------------
    weather_files = list(Path(args.weather_dir).glob("*.csv")) if args.weather_dir else []
    if weather_files:
        weather = (
            spark.read.option("header", True).option("inferSchema", True).csv(args.weather_dir)
            .withColumn("day", F.to_date("ts"))
            .select("zone", "day", *[F.col(src).alias(dst) for src, dst in WEATHER_COLUMNS.items()])
        )
        df = df.join(weather, on=["zone", "day"], how="left")
    else:
        for dst in WEATHER_COLUMNS.values():
            df = df.withColumn(dst, F.lit(None).cast("double"))
    if "soil_moisture_last" not in df.columns:  # Gold ancien : repli sur le minimum du jour
        df = df.withColumn("soil_moisture_last", F.col("soil_moisture_min"))

    zone_all = Window.partitionBy("zone")
    df = (
        df.withColumn("weather_missing", F.when(F.col("w_rain").isNull() & F.col("rain_mm").isNull(), 1.0).otherwise(0.0))
        .withColumn("rain_mm", F.coalesce("rain_mm", "w_rain", F.lit(0.0)))
        .withColumn("et0_mm", F.coalesce("et0_mm", "w_et0", F.avg("w_et0").over(zone_all), F.lit(0.0)))
        .withColumn("temp_c", F.coalesce("w_temp", F.avg("w_temp").over(zone_all), F.lit(0.0)))
        .withColumn("radiation", F.coalesce("w_radiation", F.avg("w_radiation").over(zone_all), F.lit(0.0)))
        .drop("w_temp", "w_rain", "w_radiation", "w_et0")
    )

    # --- Fenêtres par parcelle, en jours calendaires (robuste aux jours manquants) ---
    df = df.withColumn("day_num", F.datediff("day", F.lit("1970-01-01").cast("date")))
    w = Window.partitionBy("parcel_id").orderBy("day_num")
    df = (
        df.withColumn("irrigation_mm", F.coalesce("irrigation_mm", F.lit(0.0)))
        .withColumn("irrigated_today", (F.col("irrigation_mm") > 0).cast("double"))
        .withColumn("moisture_last_lag1", F.coalesce(F.avg("soil_moisture_last").over(w.rangeBetween(-1, -1)), F.col("soil_moisture_last")))
        .withColumn("moisture_delta_1d", F.col("soil_moisture_last") - F.col("moisture_last_lag1"))
        .withColumn("moisture_avg_roll3", F.avg("soil_moisture_avg").over(w.rangeBetween(-2, 0)))
        .withColumn("moisture_avg_roll7", F.avg("soil_moisture_avg").over(w.rangeBetween(-6, 0)))
        .withColumn("gap_to_threshold", F.col("soil_moisture_last") - F.col("seuil_humidite"))
        .withColumn("irrigation_days_3d", F.sum("irrigated_today").over(w.rangeBetween(-2, 0)))
        .withColumn("irrigation_days_7d", F.sum("irrigated_today").over(w.rangeBetween(-6, 0)))
        .withColumn("rain_sum_3d", F.sum("rain_mm").over(w.rangeBetween(-2, 0)))
        .withColumn("et0_sum_3d", F.sum("et0_mm").over(w.rangeBetween(-2, 0)))
        # Cible : irrigation le lendemain (null s'il n'existe pas de ligne J+1)
        .withColumn("irrigate_next_day", F.max("irrigated_today").over(w.rangeBetween(1, 1)))
    )

    columns = [
        "day", "parcel_id", "culture", "zone",
        "soil_moisture_avg", "soil_moisture_min", "soil_moisture_last", "moisture_last_lag1", "moisture_delta_1d",
        "moisture_avg_roll3", "moisture_avg_roll7", "seuil_humidite", "gap_to_threshold",
        "water_need_mm", "irrigated_today", "irrigation_days_3d", "irrigation_days_7d",
        "rain_mm", "rain_sum_3d", "et0_mm", "et0_sum_3d", "temp_c", "radiation", "weather_missing",
        "irrigate_next_day",
    ]
    features = df.select(*columns)
    features.write.format(args.format).mode("overwrite").option("overwriteSchema", "true").save(args.output)

    total = features.count()
    labeled = features.filter(F.col("irrigate_next_day").isNotNull())
    n_labeled = labeled.count()
    n_pos = labeled.filter(F.col("irrigate_next_day") == 1).count()
    days = features.agg(F.min("day"), F.max("day")).first()
    print(f"[features] {total} lignes, {n_labeled} avec cible, taux positif = {n_pos / max(n_labeled, 1):.3f}")
    print(f"[features] jours {days[0]} -> {days[1]} ; ligne à scorer = {total - n_labeled} (dernier jour)")


if __name__ == "__main__":
    main()
