"""Prépare la table de features ML à partir de Gold `daily_parcel` (une ligne par parcelle et par jour).

Cible : `irrigate_next_day` = 1 si la parcelle est irriguée le jour J+1 (décision de 06:00).
Les features viennent du jour J et des jours précédents, plus la météo de J+1 (`rain_next_day`,
`et0_next_day`) qui joue le rôle d'une prévision : la pluie de la nuit remonte l'humidité avant 06:00.
Le dernier jour n'a pas de cible : c'est la ligne qu'on score pour recommander les parcelles à irriguer.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, Window, functions as F


def read_gold(spark: SparkSession, path: str, fmt: str):
    if fmt == "csv":  # export Gold (data/sample/gold_daily.csv) : test sans Delta ni Docker
        return spark.read.option("header", True).option("inferSchema", True).csv(path)
    return spark.read.format(fmt).load(path)


def build_features(daily):
    """Gold daily_parcel -> features ML. Fonction pure (testable sur un petit DataFrame)."""
    df = daily.withColumn("day", F.to_date("day"))
    df = df.withColumn("day_num", F.datediff("day", F.lit("1970-01-01").cast("date")))
    w = Window.partitionBy("parcel_id").orderBy("day_num")  # fenêtres en jours calendaires (jours manquants OK)
    zone_all = Window.partitionBy("zone")

    # Météo de J+1 lue AVANT toute imputation : un jour sans météo reste null (prévision inconnue)
    df = (
        df.withColumn("rain_next_day", F.max("rain_mm").over(w.rangeBetween(1, 1)))
        .withColumn("et0_next_day", F.max("et0_mm").over(w.rangeBetween(1, 1)))
        .withColumn("forecast_missing", F.when(F.col("rain_next_day").isNull(), 1.0).otherwise(0.0))
    )
    # Imputation (météo absente le dernier jour) : pas de pluie, ETP et température moyennes de la zone
    for col in ("et0_mm", "air_temp_c", "radiation"):
        df = df.withColumn(col, F.coalesce(col, F.avg(col).over(zone_all), F.lit(0.0)))
    df = (
        df.withColumn("et0_next_day", F.coalesce("et0_next_day", F.avg("et0_mm").over(zone_all)))
        .withColumn("rain_next_day", F.coalesce("rain_next_day", F.lit(0.0)))
        .withColumn("rain_mm", F.coalesce("rain_mm", F.lit(0.0)))
        .withColumn("irrigation_mm", F.coalesce("irrigation_mm", F.lit(0.0)))
        .withColumn("irrigated_today", (F.col("irrigation_mm") > 0).cast("double"))
    )

    df = (
        df.withColumn("moisture_min_lag1", F.coalesce(F.max("soil_moisture_min").over(w.rangeBetween(-1, -1)), F.col("soil_moisture_min")))
        .withColumn("moisture_delta_1d", F.col("soil_moisture_min") - F.col("moisture_min_lag1"))
        .withColumn("moisture_avg_roll3", F.avg("soil_moisture_avg").over(w.rangeBetween(-2, 0)))
        .withColumn("moisture_avg_roll7", F.avg("soil_moisture_avg").over(w.rangeBetween(-6, 0)))
        .withColumn("gap_to_threshold", F.col("soil_moisture_min") - F.col("seuil_humidite"))
        .withColumn("irrigation_days_3d", F.sum("irrigated_today").over(w.rangeBetween(-2, 0)))
        .withColumn("irrigation_days_7d", F.sum("irrigated_today").over(w.rangeBetween(-6, 0)))
        .withColumn("rain_sum_3d", F.sum("rain_mm").over(w.rangeBetween(-2, 0)))
        .withColumn("rain_sum_7d", F.sum("rain_mm").over(w.rangeBetween(-6, 0)))
        .withColumn("et0_sum_3d", F.sum("et0_mm").over(w.rangeBetween(-2, 0)))
        # Cible : irrigation le lendemain. Null s'il n'y a pas de ligne J+1, ou si la météo de J+1 manque
        # (la prévision utilisée comme feature serait alors inventée).
        .withColumn("irrigate_next_day", F.when(F.col("forecast_missing") == 0, F.max("irrigated_today").over(w.rangeBetween(1, 1))))
    )
    return df.select(
        "day", "parcel_id", "culture", "zone", "type_sol",
        "soil_moisture_avg", "soil_moisture_min", "soil_moisture_max", "soil_temp_avg",
        "moisture_min_lag1", "moisture_delta_1d", "moisture_avg_roll3", "moisture_avg_roll7",
        "seuil_humidite", "gap_to_threshold", "water_need_mm",
        "irrigation_mm", "irrigated_today", "irrigation_days_3d", "irrigation_days_7d",
        "rain_mm", "rain_sum_3d", "rain_sum_7d", "et0_mm", "et0_sum_3d", "air_temp_c", "radiation",
        "rain_next_day", "et0_next_day", "forecast_missing", "irrigate_next_day",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Préparation des variables ML AgriData")
    parser.add_argument("--gold-daily", default="/data/delta/gold/daily_parcel")
    parser.add_argument("--output", default="/data/delta/gold/ml_features")
    parser.add_argument("--format", choices=("delta", "parquet"), default="delta", help="format de la table de sortie")
    parser.add_argument("--input-format", choices=("delta", "parquet", "csv"), default=None,
                        help="format de Gold en entrée (défaut : --format ; csv pour data/sample/gold_daily.csv)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("agridata-features").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    features = build_features(read_gold(spark, args.gold_daily, args.input_format or args.format)).cache()
    features.write.format(args.format).mode("overwrite").option("overwriteSchema", "true").save(args.output)

    total = features.count()
    labeled = features.filter(F.col("irrigate_next_day").isNotNull())
    n_labeled = labeled.count()
    n_pos = labeled.filter(F.col("irrigate_next_day") == 1).count()
    days = features.agg(F.min("day"), F.max("day")).first()
    print(f"[features] {total} lignes, {n_labeled} avec cible, taux positif = {n_pos / max(n_labeled, 1):.3f}", flush=True)
    print(f"[features] jours {days[0]} -> {days[1]} ; le dernier jour est celui qu'on score", flush=True)


if __name__ == "__main__":
    main()
