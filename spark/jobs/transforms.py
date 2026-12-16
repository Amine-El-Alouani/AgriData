from __future__ import annotations
"""Transformations Spark pures (sans E/S) : testables avec un SparkSession local.

Utilisées par silver.py et gold.py ; les tests (tests/test_spark_transforms.py) les exécutent
sur de petits DataFrames sans Kafka ni Delta.
"""

import hashlib

from pyspark.sql import DataFrame, Window, functions as F, types as T

SENSOR_SCHEMA = T.StructType([
    T.StructField("sensor_id", T.StringType()),
    T.StructField("parcel_id", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("soil_moisture", T.DoubleType()),
    T.StructField("soil_temp", T.DoubleType()),
    T.StructField("irrigation_mm", T.DoubleType()),
    T.StructField("schema_version", T.StringType()),
])
WEATHER_SCHEMA = T.StructType([
    T.StructField("zone", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("temp", T.DoubleType()),
    T.StructField("rain", T.DoubleType()),
    T.StructField("radiation", T.DoubleType()),
    T.StructField("et0", T.DoubleType()),
])

MEASUREMENT_COLUMNS = [
    "sensor_id", "parcel_id", "ts", "day", "soil_moisture", "soil_temp", "irrigation_mm", "schema_version",
    "event_time", "ingested_at", "zone", "culture", "type_sol", "exploitant_id", "seuil_humidite",
    "eau_besoin_mm_jour",
]
REJECT_COLUMNS = MEASUREMENT_COLUMNS + ["payload", "quality_errors"]

# Les six règles de qualité d'entrée de Silver : nom -> expression « la règle est violée ».
RULE_NAMES = [
    "soil_moisture_range",
    "soil_temp_range",
    "sensor_id_and_timestamp_required",
    "sensor_timestamp_unique",
    "known_parcel_required",
    "freshness_under_limit",
]


def pseudonymize(column, salt: str):
    """Pseudonyme irréversible et stable : SHA-256(sel + valeur normalisée), tronqué à 16 caractères."""
    return F.substring(F.sha2(F.concat(F.lit(salt), F.lower(F.trim(column))), 256), 1, 16)


def pseudonym_py(name: str, salt: str) -> str:
    """Même pseudonyme que `pseudonymize`, calculé en Python (outil d'effacement RGPD, tests)."""
    return hashlib.sha256((salt + name.strip().lower()).encode("utf-8")).hexdigest()[:16]


def prepare_parcels(parcels: DataFrame, salt: str, soil_threshold_default: str = "inconnu") -> DataFrame:
    """Référentiel parcelles pour Silver : l'exploitant est pseudonymisé, la position n'est pas conservée."""
    columns = parcels.columns
    exploitant = pseudonymize(F.col("exploitant"), salt) if "exploitant" in columns else F.lit(None).cast("string")
    soil = F.coalesce(F.col("type_sol"), F.lit(soil_threshold_default)) if "type_sol" in columns \
        else F.lit(soil_threshold_default)
    return parcels.select(
        "parcel_id", "zone", "culture", soil.alias("type_sol"), exploitant.alias("exploitant_id"),
        F.col("seuil_humidite").cast("double").alias("seuil_humidite"),
        F.col("eau_besoin_mm_jour").cast("double").alias("eau_besoin_mm_jour"),
    )


def parse_sensor_events(bronze: DataFrame) -> DataFrame:
    """Bronze (JSON brut) -> colonnes typées. Un JSON invalide donne des colonnes nulles (rejet ensuite)."""
    return (
        bronze.filter(F.col("source") == "capteurs")
        .select(F.from_json("payload", SENSOR_SCHEMA).alias("r"), "payload", "event_time", "ingested_at",
                "partition", "offset")
        .select("r.*", "payload", "event_time", "ingested_at", "partition", "offset")
        .withColumn("ts", F.to_timestamp("ts"))
    )


def validate_measurements(events: DataFrame, parcels: DataFrame, max_lag_minutes: int = 30,
                          replay_threshold_hours: int = 1) -> DataFrame:
    """Applique les six règles. Ajoute `quality_errors` (vide si la ligne est valide) et `day`.

    Fraîcheur : le retard (ingestion - mesure) doit rester sous `max_lag_minutes`, sauf pour le REJEU de
    l'historique, reconnu parce que le message a été publié plus de `replay_threshold_hours` après la mesure.
    Un retard de Spark ne fait donc pas passer le flux temps réel pour un rejeu."""
    joined = events.join(F.broadcast(parcels), on="parcel_id", how="left")
    identity_ok = F.col("sensor_id").isNotNull() & F.col("ts").isNotNull()
    rank = F.row_number().over(
        Window.partitionBy("sensor_id", "ts").orderBy("ingested_at", "partition", "offset")
    )
    publish_gap = F.unix_timestamp("event_time") - F.unix_timestamp("ts")
    lag = F.unix_timestamp("ingested_at") - F.unix_timestamp("ts")
    is_replay = publish_gap > replay_threshold_hours * 3600
    fresh = F.col("ts").isNull() | is_replay | ((lag >= -300) & (lag <= max_lag_minutes * 60))
    failed = [
        F.when(F.col("soil_moisture").isNull() | (F.col("soil_moisture") < 0) | (F.col("soil_moisture") > 100),
               "soil_moisture_range"),
        F.when(F.col("soil_temp").isNull() | (F.col("soil_temp") < -10) | (F.col("soil_temp") > 60),
               "soil_temp_range"),
        F.when(~identity_ok, "sensor_id_and_timestamp_required"),
        F.when(identity_ok & (rank > 1), "sensor_timestamp_unique"),
        F.when(F.col("zone").isNull(), "known_parcel_required"),
        F.when(~fresh, "freshness_under_limit"),
    ]
    return (
        joined.withColumn("day", F.to_date("ts"))
        .withColumn("freshness_ok", fresh)
        .withColumn("quality_errors", F.concat_ws("|", *failed))
    )


def rule_failure_counts(checked: DataFrame) -> dict[str, int]:
    """Nombre de lignes en échec par règle, en une seule passe."""
    aggregates = [F.sum(F.when(F.col("quality_errors").contains(rule), 1).otherwise(0)).alias(rule)
                  for rule in RULE_NAMES]
    row = checked.agg(F.count(F.lit(1)).alias("total"),
                      F.sum(F.when(F.col("quality_errors") != "", 1).otherwise(0)).alias("rejected"),
                      *aggregates).first()
    return {key: int(row[key] or 0) for key in row.asDict()}


def split_valid(checked: DataFrame) -> tuple[DataFrame, DataFrame]:
    accepted = checked.filter(F.col("quality_errors") == "").select(*MEASUREMENT_COLUMNS)
    rejects = checked.filter(F.col("quality_errors") != "").select(*REJECT_COLUMNS)
    return accepted, rejects


def parse_weather(bronze: DataFrame) -> DataFrame:
    """Météo Silver : une ligne par zone et par jour (dernier message reçu en cas de doublon)."""
    latest = Window.partitionBy("zone", "day").orderBy(F.col("ingested_at").desc(), F.col("offset").desc())
    return (
        bronze.filter(F.col("source") == "meteo")
        .select(F.from_json("payload", WEATHER_SCHEMA).alias("r"), "ingested_at", "offset")
        .select("r.*", "ingested_at", "offset")
        .withColumn("day", F.to_date("ts"))
        .filter(F.col("zone").isNotNull() & F.col("day").isNotNull())
        .withColumn("_rank", F.row_number().over(latest))
        .filter(F.col("_rank") == 1)
        .select("zone", F.col("day").alias("ts"), "temp", "rain", "radiation", "et0")
    )


def build_daily(measurements: DataFrame, weather: DataFrame) -> DataFrame:
    """Gold : une ligne par jour et par parcelle.

    L'irrigation est un volume par parcelle (même valeur sur chaque capteur) : on prend le max par pas de
    temps puis la somme par jour, au lieu d'une moyenne des lignes qui donnerait un résultat faux."""
    keys = ["day", "parcel_id", "culture", "zone", "type_sol", "exploitant_id"]
    base = measurements.groupBy(*keys).agg(
        F.avg("soil_moisture").alias("soil_moisture_avg"),
        F.min("soil_moisture").alias("soil_moisture_min"),
        F.max("soil_moisture").alias("soil_moisture_max"),
        F.avg("soil_temp").alias("soil_temp_avg"),
        F.first("seuil_humidite").alias("seuil_humidite"),
        F.first("eau_besoin_mm_jour").alias("water_need_mm"),
        F.countDistinct("sensor_id").alias("sensor_count"),
        F.count(F.lit(1)).alias("reading_count"),
    )
    irrigation = (
        measurements.filter(F.col("irrigation_mm") > 0)
        .groupBy("parcel_id", "day", "ts").agg(F.max("irrigation_mm").alias("volume"))
        .groupBy("parcel_id", "day").agg(F.sum("volume").alias("irrigation_mm"))
    )
    meteo = weather.select(
        "zone", F.col("ts").alias("day"), F.col("temp").alias("air_temp_c"),
        F.col("rain").alias("rain_mm"), F.col("et0").alias("et0_mm"), F.col("radiation").alias("radiation"),
    )
    return (
        base.join(irrigation, ["parcel_id", "day"], "left")
        .join(F.broadcast(meteo), ["zone", "day"], "left")
        .withColumn("irrigation_mm", F.coalesce("irrigation_mm", F.lit(0.0)))
        .withColumn("water_balance_mm",
                    F.coalesce("rain_mm", F.lit(0.0)) + F.col("irrigation_mm") - F.coalesce("et0_mm", F.lit(0.0)))
        .withColumn("below_threshold", F.col("soil_moisture_min") < F.col("seuil_humidite"))
    )

