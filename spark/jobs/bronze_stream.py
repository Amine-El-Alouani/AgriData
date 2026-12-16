"""Capture les événements Kafka dans la couche Bronze Delta (messages bruts, sans perte).

Un seul job lit les topics `capteurs` et `meteo`. Bronze est partitionné par `source` : Silver lit
uniquement les fichiers du topic qui l'intéresse. `--starting-offsets earliest` + le checkpoint garantissent
la reprise exacte après un arrêt ; supprimer le checkpoint et la table rejoue tout le topic (Kappa).
"""

import argparse
import os


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestion Kafka vers Bronze Delta")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topics", default="capteurs,meteo")
    parser.add_argument("--output", default="/data/delta/bronze/events")
    parser.add_argument("--checkpoint", default="/data/delta/checkpoints/bronze")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--trigger-seconds", type=int, default=30,
                        help="Un micro-lot toutes les N secondes (trop court = beaucoup de petits fichiers)")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=500_000,
                        help="Taille maximale d'un micro-lot : borne la mémoire pendant le rejeu")
    parser.add_argument("--once", action="store_true", help="Traiter l'existant puis s'arrêter")
    args = parser.parse_args()

    from pyspark.sql import SparkSession, functions as F

    spark = SparkSession.builder.appName("agridata-bronze-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topics)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("topic").cast("string").alias("source"),
            F.col("key").cast("string").alias("message_key"),
            F.col("value").cast("string").alias("payload"),
            F.col("partition").cast("integer").alias("partition"),
            F.col("offset").cast("long").alias("offset"),
            F.col("timestamp").alias("event_time"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    writer = (
        events.writeStream.format("delta")
        .outputMode("append")
        .partitionBy("source")
        .option("checkpointLocation", args.checkpoint)
    )
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    writer.start(args.output).awaitTermination()


if __name__ == "__main__":
    main()
