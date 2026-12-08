"""Capture les événements Kafka dans la couche Bronze Delta."""

import argparse
import os


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestion Kafka vers Bronze Delta")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topics", default="capteurs,meteo")
    parser.add_argument("--output", default="/data/delta/bronze/events")
    parser.add_argument("--checkpoint", default="/data/delta/checkpoints/bronze")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--trigger-seconds", type=int, default=10)
    args = parser.parse_args()

    from pyspark.sql import SparkSession, functions as F

    spark = SparkSession.builder.appName("agridata-bronze-stream").getOrCreate()
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topics)
        .option("startingOffsets", args.starting_offsets)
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
    query = (
        events.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start(args.output)
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
