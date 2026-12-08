"""Publie le CSV du simulateur dans Kafka, puis peut émettre un flux continu."""

import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer


def publish_file(producer: KafkaProducer, path: Path, topic: str, delay: float, refresh_timestamp: bool) -> int:
    sent = 0
    with path.open(newline="", encoding="utf-8-sig") as file:
        for row in csv.DictReader(file):
            for field in ("soil_moisture", "soil_temp", "irrigation_mm"):
                if row.get(field):
                    row[field] = float(row[field])
            if refresh_timestamp:
                row["ts"] = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            producer.send(topic, key=row.get("sensor_id", "").encode("utf-8"), value=row)
            sent += 1
            if delay > 0:
                time.sleep(delay)
    producer.flush()
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Publie le CSV des capteurs dans Kafka.")
    parser.add_argument("--input", type=Path, default=Path("/data/raw/capteurs.csv"))
    parser.add_argument("--live-input", type=Path)
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--topic", default="capteurs")
    parser.add_argument("--replay-delay-seconds", type=float, default=0)
    parser.add_argument("--live-interval-seconds", type=int, default=0)
    args = parser.parse_args()
    if args.replay_delay_seconds < 0 or args.live_interval_seconds < 0:
        parser.error("Les intervalles ne peuvent pas être négatifs.")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda key: key,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        retries=5,
        acks="all",
    )
    try:
        sent = publish_file(producer, args.input, args.topic, args.replay_delay_seconds, False)
        print(f"Rejeu terminé : {sent} mesures publiées dans {args.topic}.", flush=True)
        while args.live_interval_seconds:
            time.sleep(args.live_interval_seconds)
            sent = publish_file(producer, args.live_input or args.input, args.topic, 0, True)
            print(f"Flux simulé : {sent} mesures publiées dans {args.topic}.", flush=True)
    finally:
        producer.close()


if __name__ == "__main__":
    main()