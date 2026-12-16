"""Publie la météo (CSV de data/raw/meteo/) dans le topic Kafka `meteo`.

Solution de repli tant que le flux NiFi n'est pas opérationnel : même topic, même format
(une ligne = un message {zone, ts, temp, rain, radiation, et0}). Ignoré si le topic n'est pas vide.
"""

import argparse
import csv
from pathlib import Path

from kafka_common import bootstrap_default, ensure_topic, make_producer, send, topic_message_count

ROOT = Path(__file__).resolve().parents[1]


def to_message(row: dict[str, str]) -> tuple[bytes, bytes]:
    def number(name: str) -> str:
        return str(float(row[name] or 0))

    value = (f'{{"zone":"{row["zone"]}","ts":"{row["ts"]}","temp":{number("temp")},"rain":{number("rain")},'
             f'"radiation":{number("radiation")},"et0":{number("et0")}}}')
    return row["zone"].encode(), value.encode()


def main() -> None:
    parser = argparse.ArgumentParser(description="Publie la météo CSV dans Kafka (topic meteo).")
    parser.add_argument("--weather-dir", type=Path, default=ROOT / "data" / "raw" / "meteo")
    parser.add_argument("--bootstrap-servers", default=bootstrap_default())
    parser.add_argument("--topic", default="meteo")
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--force", action="store_true", help="Publier même si le topic n'est pas vide")
    args = parser.parse_args()

    ensure_topic(args.bootstrap_servers, args.topic, args.partitions)
    existing = topic_message_count(args.bootstrap_servers, args.topic)
    if existing and not args.force:
        print(f"Le topic {args.topic} contient déjà {existing} messages : rien à publier.", flush=True)
        return
    producer = make_producer(args.bootstrap_servers)
    count = 0
    for path in sorted(args.weather_dir.glob("*.csv")):
        with path.open(newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                key, value = to_message(row)
                send(producer, args.topic, key, value)
                count += 1
    producer.flush()
    print(f"{count} messages publiés dans {args.topic}.", flush=True)


if __name__ == "__main__":
    main()
