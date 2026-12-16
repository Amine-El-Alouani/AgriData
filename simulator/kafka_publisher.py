"""Publie les mesures de capteurs dans le topic Kafka `capteurs`.

1. Replay : relit le CSV d'historique (trié par ts) et le publie. Ignoré si le topic contient déjà
   des messages (évite de dupliquer l'historique à chaque redémarrage), sauf --force-replay.
2. Live (--live-interval-seconds > 0) : continue la simulation à partir du dernier état de l'historique,
   un pas de 15 min toutes les N secondes, horodaté à l'heure réelle.
"""

import argparse
import csv
import time
from pathlib import Path

from kafka_common import bootstrap_default, ensure_topic, make_producer, send, topic_message_count
from simcore import (Simulator, TICK_MINUTES, common_days, fmt_ts, live_ticks, live_weather, load_config,
                     load_weather, read_last_state)

ROOT = Path(__file__).resolve().parents[1]


def to_message(row) -> tuple[bytes, bytes]:
    """Clé = sensor_id (ordre conservé par capteur), valeur = JSON conforme à schemas/capteurs.schema.json.

    Les nombres du CSV sont déjà formatés : on les insère tels quels (plus rapide que json.dumps)."""
    sensor_id, parcel_id, ts, moisture, temperature, irrigation, version = row[:7]
    value = (f'{{"sensor_id":"{sensor_id}","parcel_id":"{parcel_id}","ts":"{ts}","soil_moisture":{moisture},'
             f'"soil_temp":{temperature},"irrigation_mm":{irrigation},"schema_version":"{version}"}}')
    return sensor_id.encode(), value.encode()


def replay(producer, path: Path, topic: str, speedup: float) -> int:
    count = 0
    previous_ts = None
    started = time.time()
    with path.open(newline="", encoding="utf-8") as file:
        reader = csv.reader(file)
        next(reader)  # en-tête
        for row in reader:
            if speedup > 0 and previous_ts is not None and row[2] != previous_ts:
                time.sleep(TICK_MINUTES * 60 / speedup)
            previous_ts = row[2]
            key, value = to_message(row)
            send(producer, topic, key, value)
            count += 1
            if count % 500_000 == 0:
                print(f"{count} messages publiés ({count / (time.time() - started):.0f}/s)", flush=True)
    producer.flush()
    print(f"Replay terminé : {count} messages dans {topic} en {time.time() - started:.0f}s.", flush=True)
    return count


def run_live(args, producer) -> None:
    parcels, culture_cfg = load_config(args.zones, args.cultures, args.parcels)
    zones = {parcel["zone"] for parcel in parcels}
    weather = load_weather(args.weather_dir, zones)
    import random

    simulator = Simulator(parcels, culture_cfg, args.sensors_per_parcel, random.Random(args.seed + 1),
                          outlier_rate=args.outlier_rate, duplicate_rate=args.duplicate_rate,
                          outage_rate=args.outage_rate)
    simulator.restore(read_last_state(args.input))
    print(f"Mode live : un pas de {TICK_MINUTES} min toutes les {args.live_interval_seconds}s.", flush=True)
    for moment, rows in live_ticks(simulator, live_weather(weather, zones)):
        for row in rows:
            key, value = to_message([row[name] for name in
                                     ("sensor_id", "parcel_id", "ts", "soil_moisture", "soil_temp",
                                      "irrigation_mm", "schema_version")])
            send(producer, args.topic, key, value)
        producer.flush()
        print(f"{fmt_ts(moment)} : {len(rows)} messages", flush=True)
        time.sleep(args.live_interval_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description="Publie les mesures des capteurs dans Kafka.")
    parser.add_argument("--input", type=Path, default=ROOT / "data" / "raw" / "capteurs-history.csv")
    parser.add_argument("--zones", type=Path, default=ROOT / "config" / "zones.csv")
    parser.add_argument("--cultures", type=Path, default=ROOT / "config" / "cultures.csv")
    parser.add_argument("--parcels", type=Path, default=ROOT / "data" / "raw" / "parcelles.csv")
    parser.add_argument("--weather-dir", type=Path, default=ROOT / "data" / "raw" / "meteo")
    parser.add_argument("--bootstrap-servers", default=bootstrap_default())
    parser.add_argument("--topic", default="capteurs")
    parser.add_argument("--partitions", type=int, default=6)
    parser.add_argument("--speedup", type=float, default=0.0,
                        help="Secondes simulées par seconde réelle (0 = le plus vite possible)")
    parser.add_argument("--force-replay", action="store_true", help="Rejouer même si le topic n'est pas vide")
    parser.add_argument("--live-interval-seconds", type=int, default=0, help="0 = pas de mode live")
    parser.add_argument("--sensors-per-parcel", type=int, default=2)
    parser.add_argument("--outlier-rate", type=float, default=0.005)
    parser.add_argument("--duplicate-rate", type=float, default=0.015)
    parser.add_argument("--outage-rate", type=float, default=0.005)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.speedup < 0 or args.live_interval_seconds < 0:
        parser.error("--speedup et --live-interval-seconds ne peuvent pas être négatifs.")

    ensure_topic(args.bootstrap_servers, args.topic, args.partitions)
    producer = make_producer(args.bootstrap_servers)
    existing = topic_message_count(args.bootstrap_servers, args.topic)
    if existing and not args.force_replay:
        print(f"Le topic {args.topic} contient déjà {existing} messages : replay ignoré (--force-replay pour forcer).",
              flush=True)
    else:
        replay(producer, args.input, args.topic, args.speedup)
    if args.live_interval_seconds:
        run_live(args, producer)


if __name__ == "__main__":
    main()
