"""Utilitaires Kafka partagés (confluent-kafka)."""

import os


def bootstrap_default() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")


def make_producer(bootstrap: str):
    from confluent_kafka import Producer  # import tardif : inutile pour les tests de format

    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,          # pas de doublon en cas de retry
        "acks": "all",
        "linger.ms": 50,                     # regroupe les messages en lots
        "batch.size": 131072,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 1_000_000,
    })


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    """Crée le topic s'il n'existe pas : N partitions, rétention illimitée (nécessaire au rejeu)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1,
                                            config={"retention.ms": "-1"})])
    for future in futures.values():
        try:
            future.result()
            print(f"Topic {topic} créé ({partitions} partitions, rétention illimitée).", flush=True)
        except Exception as error:  # le topic existe déjà : pas une erreur
            if "TOPIC_ALREADY_EXISTS" not in str(error):
                raise


def topic_message_count(bootstrap: str, topic: str) -> int:
    """Nombre de messages actuellement présents dans le topic (somme high - low sur les partitions)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "agridata-probe"})
    try:
        metadata = consumer.list_topics(topic, timeout=15)
        if topic not in metadata.topics or metadata.topics[topic].error is not None:
            return 0
        total = 0
        for partition in metadata.topics[topic].partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=15)
            total += high - low
        return total
    finally:
        consumer.close()


def send(producer, topic: str, key: bytes, value: bytes) -> None:
    while True:
        try:
            producer.produce(topic, key=key, value=value)
            break
        except BufferError:  # file d'attente pleine : laisser partir les messages
            producer.poll(0.5)
    producer.poll(0)
