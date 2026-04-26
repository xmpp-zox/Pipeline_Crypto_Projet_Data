"""
Consommateur Kafka : lit les prix temps réel depuis le topic 'crypto_prices'
et les insère dans PostgreSQL (raw.coincap_realtime_prices).
"""

import json
import os
import time
from datetime import datetime, timezone
from kafka import KafkaConsumer
from src.storage.database import insert_realtime_prices
from src.utils.logger import StructuredLogger

logger = StructuredLogger("kafka_consumer")

KAFKA_TOPIC = "crypto_prices"
BATCH_SIZE = 100


def create_consumer():
    """Crée un consommateur Kafka avec retry."""
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    for attempt in range(1, 6):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="crypto_consumer_group",
                consumer_timeout_ms=-1,
            )
            logger.info("Consommateur Kafka connecté", topic=KAFKA_TOPIC)
            return consumer
        except Exception as e:
            logger.error("Échec connexion Kafka", attempt=attempt, error=str(e))
            time.sleep(5)

    raise ConnectionError("Impossible de se connecter à Kafka après 5 tentatives")


def consume():
    """Consomme les messages Kafka et insère par batch dans PostgreSQL."""
    consumer = create_consumer()
    batch = []

    logger.info("Début de la consommation Kafka")

    for message in consumer:
        data = message.value
        batch.append((
            data["coin_id"],
            data["price_usd"],
            datetime.fromtimestamp(data["timestamp"] / 1000, tz=timezone.utc),
        ))

        if len(batch) >= BATCH_SIZE:
            try:
                insert_realtime_prices(batch)
                logger.info("Batch inséré dans PostgreSQL", count=len(batch))
            except Exception as e:
                logger.error("Erreur insertion batch", error=str(e))
            batch = []


if __name__ == "__main__":
    consume()
