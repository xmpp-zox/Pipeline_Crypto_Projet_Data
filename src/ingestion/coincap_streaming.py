"""
Ingestion streaming : Binance WebSocket → Kafka.
Source 2 : prix en temps réel des principales crypto-monnaies.
Produit des messages dans le topic Kafka 'crypto_prices'.

Note : initialement basé sur CoinCap, migré vers Binance car l'API publique
CoinCap requiert désormais une clé d'authentification. Binance fournit un
WebSocket public gratuit sans authentification.
"""

import json
import time
import asyncio
import os
import websockets
from kafka import KafkaProducer
from src.utils.logger import StructuredLogger

logger = StructuredLogger("coincap_streaming")

# Mapping symbole Binance → coin_id (cohérent avec CoinGecko)
SYMBOL_TO_COIN_ID = {
    "BTCUSDT": "bitcoin",
    "ETHUSDT": "ethereum",
    "DOGEUSDT": "dogecoin",
    "ADAUSDT": "cardano",
    "SOLUSDT": "solana",
    "XRPUSDT": "ripple",
    "DOTUSDT": "polkadot",
    "LTCUSDT": "litecoin",
    "LINKUSDT": "chainlink",
    "AVAXUSDT": "avalanche-2",
}

# Stream combiné Binance : un trade par crypto en temps réel
BINANCE_WS_URL = (
    "wss://stream.binance.com:9443/stream?streams="
    + "/".join(s.lower() + "@trade" for s in SYMBOL_TO_COIN_ID.keys())
)
KAFKA_TOPIC = "crypto_prices"


def create_producer():
    """Crée un producteur Kafka avec sérialisation JSON."""
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    logger.info("Connexion au broker Kafka", servers=bootstrap_servers)

    for attempt in range(1, 6):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=3,
            )
            logger.info("Producteur Kafka connecté")
            return producer
        except Exception as e:
            logger.error("Échec connexion Kafka", attempt=attempt, error=str(e))
            time.sleep(5)

    raise ConnectionError("Impossible de se connecter à Kafka après 5 tentatives")


async def stream_prices(producer):
    """Se connecte au WebSocket Binance et envoie les prix à Kafka."""
    while True:
        try:
            async with websockets.connect(BINANCE_WS_URL) as ws:
                logger.info("Connecté au WebSocket Binance")
                async for message in ws:
                    try:
                        payload = json.loads(message)
                        data = payload.get("data", {})
                        symbol = data.get("s")
                        price = data.get("p")
                        trade_time = data.get("T")
                        if not symbol or price is None:
                            continue
                        coin_id = SYMBOL_TO_COIN_ID.get(symbol)
                        if not coin_id:
                            continue
                        record = {
                            "coin_id": coin_id,
                            "price_usd": float(price),
                            "timestamp": int(trade_time) if trade_time else int(time.time() * 1000),
                        }
                        producer.send(KAFKA_TOPIC, value=record)
                    except (ValueError, TypeError) as parse_err:
                        logger.warning("Message ignoré (parse)", error=str(parse_err))
                        continue
                producer.flush()

        except websockets.exceptions.ConnectionClosed:
            logger.warning("Connexion WebSocket fermée, reconnexion dans 5s")
            await asyncio.sleep(5)
        except Exception as e:
            logger.error("Erreur streaming", error=str(e))
            await asyncio.sleep(5)


def main():
    producer = create_producer()
    asyncio.run(stream_prices(producer))


if __name__ == "__main__":
    main()
