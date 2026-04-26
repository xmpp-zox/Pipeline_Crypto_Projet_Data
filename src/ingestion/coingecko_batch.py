"""
Ingestion batch depuis l'API CoinGecko.
Source 1 : données de marché (prix, volume, market cap) pour les top 50 cryptos.
Planification : toutes les heures via Airflow.
"""

import time
import requests
from src.storage.database import insert_coingecko_data
from src.utils.logger import StructuredLogger

logger = StructuredLogger("coingecko_batch")

COINGECKO_URL = "https://api.coingecko.com/api/v3/coins/markets"


def fetch_market_data(vs_currency="usd", per_page=50, page=1, max_retries=3):
    """
    Récupère les données de marché depuis CoinGecko avec mécanisme de retry.
    Retry exponentiel en cas d'échec (2s, 4s, 8s).
    """
    params = {
        "vs_currency": vs_currency,
        "order": "market_cap_desc",
        "per_page": per_page,
        "page": page,
        "sparkline": "false",
    }

    for attempt in range(1, max_retries + 1):
        try:
            logger.info(
                "Récupération des données CoinGecko",
                attempt=attempt,
                page=page,
                per_page=per_page,
            )
            response = requests.get(COINGECKO_URL, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            logger.info("Données récupérées avec succès", num_coins=len(data))
            return data

        except requests.exceptions.RequestException as e:
            logger.error(
                "Échec de la requête CoinGecko",
                attempt=attempt,
                error=str(e),
            )
            if attempt < max_retries:
                wait_time = 2 ** attempt
                logger.info("Nouvelle tentative dans", wait_seconds=wait_time)
                time.sleep(wait_time)
            else:
                logger.error("Nombre maximum de tentatives atteint", max_retries=max_retries)
                raise


def ingest():
    """Fonction principale d'ingestion batch appelée par Airflow."""
    logger.info("Début de l'ingestion batch CoinGecko")
    data = fetch_market_data()
    insert_coingecko_data(data)
    logger.info("Ingestion batch terminée", records=len(data))
    return len(data)


if __name__ == "__main__":
    ingest()
