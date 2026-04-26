import os
import psycopg2
from psycopg2.extras import execute_values
from src.utils.logger import StructuredLogger

logger = StructuredLogger("database")


def get_connection():
    """Crée et retourne une connexion PostgreSQL."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "crypto_user"),
        password=os.getenv("POSTGRES_PASSWORD", "crypto_pass"),
        database=os.getenv("POSTGRES_DB", "crypto_dw"),
    )


def insert_coingecko_data(data):
    """Insère les données CoinGecko dans la table raw.coingecko_markets."""
    conn = get_connection()
    try:
        cursor = conn.cursor()

        values = []
        for coin in data:
            values.append((
                coin.get("id"),
                coin.get("symbol"),
                coin.get("name"),
                coin.get("current_price"),
                coin.get("market_cap"),
                coin.get("market_cap_rank"),
                coin.get("total_volume"),
                coin.get("high_24h"),
                coin.get("low_24h"),
                coin.get("price_change_24h"),
                coin.get("price_change_percentage_24h"),
                coin.get("circulating_supply"),
                coin.get("total_supply"),
                coin.get("max_supply"),
                coin.get("ath"),
                coin.get("atl"),
                coin.get("last_updated"),
            ))

        query = """
            INSERT INTO raw.coingecko_markets
                (coin_id, symbol, name, current_price, market_cap, market_cap_rank,
                 total_volume, high_24h, low_24h, price_change_24h,
                 price_change_percentage_24h, circulating_supply, total_supply,
                 max_supply, ath, atl, last_updated)
            VALUES %s
        """
        execute_values(cursor, query, values)
        conn.commit()
        logger.info("Données CoinGecko insérées", count=len(values))
        cursor.close()
    finally:
        conn.close()


def insert_realtime_prices(records):
    """Insère un batch de prix temps réel dans raw.coincap_realtime_prices."""
    conn = get_connection()
    try:
        cursor = conn.cursor()

        query = """
            INSERT INTO raw.coincap_realtime_prices (coin_id, price_usd, event_timestamp)
            VALUES %s
        """
        execute_values(cursor, query, records)
        conn.commit()
        cursor.close()
    finally:
        conn.close()
