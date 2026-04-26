"""
Transformations métier du pipeline crypto.

3 transformations principales :
  1. Nettoyage   : suppression doublons, gestion nulls, normalisation
  2. Agrégation  : moyennes/min/max/volume par jour et par crypto
  3. Enrichissement : moyennes mobiles MA7/MA30 + signaux BUY/SELL/HOLD

+ Bonus : identification des top gainers / losers
"""

import pandas as pd
from src.storage.database import get_connection
from src.utils.logger import StructuredLogger

logger = StructuredLogger("transformations")


# ============================================================
# Fonctions pures (testables sans base de données)
# ============================================================

def clean_dataframe(df):
    """
    Transformation 1 — Nettoyage :
    - Suppression des lignes avec prix null ou négatif
    - Suppression des doublons (coin_id + last_updated)
    - Normalisation des symboles en minuscule
    - Remplissage des valeurs manquantes par 0
    """
    df = df.dropna(subset=["current_price", "last_updated"])
    df = df[df["current_price"] > 0]
    df = df.drop_duplicates(subset=["coin_id", "last_updated"])
    df["symbol"] = df["symbol"].str.lower()
    df["name"] = df["name"].str.strip()
    df["market_cap"] = df["market_cap"].fillna(0)
    df["total_volume"] = df["total_volume"].fillna(0)
    df["price_change_24h"] = df["price_change_24h"].fillna(0)
    df["price_change_percentage_24h"] = df["price_change_percentage_24h"].fillna(0)
    df["circulating_supply"] = df["circulating_supply"].fillna(0)
    return df


def calculate_daily_aggregates(df):
    """
    Transformation 2 — Agrégation :
    - Prix moyen, min, max par jour et par crypto
    - Volume moyen journalier
    - Volatilité intra-journalière (%)
    - Nombre d'enregistrements par jour
    """
    df = df.copy()
    df["date"] = pd.to_datetime(df["last_updated"]).dt.date

    agg = df.groupby(["coin_id", "symbol", "name", "date"]).agg(
        avg_price=("current_price", "mean"),
        min_price=("current_price", "min"),
        max_price=("current_price", "max"),
        avg_volume=("total_volume", "mean"),
        num_records=("current_price", "count"),
    ).reset_index()

    agg["price_volatility"] = (
        (agg["max_price"] - agg["min_price"]) / agg["avg_price"] * 100
    ).round(4)

    return agg


def compute_moving_averages(df, short_window=7, long_window=30):
    """
    Transformation 3 — Enrichissement :
    - Moyenne mobile 7 jours (MA7) et 30 jours (MA30)
    - Signal de trading : BUY (MA7 > MA30), SELL (MA7 < MA30), HOLD (égal)
    """
    result = []
    for coin_id in df["coin_id"].unique():
        coin_data = df[df["coin_id"] == coin_id].sort_values("date").copy()
        coin_data["ma_7d"] = coin_data["avg_price"].rolling(
            window=short_window, min_periods=1
        ).mean()
        coin_data["ma_30d"] = coin_data["avg_price"].rolling(
            window=long_window, min_periods=1
        ).mean()
        coin_data["signal"] = "HOLD"
        coin_data.loc[coin_data["ma_7d"] > coin_data["ma_30d"], "signal"] = "BUY"
        coin_data.loc[coin_data["ma_7d"] < coin_data["ma_30d"], "signal"] = "SELL"
        result.append(coin_data)

    return pd.concat(result, ignore_index=True) if result else pd.DataFrame()


def get_top_movers(df, n=5):
    """
    Bonus — Top Movers :
    - Identifie les n plus gros gainers et losers (variation 24h)
    """
    if df.empty:
        return pd.DataFrame()

    latest = df.sort_values("ingested_at").groupby("coin_id").tail(1)

    gainers = latest.nlargest(n, "price_change_percentage_24h").copy()
    gainers["category"] = "TOP_GAINER"
    gainers["rank"] = range(1, len(gainers) + 1)

    losers = latest.nsmallest(n, "price_change_percentage_24h").copy()
    losers["category"] = "TOP_LOSER"
    losers["rank"] = range(1, len(losers) + 1)

    return pd.concat([gainers, losers], ignore_index=True)


# ============================================================
# Fonctions pipeline (exécutées par Airflow, utilisent la DB)
# ============================================================

def run_clean_market_data():
    """Exécute le nettoyage via SQL et insère dans staging."""
    conn = get_connection()
    try:
        cursor = conn.cursor()

        query = """
            INSERT INTO staging.clean_market_data
                (coin_id, symbol, name, current_price, market_cap, market_cap_rank,
                 total_volume, high_24h, low_24h, price_change_24h,
                 price_change_percentage_24h, circulating_supply, last_updated)
            SELECT DISTINCT ON (coin_id, last_updated)
                coin_id, LOWER(symbol), TRIM(name), current_price,
                COALESCE(market_cap, 0), market_cap_rank,
                COALESCE(total_volume, 0), high_24h, low_24h,
                COALESCE(price_change_24h, 0),
                COALESCE(price_change_percentage_24h, 0),
                COALESCE(circulating_supply, 0),
                last_updated
            FROM raw.coingecko_markets
            WHERE current_price IS NOT NULL
              AND current_price > 0
              AND last_updated IS NOT NULL
            ON CONFLICT (coin_id, last_updated) DO NOTHING
        """
        cursor.execute(query)
        count = cursor.rowcount
        conn.commit()
        cursor.close()
    finally:
        conn.close()

    logger.info("Nettoyage terminé", rows_inserted=count)
    return count


def run_aggregate_daily_prices():
    """Exécute l'agrégation journalière via SQL."""
    conn = get_connection()
    try:
        cursor = conn.cursor()

        query = """
            INSERT INTO analytics.price_summary
                (coin_id, symbol, name, date, avg_price, min_price, max_price,
                 avg_volume, price_volatility, num_records)
            SELECT
                s.coin_id, s.symbol, s.name,
                DATE(s.last_updated) AS date,
                AVG(s.current_price),
                MIN(s.current_price),
                MAX(s.current_price),
                AVG(s.total_volume),
                CASE
                    WHEN AVG(s.current_price) > 0
                    THEN ROUND((MAX(s.current_price) - MIN(s.current_price))
                         / AVG(s.current_price) * 100, 4)
                    ELSE 0
                END,
                COUNT(*)
            FROM staging.clean_market_data s
            GROUP BY s.coin_id, s.symbol, s.name, DATE(s.last_updated)
            ON CONFLICT (coin_id, date) DO UPDATE SET
                avg_price = EXCLUDED.avg_price,
                min_price = EXCLUDED.min_price,
                max_price = EXCLUDED.max_price,
                avg_volume = EXCLUDED.avg_volume,
                price_volatility = EXCLUDED.price_volatility,
                num_records = EXCLUDED.num_records,
                calculated_at = NOW()
        """
        cursor.execute(query)
        count = cursor.rowcount
        conn.commit()
        cursor.close()
    finally:
        conn.close()

    logger.info("Agrégation journalière terminée", rows_upserted=count)
    return count


def run_calculate_moving_averages():
    """Calcule les moyennes mobiles MA7/MA30 via SQL window functions."""
    conn = get_connection()
    try:
        cursor = conn.cursor()

        query = """
        INSERT INTO analytics.moving_averages
            (coin_id, symbol, date, ma_7d, ma_30d, price, signal)
        SELECT
            coin_id, symbol, date,
            AVG(avg_price) OVER w7 AS ma_7d,
            AVG(avg_price) OVER w30 AS ma_30d,
            avg_price,
            CASE
                WHEN AVG(avg_price) OVER w7 > AVG(avg_price) OVER w30 THEN 'BUY'
                WHEN AVG(avg_price) OVER w7 < AVG(avg_price) OVER w30 THEN 'SELL'
                ELSE 'HOLD'
            END
        FROM analytics.price_summary
        WINDOW
            w7  AS (PARTITION BY coin_id ORDER BY date
                    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW),
            w30 AS (PARTITION BY coin_id ORDER BY date
                    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW)
        ON CONFLICT (coin_id, date) DO UPDATE SET
            ma_7d = EXCLUDED.ma_7d,
            ma_30d = EXCLUDED.ma_30d,
            price = EXCLUDED.price,
            signal = EXCLUDED.signal,
            calculated_at = NOW()
    """
        cursor.execute(query)
        count = cursor.rowcount
        conn.commit()
        cursor.close()
    finally:
        conn.close()

    logger.info("Moyennes mobiles calculées", rows_upserted=count)
    return count


def run_identify_top_movers():
    """Identifie les top gainers et losers du jour."""
    conn = get_connection()
    try:
        cursor = conn.cursor()

        cursor.execute(
            "DELETE FROM analytics.top_movers WHERE DATE(calculated_at) = CURRENT_DATE"
        )

        query = """
            INSERT INTO analytics.top_movers
                (coin_id, symbol, name, current_price,
                 price_change_percentage_24h, market_cap, category, rank)
            WITH latest AS (
                SELECT DISTINCT ON (coin_id)
                    coin_id, symbol, name, current_price,
                    price_change_percentage_24h, market_cap
                FROM staging.clean_market_data
                ORDER BY coin_id, ingested_at DESC
            ),
            ranked AS (
                SELECT *,
                    ROW_NUMBER() OVER (ORDER BY price_change_percentage_24h DESC) AS gainer_rank,
                    ROW_NUMBER() OVER (ORDER BY price_change_percentage_24h ASC)  AS loser_rank
                FROM latest
            )
            SELECT coin_id, symbol, name, current_price,
                   price_change_percentage_24h, market_cap,
                   'TOP_GAINER', gainer_rank
            FROM ranked WHERE gainer_rank <= 5
            UNION ALL
            SELECT coin_id, symbol, name, current_price,
                   price_change_percentage_24h, market_cap,
                   'TOP_LOSER', loser_rank
            FROM ranked WHERE loser_rank <= 5
        """
        cursor.execute(query)
        count = cursor.rowcount
        conn.commit()
        cursor.close()
    finally:
        conn.close()

    logger.info("Top movers identifiés", rows_inserted=count)
    return count


def run_all_transformations():
    """Exécute toutes les transformations dans l'ordre."""
    logger.info("Début de toutes les transformations")
    run_clean_market_data()
    run_aggregate_daily_prices()
    run_calculate_moving_averages()
    run_identify_top_movers()
    logger.info("Toutes les transformations terminées")
