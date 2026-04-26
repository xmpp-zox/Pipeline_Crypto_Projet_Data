"""
Tests unitaires sur les fonctions de transformation.
Testent les fonctions pures (sans base de données).
"""

import pytest
import pandas as pd
from datetime import datetime
from src.transformation.transformations import (
    clean_dataframe,
    calculate_daily_aggregates,
    compute_moving_averages,
    get_top_movers,
)


@pytest.fixture
def sample_market_data():
    """Jeu de données de test simulant les données CoinGecko."""
    return pd.DataFrame({
        "coin_id": ["bitcoin", "ethereum", "bitcoin", "ethereum", "dogecoin", "bitcoin"],
        "symbol": ["BTC", "ETH", "BTC", "ETH", " DOGE ", "BTC"],
        "name": ["Bitcoin", "Ethereum", " Bitcoin ", "Ethereum", "Dogecoin", "Bitcoin"],
        "current_price": [67000.0, 3500.0, 67100.0, 3510.0, 0.15, -100.0],
        "market_cap": [1300000000000, 420000000000, 1310000000000, None, 20000000000, 1300000000000],
        "market_cap_rank": [1, 2, 1, 2, 10, 1],
        "total_volume": [30000000000, 15000000000, 31000000000, None, 2000000000, 30000000000],
        "high_24h": [68000, 3600, 68100, 3610, 0.16, 68000],
        "low_24h": [66000, 3400, 66100, 3410, 0.14, 66000],
        "price_change_24h": [500, -50, 600, None, 0.01, 500],
        "price_change_percentage_24h": [0.75, -1.4, 0.9, None, 7.14, 0.75],
        "circulating_supply": [19500000, 120000000, 19500000, 120000000, None, 19500000],
        "last_updated": [
            "2024-01-15 10:00:00",
            "2024-01-15 10:00:00",
            "2024-01-15 11:00:00",
            "2024-01-15 11:00:00",
            "2024-01-15 10:00:00",
            None,
        ],
        "ingested_at": [
            datetime(2024, 1, 15, 10, 5),
            datetime(2024, 1, 15, 10, 5),
            datetime(2024, 1, 15, 11, 5),
            datetime(2024, 1, 15, 11, 5),
            datetime(2024, 1, 15, 10, 5),
            datetime(2024, 1, 15, 10, 5),
        ],
    })


def test_clean_removes_null_prices(sample_market_data):
    """Vérifie que les lignes avec last_updated null sont supprimées."""
    result = clean_dataframe(sample_market_data)
    assert result["last_updated"].isna().sum() == 0


def test_clean_removes_negative_prices(sample_market_data):
    """Vérifie que les lignes avec prix négatif sont supprimées."""
    result = clean_dataframe(sample_market_data)
    assert (result["current_price"] > 0).all()


def test_clean_normalizes_symbols(sample_market_data):
    """Vérifie que les symboles sont normalisés en minuscule."""
    result = clean_dataframe(sample_market_data)
    assert (result["symbol"] == result["symbol"].str.lower()).all()


def test_clean_fills_missing_values(sample_market_data):
    """Vérifie que les valeurs manquantes sont remplacées par 0."""
    result = clean_dataframe(sample_market_data)
    assert result["market_cap"].isna().sum() == 0
    assert result["total_volume"].isna().sum() == 0
    assert result["price_change_percentage_24h"].isna().sum() == 0


def test_clean_strips_names(sample_market_data):
    """Vérifie que les espaces superflus sont supprimés des noms."""
    result = clean_dataframe(sample_market_data)
    for name in result["name"]:
        assert name == name.strip()


def test_aggregate_calculates_correct_values():
    """Vérifie les calculs d'agrégation journalière."""
    df = pd.DataFrame({
        "coin_id": ["bitcoin", "bitcoin", "bitcoin"],
        "symbol": ["btc", "btc", "btc"],
        "name": ["Bitcoin", "Bitcoin", "Bitcoin"],
        "current_price": [60000.0, 62000.0, 61000.0],
        "total_volume": [30e9, 32e9, 31e9],
        "last_updated": ["2024-01-15 10:00", "2024-01-15 12:00", "2024-01-15 14:00"],
    })

    result = calculate_daily_aggregates(df)
    assert len(result) == 1
    assert result.iloc[0]["avg_price"] == pytest.approx(61000.0, rel=1e-4)
    assert result.iloc[0]["min_price"] == 60000.0
    assert result.iloc[0]["max_price"] == 62000.0
    assert result.iloc[0]["num_records"] == 3


def test_aggregate_volatility_calculation():
    """Vérifie le calcul de la volatilité intra-journalière."""
    df = pd.DataFrame({
        "coin_id": ["bitcoin", "bitcoin"],
        "symbol": ["btc", "btc"],
        "name": ["Bitcoin", "Bitcoin"],
        "current_price": [50000.0, 60000.0],
        "total_volume": [30e9, 30e9],
        "last_updated": ["2024-01-15 10:00", "2024-01-15 14:00"],
    })

    result = calculate_daily_aggregates(df)
    expected_volatility = (60000 - 50000) / 55000 * 100
    assert result.iloc[0]["price_volatility"] == pytest.approx(expected_volatility, rel=1e-3)


def test_moving_averages_generates_signals():
    """Vérifie que les signaux BUY/SELL/HOLD sont correctement générés."""
    dates = pd.date_range("2024-01-01", periods=10, freq="D")
    df = pd.DataFrame({
        "coin_id": ["bitcoin"] * 10,
        "symbol": ["btc"] * 10,
        "date": dates,
        "avg_price": [100, 105, 110, 115, 120, 125, 130, 135, 140, 145],
    })

    result = compute_moving_averages(df, short_window=3, long_window=7)
    assert "signal" in result.columns
    assert set(result["signal"].unique()).issubset({"BUY", "SELL", "HOLD"})


def test_top_movers_returns_correct_categories():
    """Vérifie que les top movers contiennent les catégories TOP_GAINER et TOP_LOSER."""
    df = pd.DataFrame({
        "coin_id": [f"coin_{i}" for i in range(10)],
        "symbol": [f"C{i}" for i in range(10)],
        "name": [f"Coin {i}" for i in range(10)],
        "current_price": [100 + i * 10 for i in range(10)],
        "price_change_percentage_24h": [-5, -3, -1, 0, 1, 3, 5, 7, 9, 12],
        "market_cap": [1e9] * 10,
        "ingested_at": [datetime(2024, 1, 15, 10, 0)] * 10,
    })

    result = get_top_movers(df, n=3)
    assert "TOP_GAINER" in result["category"].values
    assert "TOP_LOSER" in result["category"].values
    assert len(result[result["category"] == "TOP_GAINER"]) == 3
    assert len(result[result["category"] == "TOP_LOSER"]) == 3
