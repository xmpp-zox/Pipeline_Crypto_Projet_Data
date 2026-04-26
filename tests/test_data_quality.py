"""
Tests de qualité des données.
Vérifient les contraintes et invariants attendus sur les données.
"""

import pytest
import pandas as pd
from datetime import datetime


@pytest.fixture
def valid_market_data():
    """Jeu de données valide pour les tests de qualité."""
    return pd.DataFrame({
        "coin_id": ["bitcoin", "ethereum", "solana"],
        "symbol": ["btc", "eth", "sol"],
        "name": ["Bitcoin", "Ethereum", "Solana"],
        "current_price": [67000.0, 3500.0, 120.0],
        "market_cap": [1.3e12, 4.2e11, 5.2e10],
        "market_cap_rank": [1, 2, 5],
        "total_volume": [3e10, 1.5e10, 3e9],
        "price_change_percentage_24h": [1.5, -0.8, 3.2],
        "last_updated": [
            datetime(2024, 1, 15, 10, 0),
            datetime(2024, 1, 15, 10, 0),
            datetime(2024, 1, 15, 10, 0),
        ],
    })


def test_no_null_coin_ids(valid_market_data):
    """Qualité : aucun coin_id ne doit être null."""
    assert valid_market_data["coin_id"].notna().all()


def test_no_null_prices(valid_market_data):
    """Qualité : aucun prix ne doit être null."""
    assert valid_market_data["current_price"].notna().all()


def test_prices_are_positive(valid_market_data):
    """Qualité : tous les prix doivent être strictement positifs."""
    assert (valid_market_data["current_price"] > 0).all()


def test_no_duplicate_coin_ids(valid_market_data):
    """Qualité : pas de doublons sur coin_id pour un même timestamp."""
    duplicates = valid_market_data.duplicated(
        subset=["coin_id", "last_updated"], keep=False
    )
    assert not duplicates.any()


def test_market_cap_rank_is_positive(valid_market_data):
    """Qualité : le rang market cap doit être positif."""
    assert (valid_market_data["market_cap_rank"] > 0).all()


def test_schema_completeness(valid_market_data):
    """Qualité : toutes les colonnes attendues sont présentes."""
    expected_columns = {
        "coin_id", "symbol", "name", "current_price",
        "market_cap", "market_cap_rank", "total_volume",
        "price_change_percentage_24h", "last_updated",
    }
    assert expected_columns.issubset(set(valid_market_data.columns))


def test_price_change_within_bounds(valid_market_data):
    """Qualité : la variation 24h doit être dans une plage raisonnable (-100%, +1000%)."""
    pct = valid_market_data["price_change_percentage_24h"]
    assert (pct >= -100).all()
    assert (pct <= 1000).all()
