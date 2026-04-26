#!/bin/bash
set -e

# ============================================================
# Script d'initialisation de la base de données PostgreSQL
# Crée la base airflow_db + les schémas et tables du data warehouse
# ============================================================

# Créer la base de données pour Airflow
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
    CREATE DATABASE airflow_db;
EOSQL

# Créer les schémas du data warehouse (architecture medallion)
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL

    -- ===========================================
    -- BRONZE : Données brutes (raw)
    -- ===========================================
    CREATE SCHEMA IF NOT EXISTS raw;

    CREATE TABLE raw.coingecko_markets (
        id SERIAL PRIMARY KEY,
        coin_id VARCHAR(100),
        symbol VARCHAR(20),
        name VARCHAR(200),
        current_price NUMERIC(20, 8),
        market_cap NUMERIC(30, 2),
        market_cap_rank INTEGER,
        total_volume NUMERIC(30, 2),
        high_24h NUMERIC(20, 8),
        low_24h NUMERIC(20, 8),
        price_change_24h NUMERIC(20, 8),
        price_change_percentage_24h NUMERIC(10, 4),
        circulating_supply NUMERIC(30, 2),
        total_supply NUMERIC(30, 2),
        max_supply NUMERIC(30, 2),
        ath NUMERIC(20, 8),
        atl NUMERIC(20, 8),
        last_updated TIMESTAMP,
        ingested_at TIMESTAMP DEFAULT NOW()
    );

    CREATE TABLE raw.coincap_realtime_prices (
        id SERIAL PRIMARY KEY,
        coin_id VARCHAR(100),
        price_usd NUMERIC(20, 8),
        event_timestamp TIMESTAMP,
        ingested_at TIMESTAMP DEFAULT NOW()
    );

    CREATE INDEX idx_raw_coingecko_coin_id ON raw.coingecko_markets(coin_id);
    CREATE INDEX idx_raw_coingecko_ingested ON raw.coingecko_markets(ingested_at);
    CREATE INDEX idx_raw_coincap_coin_id ON raw.coincap_realtime_prices(coin_id);
    CREATE INDEX idx_raw_coincap_timestamp ON raw.coincap_realtime_prices(event_timestamp);

    -- ===========================================
    -- SILVER : Données nettoyées (staging)
    -- ===========================================
    CREATE SCHEMA IF NOT EXISTS staging;

    CREATE TABLE staging.clean_market_data (
        id SERIAL PRIMARY KEY,
        coin_id VARCHAR(100) NOT NULL,
        symbol VARCHAR(20) NOT NULL,
        name VARCHAR(200) NOT NULL,
        current_price NUMERIC(20, 8) NOT NULL,
        market_cap NUMERIC(30, 2),
        market_cap_rank INTEGER,
        total_volume NUMERIC(30, 2),
        high_24h NUMERIC(20, 8),
        low_24h NUMERIC(20, 8),
        price_change_24h NUMERIC(20, 8),
        price_change_percentage_24h NUMERIC(10, 4),
        circulating_supply NUMERIC(30, 2),
        last_updated TIMESTAMP NOT NULL,
        ingested_at TIMESTAMP DEFAULT NOW(),
        UNIQUE(coin_id, last_updated)
    );

    CREATE INDEX idx_staging_coin_id ON staging.clean_market_data(coin_id);
    CREATE INDEX idx_staging_last_updated ON staging.clean_market_data(last_updated);

    -- ===========================================
    -- GOLD : Données agrégées (analytics)
    -- ===========================================
    CREATE SCHEMA IF NOT EXISTS analytics;

    CREATE TABLE analytics.price_summary (
        id SERIAL PRIMARY KEY,
        coin_id VARCHAR(100) NOT NULL,
        symbol VARCHAR(20),
        name VARCHAR(200),
        date DATE NOT NULL,
        avg_price NUMERIC(20, 8),
        min_price NUMERIC(20, 8),
        max_price NUMERIC(20, 8),
        avg_volume NUMERIC(30, 2),
        price_volatility NUMERIC(10, 4),
        num_records INTEGER,
        calculated_at TIMESTAMP DEFAULT NOW(),
        UNIQUE(coin_id, date)
    );

    CREATE TABLE analytics.moving_averages (
        id SERIAL PRIMARY KEY,
        coin_id VARCHAR(100) NOT NULL,
        symbol VARCHAR(20),
        date DATE NOT NULL,
        ma_7d NUMERIC(20, 8),
        ma_30d NUMERIC(20, 8),
        price NUMERIC(20, 8),
        signal VARCHAR(10),
        calculated_at TIMESTAMP DEFAULT NOW(),
        UNIQUE(coin_id, date)
    );

    CREATE TABLE analytics.top_movers (
        id SERIAL PRIMARY KEY,
        coin_id VARCHAR(100) NOT NULL,
        symbol VARCHAR(20),
        name VARCHAR(200),
        current_price NUMERIC(20, 8),
        price_change_percentage_24h NUMERIC(10, 4),
        market_cap NUMERIC(30, 2),
        category VARCHAR(20),
        rank INTEGER,
        calculated_at TIMESTAMP DEFAULT NOW()
    );

    CREATE INDEX idx_analytics_summary_coin ON analytics.price_summary(coin_id, date);
    CREATE INDEX idx_analytics_ma_coin ON analytics.moving_averages(coin_id, date);
    CREATE INDEX idx_analytics_movers_cat ON analytics.top_movers(category);

EOSQL

echo "Base de données initialisée avec succès."
