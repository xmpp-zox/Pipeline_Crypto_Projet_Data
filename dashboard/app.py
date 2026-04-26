"""
Dashboard Streamlit — Visualisation des données crypto-monnaies.
Accessible sur http://localhost:8501
"""

import os
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
from datetime import datetime, timedelta

# ============================================================
# Configuration de la page
# ============================================================
st.set_page_config(
    page_title="Crypto Pipeline Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("📊 Dashboard Crypto-Monnaies")
st.markdown("Pipeline Data Engineering End-to-End — Données en temps réel et analyse de marché")


# ============================================================
# Connexion à la base de données
# ============================================================
@st.cache_resource
def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "crypto_user"),
        password=os.getenv("POSTGRES_PASSWORD", "crypto_pass"),
        database=os.getenv("POSTGRES_DB", "crypto_dw"),
    )


def run_query(query, params=None):
    conn = get_connection()
    try:
        return pd.read_sql_query(query, conn, params=params)
    except Exception:
        try:
            conn.close()
        except Exception:
            pass
        st.cache_resource.clear()
        conn = get_connection()
        return pd.read_sql_query(query, conn, params=params)


# ============================================================
# Sidebar — Filtres
# ============================================================
st.sidebar.header("⚙️ Filtres")

coins_df = run_query(
    "SELECT DISTINCT coin_id, symbol FROM staging.clean_market_data ORDER BY coin_id"
)
if not coins_df.empty:
    available_coins = coins_df["coin_id"].tolist()
    selected_coins = st.sidebar.multiselect(
        "Crypto-monnaies",
        available_coins,
        default=available_coins[:5],
    )
else:
    selected_coins = []

date_range = st.sidebar.selectbox(
    "Période",
    ["7 jours", "30 jours", "90 jours", "Tout"],
    index=1,
)

date_map = {"7 jours": 7, "30 jours": 30, "90 jours": 90, "Tout": 3650}
days = date_map[date_range]

auto_refresh = st.sidebar.checkbox("Rafraîchissement auto (30s)", value=False)
if auto_refresh:
    import time
    time.sleep(30)
    st.rerun()

# ============================================================
# Onglets principaux
# ============================================================
tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "📈 Vue d'ensemble",
    "📉 Évolution des prix",
    "📊 Moyennes mobiles",
    "🔥 Top Movers",
    "⚡ Prix temps réel",
])

# ============================================================
# Tab 1 : Vue d'ensemble — KPIs
# ============================================================
with tab1:
    st.subheader("Vue d'ensemble du marché")

    kpi_df = run_query("""
        SELECT
            COUNT(DISTINCT coin_id) AS total_coins,
            SUM(market_cap) AS total_market_cap,
            SUM(total_volume) AS total_volume_24h,
            AVG(price_change_percentage_24h) AS avg_change_24h
        FROM staging.clean_market_data
        WHERE ingested_at = (SELECT MAX(ingested_at) FROM staging.clean_market_data)
    """)

    if not kpi_df.empty and kpi_df.iloc[0]["total_coins"] is not None:
        row = kpi_df.iloc[0]
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Cryptos suivies", f"{int(row['total_coins'])}")
        col2.metric(
            "Market Cap Total",
            f"${row['total_market_cap']:,.0f}" if row["total_market_cap"] else "N/A",
        )
        col3.metric(
            "Volume 24h",
            f"${row['total_volume_24h']:,.0f}" if row["total_volume_24h"] else "N/A",
        )
        col4.metric(
            "Variation moy. 24h",
            f"{row['avg_change_24h']:.2f}%" if row["avg_change_24h"] else "N/A",
        )
    else:
        st.info("En attente des premières données... Le pipeline doit s'exécuter au moins une fois.")

    st.divider()

    market_df = run_query("""
        SELECT DISTINCT ON (coin_id)
            coin_id, symbol, name, current_price, market_cap,
            market_cap_rank, total_volume, price_change_percentage_24h
        FROM staging.clean_market_data
        ORDER BY coin_id, ingested_at DESC
    """)

    if not market_df.empty:
        st.dataframe(
            market_df.sort_values("market_cap_rank").reset_index(drop=True),
            use_container_width=True,
            column_config={
                "current_price": st.column_config.NumberColumn("Prix ($)", format="$%.2f"),
                "market_cap": st.column_config.NumberColumn("Market Cap ($)", format="$%.0f"),
                "total_volume": st.column_config.NumberColumn("Volume 24h ($)", format="$%.0f"),
                "price_change_percentage_24h": st.column_config.NumberColumn("Var. 24h (%)", format="%.2f%%"),
            },
        )

# ============================================================
# Tab 2 : Évolution des prix
# ============================================================
with tab2:
    st.subheader("Évolution des prix")

    if selected_coins:
        price_df = run_query("""
            SELECT coin_id, symbol, date, avg_price, avg_volume
            FROM analytics.price_summary
            WHERE coin_id = ANY(%s)
              AND date >= CURRENT_DATE - %s * INTERVAL '1 day'
            ORDER BY date
        """, (selected_coins, days))

        if not price_df.empty:
            fig_price = px.line(
                price_df,
                x="date",
                y="avg_price",
                color="coin_id",
                title="Prix moyen journalier (USD)",
                labels={"avg_price": "Prix ($)", "date": "Date", "coin_id": "Crypto"},
            )
            fig_price.update_layout(hovermode="x unified")
            st.plotly_chart(fig_price, use_container_width=True)

            fig_vol = px.bar(
                price_df,
                x="date",
                y="avg_volume",
                color="coin_id",
                title="Volume moyen journalier (USD)",
                labels={"avg_volume": "Volume ($)", "date": "Date"},
            )
            st.plotly_chart(fig_vol, use_container_width=True)
        else:
            st.info("Aucune donnée de prix disponible pour la période sélectionnée.")
    else:
        st.warning("Sélectionnez au moins une crypto-monnaie dans le filtre.")

# ============================================================
# Tab 3 : Moyennes mobiles & signaux
# ============================================================
with tab3:
    st.subheader("Moyennes mobiles & Signaux de trading")

    if selected_coins:
        coin_select = st.selectbox(
            "Choisir une crypto", selected_coins, key="ma_coin"
        )

        ma_df = run_query("""
            SELECT coin_id, date, price, ma_7d, ma_30d, signal
            FROM analytics.moving_averages
            WHERE coin_id = %s
              AND date >= CURRENT_DATE - %s * INTERVAL '1 day'
            ORDER BY date
        """, (coin_select, days))

        if not ma_df.empty:
            fig_ma = go.Figure()
            fig_ma.add_trace(go.Scatter(
                x=ma_df["date"], y=ma_df["price"],
                name="Prix", line=dict(color="white", width=1),
            ))
            fig_ma.add_trace(go.Scatter(
                x=ma_df["date"], y=ma_df["ma_7d"],
                name="MA 7 jours", line=dict(color="cyan", width=2),
            ))
            fig_ma.add_trace(go.Scatter(
                x=ma_df["date"], y=ma_df["ma_30d"],
                name="MA 30 jours", line=dict(color="orange", width=2),
            ))

            buy_signals = ma_df[ma_df["signal"] == "BUY"]
            sell_signals = ma_df[ma_df["signal"] == "SELL"]

            fig_ma.add_trace(go.Scatter(
                x=buy_signals["date"], y=buy_signals["price"],
                mode="markers", name="Signal BUY",
                marker=dict(color="green", size=8, symbol="triangle-up"),
            ))
            fig_ma.add_trace(go.Scatter(
                x=sell_signals["date"], y=sell_signals["price"],
                mode="markers", name="Signal SELL",
                marker=dict(color="red", size=8, symbol="triangle-down"),
            ))

            fig_ma.update_layout(
                title=f"Moyennes mobiles — {coin_select.upper()}",
                xaxis_title="Date",
                yaxis_title="Prix ($)",
                template="plotly_dark",
                hovermode="x unified",
            )
            st.plotly_chart(fig_ma, use_container_width=True)

            signal_counts = ma_df["signal"].value_counts()
            col1, col2, col3 = st.columns(3)
            col1.metric("🟢 BUY", signal_counts.get("BUY", 0))
            col2.metric("🔴 SELL", signal_counts.get("SELL", 0))
            col3.metric("🟡 HOLD", signal_counts.get("HOLD", 0))
        else:
            st.info("Pas assez de données pour calculer les moyennes mobiles.")

# ============================================================
# Tab 4 : Top Movers (Gainers & Losers)
# ============================================================
with tab4:
    st.subheader("Top Movers du jour")

    movers_df = run_query("""
        SELECT coin_id, symbol, name, current_price,
               price_change_percentage_24h, market_cap, category, rank
        FROM analytics.top_movers
        WHERE DATE(calculated_at) = CURRENT_DATE
        ORDER BY category, rank
    """)

    if not movers_df.empty:
        col1, col2 = st.columns(2)

        with col1:
            st.markdown("### 🟢 Top Gainers")
            gainers = movers_df[movers_df["category"] == "TOP_GAINER"]
            if not gainers.empty:
                fig_g = px.bar(
                    gainers.sort_values("rank"),
                    x="symbol",
                    y="price_change_percentage_24h",
                    color="price_change_percentage_24h",
                    color_continuous_scale="Greens",
                    title="Top 5 Gainers",
                    labels={"price_change_percentage_24h": "Variation (%)"},
                )
                st.plotly_chart(fig_g, use_container_width=True)

        with col2:
            st.markdown("### 🔴 Top Losers")
            losers = movers_df[movers_df["category"] == "TOP_LOSER"]
            if not losers.empty:
                fig_l = px.bar(
                    losers.sort_values("rank"),
                    x="symbol",
                    y="price_change_percentage_24h",
                    color="price_change_percentage_24h",
                    color_continuous_scale="Reds_r",
                    title="Top 5 Losers",
                    labels={"price_change_percentage_24h": "Variation (%)"},
                )
                st.plotly_chart(fig_l, use_container_width=True)
    else:
        st.info("Les top movers seront disponibles après la première exécution du pipeline.")

# ============================================================
# Tab 5 : Prix temps réel (streaming via Kafka)
# ============================================================
with tab5:
    st.subheader("⚡ Prix temps réel (Streaming)")
    st.caption("Données issues du flux CoinCap via Kafka")

    realtime_df = run_query("""
        SELECT DISTINCT ON (coin_id)
            coin_id, price_usd, event_timestamp
        FROM raw.coincap_realtime_prices
        ORDER BY coin_id, event_timestamp DESC
    """)

    if not realtime_df.empty:
        st.dataframe(
            realtime_df.sort_values("coin_id").reset_index(drop=True),
            use_container_width=True,
            column_config={
                "coin_id": "Crypto",
                "price_usd": st.column_config.NumberColumn("Prix ($)", format="$%.4f"),
                "event_timestamp": st.column_config.DatetimeColumn("Dernière MAJ"),
            },
        )

        recent_df = run_query("""
            SELECT coin_id, price_usd, event_timestamp
            FROM raw.coincap_realtime_prices
            WHERE event_timestamp >= NOW() - INTERVAL '1 hour'
            ORDER BY event_timestamp
        """)

        if not recent_df.empty:
            fig_rt = px.line(
                recent_df,
                x="event_timestamp",
                y="price_usd",
                color="coin_id",
                title="Prix temps réel (dernière heure)",
                labels={"price_usd": "Prix ($)", "event_timestamp": "Heure"},
            )
            fig_rt.update_layout(hovermode="x unified")
            st.plotly_chart(fig_rt, use_container_width=True)
    else:
        st.info("En attente des données streaming... Le producteur Kafka doit être actif.")

# ============================================================
# Footer
# ============================================================
st.divider()
st.caption(f"Dernière actualisation : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
st.caption("Sources : CoinGecko API (batch) | CoinCap WebSocket (streaming)")
