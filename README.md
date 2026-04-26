# 📊 Pipeline Data Engineering Crypto-Monnaies (End-to-End)

Pipeline de données complet pour la collecte, le traitement et la visualisation de données de crypto-monnaies en temps réel et en batch.

---

## 📋 Description du projet et cas d'usage

Ce projet met en place un **pipeline data engineering end-to-end** pour suivre le marché des crypto-monnaies. Il combine :

- **Ingestion batch** : récupération horaire des données de marché (prix, volume, market cap) depuis l'API CoinGecko
- **Ingestion streaming** : flux temps réel des prix via le WebSocket CoinCap, transmis par Apache Kafka
- **Transformation** : nettoyage, agrégation journalière, calcul de moyennes mobiles et identification des top movers
- **Visualisation** : dashboard interactif Streamlit avec graphiques Plotly

**Cas d'usage** : Permettre à un analyste/investisseur de suivre l'évolution du marché crypto avec des indicateurs clés (prix moyens, volatilité, signaux d'achat/vente, top gainers/losers).

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         PIPELINE CRYPTO E2E                            │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  ┌──────────────┐     ┌──────────────┐     ┌──────────────────────┐    │
│  │  CoinGecko   │────▶│   Airflow    │────▶│   PostgreSQL         │    │
│  │  REST API    │     │  (Batch ETL) │     │                      │    │
│  │  (Source 1)  │     │  @hourly     │     │  ┌──────────────┐   │    │
│  └──────────────┘     └──────────────┘     │  │  raw.*       │   │    │
│                                             │  │  (Bronze)    │   │    │
│  ┌──────────────┐     ┌──────────────┐     │  ├──────────────┤   │    │
│  │  CoinCap     │────▶│   Apache     │────▶│  │  staging.*   │   │    │
│  │  WebSocket   │     │   Kafka      │     │  │  (Silver)    │   │    │
│  │  (Source 2)  │     │  (Streaming) │     │  ├──────────────┤   │    │
│  └──────────────┘     └──────────────┘     │  │  analytics.* │   │    │
│                                             │  │  (Gold)      │   │    │
│                                             │  └──────────────┘   │    │
│                                             └─────────┬────────────┘    │
│                                                       │                 │
│                                             ┌─────────▼────────────┐    │
│                                             │   Streamlit          │    │
│                                             │   Dashboard          │    │
│                                             │   (port 8501)        │    │
│                                             └──────────────────────┘    │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  Orchestration Airflow (port 8080)                              │    │
│  │  DAG : ingest → clean → [aggregate, top_movers] → moving_avg   │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────┘
```

### Flux de données (DAG Airflow)

```
ingest_coingecko → clean_market_data → ┬─ aggregate_daily_prices → calculate_moving_averages
                                        └─ identify_top_movers
```

---

## 📡 Sources de données

| Source | Type | Fréquence | Description |
|--------|------|-----------|-------------|
| **CoinGecko API** | REST (Batch) | Toutes les heures | Top 50 cryptos : prix, market cap, volume, variation 24h |
| **CoinCap WebSocket** | WebSocket (Streaming) | Temps réel | Prix en direct pour 10 cryptos principales |

---

## 🛠️ Stack technologique

| Composant | Technologie | Justification |
|-----------|-------------|---------------|
| **Ingestion batch** | Python + Requests | Simple, léger, adapté aux API REST |
| **Ingestion streaming** | CoinCap WebSocket + Kafka | Standard pour le streaming, découplage producteur/consommateur |
| **Message broker** | Apache Kafka | Haute disponibilité, tolérance aux pannes, standard industrie |
| **Stockage** | PostgreSQL | Data warehouse robuste, supporte les schémas pour l'architecture medallion |
| **Architecture data** | Medallion (Bronze/Silver/Gold) | Séparation claire des couches : raw → staging → analytics |
| **Transformation** | SQL + Pandas | SQL pour les opérations DB, Pandas pour les fonctions pures testables |
| **Orchestration** | Apache Airflow | Référence pour l'orchestration, DAG visuel, gestion des dépendances |
| **Visualisation** | Streamlit + Plotly | Rapide à développer, interactif, déployable facilement |
| **Conteneurisation** | Docker + Docker Compose | Reproductibilité, déploiement local simplifié |

---

## 🔄 Transformations métier

### 1. Nettoyage (Bronze → Silver)
- Suppression des lignes avec prix null ou négatif
- Suppression des doublons (coin_id + timestamp)
- Normalisation des symboles en minuscule
- Remplissage des valeurs manquantes par 0

### 2. Agrégation journalière (Silver → Gold)
- Prix moyen, minimum, maximum par jour et par crypto
- Volume moyen journalier
- Calcul de la volatilité intra-journalière (%)
- Comptage du nombre d'enregistrements

### 3. Enrichissement — Moyennes mobiles (Gold → Gold)
- Moyenne mobile 7 jours (MA7) et 30 jours (MA30)
- Génération de signaux de trading : BUY (MA7 > MA30), SELL (MA7 < MA30), HOLD

### 4. Top Movers (Silver → Gold)
- Identification des 5 plus gros gainers et 5 plus gros losers (variation 24h)

---

## 🚀 Installation et déploiement

### Prérequis

- Docker et Docker Compose installés
- 4 Go de RAM minimum recommandés
- Ports disponibles : 5432, 8080, 8501, 9092

### Déploiement local

1. **Cloner le dépôt :**

```bash
git clone <URL_DU_REPO>
cd ProjetDATA
```

2. **Lancer tous les services :**

```bash
docker-compose up --build -d
```

3. **Vérifier que tout est lancé :**

```bash
docker-compose ps
```

4. **Accéder aux interfaces :**

| Service | URL | Identifiants |
|---------|-----|-------------|
| Dashboard Streamlit | http://localhost:8501 | — |
| Airflow Webserver | http://localhost:8080 | admin / admin |
| PostgreSQL | localhost:5432 | crypto_user / crypto_pass |

5. **Activer le DAG Airflow :**
   - Aller sur http://localhost:8080
   - Activer le DAG `crypto_pipeline`
   - Le pipeline s'exécutera automatiquement toutes les heures

### Arrêter les services

```bash
docker-compose down
```

### Supprimer toutes les données

```bash
docker-compose down -v
```

---

## 🧪 Tests

Exécuter les tests (17 tests au total) :

```bash
# Depuis le conteneur ou en local avec les dépendances installées
pip install -r requirements.txt
pytest tests/ -v
```

### Tests inclus

- **test_transformations.py** (10 tests) : tests unitaires sur les fonctions de nettoyage, agrégation, moyennes mobiles et top movers
- **test_data_quality.py** (7 tests) : tests de qualité des données (nullité, doublons, bornes, schéma)

---

## 📊 Qualité et robustesse

- **Logs structurés** : format JSON avec timestamp, niveau, message et champs personnalisés
- **Retry** : mécanisme de retry exponentiel sur l'ingestion CoinGecko (3 tentatives) et la connexion Kafka (5 tentatives)
- **Gestion des erreurs** : reconnexion automatique du WebSocket, try/catch sur les insertions batch

---

## 📁 Structure du projet

```
ProjetDATA/
├── docker-compose.yml          # Orchestration des conteneurs
├── Dockerfile                  # Image Python principale
├── Dockerfile.airflow          # Image Airflow personnalisée
├── .env                        # Variables d'environnement
├── .gitignore
├── requirements.txt            # Dépendances Python
├── dags/
│   └── crypto_pipeline_dag.py  # DAG Airflow (orchestration)
├── src/
│   ├── ingestion/
│   │   ├── coingecko_batch.py      # Source 1 : ingestion batch
│   │   ├── coincap_streaming.py    # Source 2 : producteur Kafka
│   │   └── kafka_consumer.py       # Consommateur Kafka → PostgreSQL
│   ├── transformation/
│   │   └── transformations.py      # 4 transformations métier
│   ├── storage/
│   │   └── database.py             # Connexion et opérations PostgreSQL
│   └── utils/
│       └── logger.py               # Logs structurés JSON
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py                      # Dashboard Streamlit
├── tests/
│   ├── test_transformations.py     # Tests unitaires (10 tests)
│   └── test_data_quality.py        # Tests qualité données (7 tests)
└── scripts/
    └── init_db.sh                  # Initialisation PostgreSQL
```

---

## 🔗 Accès au déploiement

| Ressource | URL |
|-----------|-----|
| Dashboard | http://localhost:8501 |
| Airflow | http://localhost:8080 |
| PostgreSQL | localhost:5432 (DB: crypto_dw) |
