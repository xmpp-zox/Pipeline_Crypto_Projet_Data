"""
DAG Airflow : Pipeline ETL crypto-monnaies.

Planification : toutes les heures (@hourly)
Dépendances :
  ingest_coingecko → clean_market_data → [aggregate_daily_prices, identify_top_movers]
                                          aggregate_daily_prices → calculate_moving_averages
"""

import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow")

default_args = {
    "owner": "data-engineer",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="crypto_pipeline",
    default_args=default_args,
    description="Pipeline ETL complet pour les données crypto-monnaies",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["crypto", "etl", "pipeline"],
) as dag:

    def task_ingest_coingecko():
        from src.ingestion.coingecko_batch import ingest
        ingest()

    def task_clean_data():
        from src.transformation.transformations import run_clean_market_data
        run_clean_market_data()

    def task_aggregate():
        from src.transformation.transformations import run_aggregate_daily_prices
        run_aggregate_daily_prices()

    def task_moving_averages():
        from src.transformation.transformations import run_calculate_moving_averages
        run_calculate_moving_averages()

    def task_top_movers():
        from src.transformation.transformations import run_identify_top_movers
        run_identify_top_movers()

    # Définition des tâches
    t_ingest = PythonOperator(
        task_id="ingest_coingecko",
        python_callable=task_ingest_coingecko,
    )

    t_clean = PythonOperator(
        task_id="clean_market_data",
        python_callable=task_clean_data,
    )

    t_aggregate = PythonOperator(
        task_id="aggregate_daily_prices",
        python_callable=task_aggregate,
    )

    t_moving_avg = PythonOperator(
        task_id="calculate_moving_averages",
        python_callable=task_moving_averages,
    )

    t_top_movers = PythonOperator(
        task_id="identify_top_movers",
        python_callable=task_top_movers,
    )

    # Dépendances entre tâches
    t_ingest >> t_clean >> [t_aggregate, t_top_movers]
    t_aggregate >> t_moving_avg
