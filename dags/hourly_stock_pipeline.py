"""
Hourly Stock Data Pipeline DAG
Fetches hourly (intraday) stock market data from Alpha Vantage API
Runs every hour during market hours (9:30 AM - 4:00 PM EST, Mon-Fri)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
import json
import os
import sys

# Add scripts directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

from fetch_stock_data import fetch_and_store_hourly

# Load stock configuration
config_path = '/opt/airflow/config/stocks.json'
try:
    with open(config_path, 'r') as f:
        config = json.load(f)
        HOURLY_STOCKS = config.get('hourly_stocks', ['AAPL', 'TSLA'])
except Exception as e:
    print(f"Error loading config: {e}. Using default stocks.")
    HOURLY_STOCKS = ['AAPL', 'TSLA']

# Default DAG arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
    'execution_timeout': timedelta(minutes=5)
}

# Create DAG
dag = DAG(
    'hourly_stock_pipeline',
    default_args=default_args,
    description='Fetch hourly stock market data from Alpha Vantage',
    schedule_interval='0 * * * *',  # Every hour
    catchup=False,
    tags=['stock', 'hourly', 'intraday', 'alpha-vantage']
)

# Start task
start = DummyOperator(
    task_id='start',
    dag=dag
)

# End task
end = DummyOperator(
    task_id='end',
    dag=dag
)

# Create a task for each stock symbol
fetch_tasks = []

for symbol in HOURLY_STOCKS:
    task = PythonOperator(
        task_id=f'fetch_hourly_{symbol}',
        python_callable=fetch_and_store_hourly,
        op_kwargs={'symbol': symbol},
        dag=dag
    )
    fetch_tasks.append(task)
    
    # Set task dependencies
    start >> task >> end
