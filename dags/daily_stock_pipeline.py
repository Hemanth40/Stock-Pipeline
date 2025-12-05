"""
Daily Stock Data Pipeline DAG
Fetches daily stock market data from Alpha Vantage API
Runs daily at 6:00 PM EST (after market close)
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

from fetch_stock_data import fetch_and_store_daily

# Load stock configuration
config_path = '/opt/airflow/config/stocks.json'
try:
    with open(config_path, 'r') as f:
        config = json.load(f)
        DAILY_STOCKS = config.get('daily_stocks', ['AAPL', 'GOOGL', 'MSFT'])
except Exception as e:
    print(f"Error loading config: {e}. Using default stocks.")
    DAILY_STOCKS = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']

# Default DAG arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=10)
}

# Create DAG
dag = DAG(
    'daily_stock_pipeline',
    default_args=default_args,
    description='Fetch daily stock market data from Alpha Vantage',
    schedule_interval='0 18 * * *',  # Daily at 6:00 PM EST
    catchup=False,
    tags=['stock', 'daily', 'alpha-vantage']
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

for symbol in DAILY_STOCKS:
    task = PythonOperator(
        task_id=f'fetch_daily_{symbol}',
        python_callable=fetch_and_store_daily,
        op_kwargs={'symbol': symbol},
        dag=dag
    )
    fetch_tasks.append(task)
    
    # Set task dependencies
    start >> task >> end
