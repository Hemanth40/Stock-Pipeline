"""
Stock Data Fetching Script
Fetches stock market data from Alpha Vantage API and stores in PostgreSQL
"""

import os
import sys
import requests
import psycopg2
import logging
from datetime import datetime
from time import sleep

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def get_db_connection():
    """
    Create and return a PostgreSQL database connection
    """
    try:
        conn = psycopg2.connect(
            host=os.getenv('POSTGRES_HOST', 'postgres'),
            port=os.getenv('POSTGRES_PORT', '5432'),
            database=os.getenv('POSTGRES_DB', 'airflow'),
            user=os.getenv('POSTGRES_USER', 'airflow'),
            password=os.getenv('POSTGRES_PASSWORD', 'airflow')
        )
        logger.info("Database connection established successfully")
        return conn
    except Exception as e:
        logger.error(f"Failed to connect to database: {e}")
        raise


def fetch_daily_data(symbol, api_key):
    """
    Fetch daily stock data from Alpha Vantage API
    
    Args:
        symbol (str): Stock symbol (e.g., 'AAPL')
        api_key (str): Alpha Vantage API key
        
    Returns:
        dict: Parsed JSON response from API
    """
    url = 'https://www.alphavantage.co/query'
    params = {
        'function': 'TIME_SERIES_DAILY',
        'symbol': symbol,
        'apikey': api_key,
        'outputsize': 'compact'  # Last 100 data points
    }
    
    try:
        logger.info(f"Fetching daily data for {symbol}")
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        # Check for API errors
        if 'Error Message' in data:
            logger.error(f"API Error for {symbol}: {data['Error Message']}")
            return None
            
        if 'Note' in data:
            logger.warning(f"API Rate Limit for {symbol}: {data['Note']}")
            return None
            
        if 'Time Series (Daily)' not in data:
            logger.error(f"Unexpected API response for {symbol}: {data}")
            return None
            
        logger.info(f"Successfully fetched daily data for {symbol}")
        return data
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Request failed for {symbol}: {e}")
        return None
    except Exception as e:
        logger.error(f"Unexpected error fetching data for {symbol}: {e}")
        return None


def fetch_hourly_data(symbol, api_key):
    """
    Fetch hourly (intraday) stock data from Alpha Vantage API
    
    Args:
        symbol (str): Stock symbol (e.g., 'AAPL')
        api_key (str): Alpha Vantage API key
        
    Returns:
        dict: Parsed JSON response from API
    """
    url = 'https://www.alphavantage.co/query'
    params = {
        'function': 'TIME_SERIES_INTRADAY',
        'symbol': symbol,
        'interval': '60min',  # 60-minute intervals
        'apikey': api_key,
        'outputsize': 'compact'  # Last 100 data points
    }
    
    try:
        logger.info(f"Fetching hourly data for {symbol}")
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        # Check for API errors
        if 'Error Message' in data:
            logger.error(f"API Error for {symbol}: {data['Error Message']}")
            return None
            
        if 'Note' in data:
            logger.warning(f"API Rate Limit for {symbol}: {data['Note']}")
            return None
            
        if 'Time Series (60min)' not in data:
            logger.error(f"Unexpected API response for {symbol}: {data}")
            return None
            
        logger.info(f"Successfully fetched hourly data for {symbol}")
        return data
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Request failed for {symbol}: {e}")
        return None
    except Exception as e:
        logger.error(f"Unexpected error fetching data for {symbol}: {e}")
        return None


def update_daily_database(data, symbol, db_conn):
    """
    Update PostgreSQL database with daily stock data
    
    Args:
        data (dict): API response data
        symbol (str): Stock symbol
        db_conn: Database connection object
    """
    if not data or 'Time Series (Daily)' not in data:
        logger.error(f"No valid data to update for {symbol}")
        return
    
    time_series = data['Time Series (Daily)']
    cursor = db_conn.cursor()
    
    inserted_count = 0
    updated_count = 0
    
    try:
        for date_str, values in time_series.items():
            try:
                # Parse values
                date = datetime.strptime(date_str, '%Y-%m-%d').date()
                open_price = float(values.get('1. open', 0))
                high_price = float(values.get('2. high', 0))
                low_price = float(values.get('3. low', 0))
                close_price = float(values.get('4. close', 0))
                volume = int(values.get('5. volume', 0))
                
                # Upsert query (insert or update if exists)
                query = """
                    INSERT INTO daily_stock_prices 
                    (symbol, date, open, high, low, close, volume)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, date) 
                    DO UPDATE SET
                        open = EXCLUDED.open,
                        high = EXCLUDED.high,
                        low = EXCLUDED.low,
                        close = EXCLUDED.close,
                        volume = EXCLUDED.volume,
                        created_at = CURRENT_TIMESTAMP
                    RETURNING (xmax = 0) AS inserted
                """
                
                cursor.execute(query, (
                    symbol, date, open_price, high_price, 
                    low_price, close_price, volume
                ))
                
                result = cursor.fetchone()
                if result and result[0]:
                    inserted_count += 1
                else:
                    updated_count += 1
                    
            except Exception as e:
                logger.error(f"Error processing record for {symbol} on {date_str}: {e}")
                continue
        
        db_conn.commit()
        logger.info(f"Daily data for {symbol}: {inserted_count} inserted, {updated_count} updated")
        
    except Exception as e:
        db_conn.rollback()
        logger.error(f"Database update failed for {symbol}: {e}")
        raise
    finally:
        cursor.close()


def update_hourly_database(data, symbol, db_conn):
    """
    Update PostgreSQL database with hourly stock data
    
    Args:
        data (dict): API response data
        symbol (str): Stock symbol
        db_conn: Database connection object
    """
    if not data or 'Time Series (60min)' not in data:
        logger.error(f"No valid data to update for {symbol}")
        return
    
    time_series = data['Time Series (60min)']
    cursor = db_conn.cursor()
    
    inserted_count = 0
    updated_count = 0
    
    try:
        for timestamp_str, values in time_series.items():
            try:
                # Parse values
                timestamp = datetime.strptime(timestamp_str, '%Y-%m-%d %H:%M:%S')
                open_price = float(values.get('1. open', 0))
                high_price = float(values.get('2. high', 0))
                low_price = float(values.get('3. low', 0))
                close_price = float(values.get('4. close', 0))
                volume = int(values.get('5. volume', 0))
                
                # Upsert query (insert or update if exists)
                query = """
                    INSERT INTO hourly_stock_prices 
                    (symbol, timestamp, open, high, low, close, volume)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, timestamp) 
                    DO UPDATE SET
                        open = EXCLUDED.open,
                        high = EXCLUDED.high,
                        low = EXCLUDED.low,
                        close = EXCLUDED.close,
                        volume = EXCLUDED.volume,
                        created_at = CURRENT_TIMESTAMP
                    RETURNING (xmax = 0) AS inserted
                """
                
                cursor.execute(query, (
                    symbol, timestamp, open_price, high_price, 
                    low_price, close_price, volume
                ))
                
                result = cursor.fetchone()
                if result and result[0]:
                    inserted_count += 1
                else:
                    updated_count += 1
                    
            except Exception as e:
                logger.error(f"Error processing record for {symbol} at {timestamp_str}: {e}")
                continue
        
        db_conn.commit()
        logger.info(f"Hourly data for {symbol}: {inserted_count} inserted, {updated_count} updated")
        
    except Exception as e:
        db_conn.rollback()
        logger.error(f"Database update failed for {symbol}: {e}")
        raise
    finally:
        cursor.close()


def fetch_and_store_daily(symbol):
    """
    Main function to fetch daily data and store in database
    
    Args:
        symbol (str): Stock symbol to fetch
    """
    api_key = os.getenv('ALPHA_VANTAGE_API_KEY')
    
    if not api_key:
        logger.error("ALPHA_VANTAGE_API_KEY environment variable not set")
        raise ValueError("API key not configured")
    
    # Fetch data from API
    data = fetch_daily_data(symbol, api_key)
    
    if not data:
        logger.error(f"Failed to fetch data for {symbol}")
        raise Exception(f"Data fetch failed for {symbol}")
    
    # Connect to database and update
    conn = get_db_connection()
    try:
        update_daily_database(data, symbol, conn)
        logger.info(f"Successfully processed daily data for {symbol}")
    finally:
        conn.close()
    
    # Rate limiting - wait between API calls
    sleep(12)  # 5 calls per minute = 12 seconds between calls


def fetch_and_store_hourly(symbol):
    """
    Main function to fetch hourly data and store in database
    
    Args:
        symbol (str): Stock symbol to fetch
    """
    api_key = os.getenv('ALPHA_VANTAGE_API_KEY')
    
    if not api_key:
        logger.error("ALPHA_VANTAGE_API_KEY environment variable not set")
        raise ValueError("API key not configured")
    
    # Fetch data from API
    data = fetch_hourly_data(symbol, api_key)
    
    if not data:
        logger.error(f"Failed to fetch data for {symbol}")
        raise Exception(f"Data fetch failed for {symbol}")
    
    # Connect to database and update
    conn = get_db_connection()
    try:
        update_hourly_database(data, symbol, conn)
        logger.info(f"Successfully processed hourly data for {symbol}")
    finally:
        conn.close()
    
    # Rate limiting - wait between API calls
    sleep(12)  # 5 calls per minute = 12 seconds between calls


if __name__ == "__main__":
    """
    Command-line interface for testing
    Usage: python fetch_stock_data.py <daily|hourly> <SYMBOL>
    """
    if len(sys.argv) != 3:
        print("Usage: python fetch_stock_data.py <daily|hourly> <SYMBOL>")
        sys.exit(1)
    
    mode = sys.argv[1].lower()
    symbol = sys.argv[2].upper()
    
    if mode == 'daily':
        fetch_and_store_daily(symbol)
    elif mode == 'hourly':
        fetch_and_store_hourly(symbol)
    else:
        print("Mode must be 'daily' or 'hourly'")
        sys.exit(1)
