-- Create tables for stock market data

-- Daily stock prices table
CREATE TABLE IF NOT EXISTS daily_stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    date DATE NOT NULL,
    open DECIMAL(10, 2),
    high DECIMAL(10, 2),
    low DECIMAL(10, 2),
    close DECIMAL(10, 2),
    volume BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(symbol, date)
);

-- Hourly stock prices table
CREATE TABLE IF NOT EXISTS hourly_stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    open DECIMAL(10, 2),
    high DECIMAL(10, 2),
    low DECIMAL(10, 2),
    close DECIMAL(10, 2),
    volume BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(symbol, timestamp)
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_daily_symbol_date ON daily_stock_prices(symbol, date DESC);
CREATE INDEX IF NOT EXISTS idx_hourly_symbol_timestamp ON hourly_stock_prices(symbol, timestamp DESC);

-- Grant permissions
GRANT ALL PRIVILEGES ON TABLE daily_stock_prices TO airflow;
GRANT ALL PRIVILEGES ON TABLE hourly_stock_prices TO airflow;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO airflow;
