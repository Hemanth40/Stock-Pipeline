# Stock Market Data Pipeline with Airflow

A production-ready Dockerized data pipeline that automatically fetches stock market data from Alpha Vantage API and stores it in PostgreSQL using Apache Airflow for orchestration.

## 🚀 Features

- **Automated Data Collection**: Fetches stock data on configurable schedules
- **Dual Pipeline Support**: 
  - Daily pipeline for end-of-day stock prices
  - Hourly pipeline for intraday price movements
- **Configurable Stock Selection**: Easy JSON-based configuration for stock symbols
- **Robust Error Handling**: Comprehensive retry logic and error management
- **Dockerized Deployment**: One-command setup with Docker Compose
- **PostgreSQL Storage**: Efficient data storage with proper indexing
- **Airflow Orchestration**: Web UI for monitoring and managing pipelines

## 📋 Prerequisites

- Docker Desktop (Windows/Mac) or Docker Engine (Linux)
- Docker Compose
- Alpha Vantage API Key (free tier available)

## 🔑 Getting Your API Key

1. Visit [Alpha Vantage](https://www.alphavantage.co/support/#api-key)
2. Sign up for a free API key
3. Note: Free tier allows 25 API calls per day with 5 calls per minute rate limit

## 📁 Project Structure

```
Stock-Pipeline/
├── dags/                          # Airflow DAG definitions
│   ├── daily_stock_pipeline.py    # Daily data pipeline
│   └── hourly_stock_pipeline.py   # Hourly data pipeline
├── scripts/                       # Data fetching scripts
│   └── fetch_stock_data.py        # Core API and DB logic
├── sql/                           # Database initialization
│   └── init.sql                   # Table creation scripts
├── config/                        # Configuration files
│   └── stocks.json                # Stock symbols configuration
├── logs/                          # Airflow logs (auto-generated)
├── plugins/                       # Airflow plugins (optional)
├── docker-compose.yml             # Docker services definition
├── Dockerfile                     # Custom Airflow image
├── requirements.txt               # Python dependencies
├── .env                           # Environment variables (create this)
├── .env.example                   # Environment template
└── README.md                      # This file
```

## ⚙️ Setup Instructions

### Step 1: Clone or Navigate to Project

```bash
cd C:\Users\Hemanth\Desktop\Stock-Pipeline
```

### Step 2: Configure Environment Variables

The `.env` file has already been created with your API key. If you need to modify it:

```bash
# Edit .env file
ALPHA_VANTAGE_API_KEY=ZVCQBQ6WKV91X5K8
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin
AIRFLOW_UID=50000
```

### Step 3: Configure Stock Symbols

Edit `config/stocks.json` to select which stocks to track:

```json
{
  "daily_stocks": [
    "AAPL",
    "GOOGL",
    "MSFT",
    "AMZN",
    "TSLA",
    "META",
    "NVDA"
  ],
  "hourly_stocks": [
    "AAPL",
    "TSLA"
  ]
}
```

**Important**: Due to API rate limits (25 calls/day), be selective with hourly stocks.

### Step 4: Build and Start the Pipeline

```bash
# Build Docker images
docker-compose build

# Start all services
docker-compose up -d
```

This will start:
- PostgreSQL database (port 5432)
- Airflow webserver (port 8080)
- Airflow scheduler

### Step 5: Access Airflow UI

1. Open browser: http://localhost:8080
2. Login credentials:
   - Username: `admin`
   - Password: `admin`

### Step 6: Enable DAGs

In the Airflow UI:
1. Find `daily_stock_pipeline` and `hourly_stock_pipeline`
2. Toggle the switch to enable each DAG
3. Click on a DAG to view details and trigger manually

## 📊 Database Schema

### Daily Stock Prices Table

```sql
daily_stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10),
    date DATE,
    open DECIMAL(10, 2),
    high DECIMAL(10, 2),
    low DECIMAL(10, 2),
    close DECIMAL(10, 2),
    volume BIGINT,
    created_at TIMESTAMP
)
```

### Hourly Stock Prices Table

```sql
hourly_stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10),
    timestamp TIMESTAMP,
    open DECIMAL(10, 2),
    high DECIMAL(10, 2),
    low DECIMAL(10, 2),
    close DECIMAL(10, 2),
    volume BIGINT,
    created_at TIMESTAMP
)
```

## 🔄 Pipeline Schedules

- **Daily Pipeline**: Runs every day at 6:00 PM EST (after market close)
- **Hourly Pipeline**: Runs every hour (configurable for market hours)

## 🛠️ Usage

### Viewing Data in PostgreSQL

```bash
# Connect to PostgreSQL container
docker-compose exec postgres psql -U airflow -d airflow

# Query daily data
SELECT * FROM daily_stock_prices ORDER BY date DESC LIMIT 10;

# Query hourly data
SELECT * FROM hourly_stock_prices ORDER BY timestamp DESC LIMIT 10;

# Get latest price for a specific stock
SELECT * FROM daily_stock_prices 
WHERE symbol = 'AAPL' 
ORDER BY date DESC 
LIMIT 1;
```

### Manually Triggering a DAG

1. Go to Airflow UI (http://localhost:8080)
2. Click on the DAG name
3. Click the "Play" button (▶️) on the top right
4. Select "Trigger DAG"

### Viewing Logs

```bash
# View Airflow scheduler logs
docker-compose logs -f airflow-scheduler

# View Airflow webserver logs
docker-compose logs -f airflow-webserver

# View PostgreSQL logs
docker-compose logs -f postgres
```

### Adding New Stocks

1. Edit `config/stocks.json`
2. Add stock symbols to `daily_stocks` or `hourly_stocks` array
3. Restart Airflow scheduler:
   ```bash
   docker-compose restart airflow-scheduler
   ```

## 🔧 Troubleshooting

### DAGs Not Showing Up

```bash
# Check DAG parsing errors
docker-compose exec airflow-webserver airflow dags list

# View scheduler logs
docker-compose logs airflow-scheduler
```

### API Rate Limit Errors

- Check logs for "Note" messages from Alpha Vantage
- Reduce number of stocks in `config/stocks.json`
- Consider upgrading to paid API tier

### Database Connection Issues

```bash
# Check if PostgreSQL is running
docker-compose ps

# Test database connection
docker-compose exec postgres pg_isready -U airflow
```

### Reset Everything

```bash
# Stop and remove all containers and volumes
docker-compose down -v

# Rebuild and restart
docker-compose build
docker-compose up -d
```

## 📈 Monitoring and Maintenance

### Check Pipeline Health

1. Airflow UI Dashboard shows DAG run history
2. Green = Success, Red = Failed, Yellow = Running
3. Click on task boxes to view logs

### Database Maintenance

```sql
-- Check table sizes
SELECT 
    schemaname,
    tablename,
    pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS size
FROM pg_tables
WHERE schemaname = 'public';

-- Count records per stock
SELECT symbol, COUNT(*) as record_count 
FROM daily_stock_prices 
GROUP BY symbol;
```

## 🔒 Security Best Practices

- ✅ API keys stored in `.env` file (not committed to git)
- ✅ `.gitignore` excludes sensitive files
- ✅ Database credentials managed via environment variables
- ✅ PostgreSQL not exposed to external network

## 📝 API Rate Limit Management

**Free Tier Limits**:
- 25 API calls per day
- 5 calls per minute

**Recommendations**:
- Track 5-7 stocks daily (uses ~7 calls/day)
- Track 2-3 stocks hourly during market hours (uses ~18 calls/day)
- Scripts include 12-second delays between calls to respect rate limits

## 🚀 Scaling Options

### Horizontal Scaling
- Add more Airflow workers in `docker-compose.yml`
- Use CeleryExecutor instead of LocalExecutor

### Vertical Scaling
- Increase Docker container resources
- Optimize PostgreSQL configuration

### API Scaling
- Upgrade to Alpha Vantage paid tier for more calls
- Use multiple API keys with round-robin logic

## 🛑 Stopping the Pipeline

```bash
# Stop all services
docker-compose down

# Stop and remove volumes (deletes all data)
docker-compose down -v
```

## 📚 Additional Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Alpha Vantage API Documentation](https://www.alphavantage.co/documentation/)
- [Docker Compose Documentation](https://docs.docker.com/compose/)

## 🤝 Support

For issues or questions:
1. Check Airflow logs: `docker-compose logs -f airflow-scheduler`
2. Verify API key is valid
3. Ensure Docker services are running: `docker-compose ps`

## 📄 License

This project is for educational and demonstration purposes.

---

**Built with ❤️ using Apache Airflow, PostgreSQL, and Docker**
