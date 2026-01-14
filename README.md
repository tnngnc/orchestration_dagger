# Dagster Stock Data Pipeline

A production-ready data orchestration pipeline built with **Dagster** that fetches real-time stock market data from the **Tastytrade API** and persists it to **MySQL** for analysis. This project demonstrates modern data engineering best practices including asset-based orchestration, dependency management, and data quality monitoring.

![Architecture](file:///home/trung-nguyen/.gemini/antigravity/brain/429d93ea-6e21-44b2-803c-1ab9313dbd22/architecture_diagram_1767650288920.png)

## 🎯 Key Features

- **Real-Time Market Data**: Integrates with Tastytrade API to fetch historical stock prices for AAPL, TSLA, MSFT, and NVDA
- **Asset-Based Orchestration**: Leverages Dagster's asset paradigm for clear data lineage and dependencies
- **Data Persistence**: Stores processed data in MySQL with proper schema design and duplicate handling
- **Data Quality**: Built-in validation and verification steps to ensure data integrity
- **Production-Ready**: Includes error handling, logging, and metadata tracking

## 🏗️ Architecture

```mermaid
graph LR
    A[Tastytrade API] --> B[tastytrade_session_creds]
    B --> C[tastytrade_accounts]
    B --> D[multi_stock_historical_candles]
    D --> E[multi_stock_prices_csv]
    D --> F[load_tastytrade_to_mysql]
    G[create_stock_prices_table] -.-> F
    F --> H[verify_tastytrade_data]
    H --> I[stock_data_summary]
    I --> J[(MySQL Database)]
    
    style A fill:#e1f5ff
    style J fill:#ffe1e1
    style B fill:#fff4e1
    style D fill:#fff4e1
    style F fill:#e1ffe1
    style I fill:#e1ffe1
```

## 🛠️ Technology Stack

- **Orchestration**: Dagster 1.x
- **Data Processing**: Pandas
- **API Integration**: tastytrade-python SDK
- **Database**: MySQL 8.0
- **Infrastructure**: Docker
- **Language**: Python 3.x

## 📦 Project Structure

```
Orchestration_Dagger/
├── my_pipeline/
│   ├── definitions.py          # Main entry point: aggregates assets, jobs, resources
│   ├── tasty_assets.py         # Assets for Tastytrade API integration
│   ├── mysql_assets.py         # Assets for MySQL database operations
│   ├── resources.py            # Custom resources (MySQL, Tastytrade API)
│   ├── schedules.py            # Job schedules (daily market data, weekly checks)
│   └── sensors.py              # Sensors for data freshness and quality alerts
├── requirements.txt            # Python dependencies
├── pyproject.toml             # Dagster module configuration
├── .env                       # Environment variables (not in repo)
└── README.md                 # This file
```

## 🚀 Quick Start

### Prerequisites

- Python 3.8+
- Docker
- Tastytrade API credentials (client secret & refresh token)

### 1. Install Dependencies

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install packages
pip install -r requirements.txt
```

### 2. Configure Environment

Create a `.env` file in the project root:

```bash
# Tastytrade API
TASTYTRADE_CLIENT_SECRET=your_client_secret_here
TASTYTRADE_REFRESH_TOKEN=your_refresh_token_here

# MySQL Configuration
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_DATABASE=stock_data
MYSQL_USER=dagster_user
MYSQL_PASSWORD=dagster_password
```

### 3. Start MySQL Database

```bash
sudo docker run --name mysql-stock-data \
  -e MYSQL_ROOT_PASSWORD=rootpassword \
  -e MYSQL_DATABASE=stock_data \
  -e MYSQL_USER=dagster_user \
  -e MYSQL_PASSWORD=dagster_password \
  -p 3306:3306 \
  -d mysql:8.0
```

Wait 10-15 seconds for MySQL to initialize.

### 4. Launch Dagster

```bash
dagster dev
```

Open your browser to `http://localhost:3000`

### 5. Materialize Assets

In the Dagster UI:
1. Navigate to **Assets** in the left sidebar
2. Click **Materialize all** or materialize assets individually:
   - `create_stock_prices_table` → Creates MySQL table
   - `multi_stock_historical_candles` → Fetches data from Tastytrade
   - `load_tastytrade_to_mysql` → Loads data to database
   - `verify_tastytrade_data` → Validates loaded data
   - `stock_data_summary` → Generates summary statistics

## 📊 Asset Lineage

The pipeline consists of the following assets with clear dependencies:

1. **tastytrade_session_creds**: Manages API authentication credentials
2. **tastytrade_accounts**: Fetches account information from Tastytrade
3. **multi_stock_historical_candles**: Retrieves 30 days of historical price data for multiple stocks
4. **multi_stock_prices_csv**: Exports data to CSV format
5. **create_stock_prices_table**: Creates MySQL table schema
6. **load_tastytrade_to_mysql**: Loads stock data into MySQL with duplicate handling
7. **verify_tastytrade_data**: Queries and validates data in MySQL
8. **stock_data_summary**: Generates comprehensive summary statistics

## 📅 Schedules & Sensors

The pipeline includes automated scheduling and monitoring capabilities:

### Schedules
- **daily_market_data_schedule**: Runs automatically every weekday at 4:30 PM ET (after market close) to fetch the latest data.
- **weekly_data_quality_schedule**: Runs every Sunday at 2 AM to perform comprehensive data quality checks.

### Sensors
- **data_freshness_sensor**: Monitors data timestamps to ensure market data is up-to-date (currently in demo mode).
- **data_quality_alert_sensor**: Periodically checks for data anomalies and quality metrics (currently in demo mode).

## 🔍 Data Quality & Monitoring

- **Duplicate Handling**: Uses `INSERT IGNORE` to gracefully handle duplicate records
- **Data Validation**: Verifies data completeness and correctness after loading
- **Metadata Tracking**: Each asset produces rich metadata including row counts, date ranges, and data previews
- **Logging**: Comprehensive logging at each pipeline stage

## 💾 Database Schema

```sql
CREATE TABLE stock_prices (
    id INT AUTO_INCREMENT PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    date DATE NOT NULL,
    open DECIMAL(10, 4),
    high DECIMAL(10, 4),
    low DECIMAL(10, 4),
    close DECIMAL(10, 4),
    volume BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY unique_symbol_date (symbol, date)
);
```

## 🧪 Querying the Data

Connect to MySQL:

```bash
sudo docker exec -it mysql-stock-data mysql -u dagster_user -pdagster_password stock_data
```

Example queries:

```sql
-- View recent stock prices
SELECT * FROM stock_prices ORDER BY date DESC LIMIT 20;

-- Get summary by symbol
SELECT 
    symbol,
    COUNT(*) as num_records,
    MIN(date) as earliest_date,
    MAX(date) as latest_date,
    AVG(close) as avg_close_price
FROM stock_prices
GROUP BY symbol;

-- Find top performing stocks
SELECT 
    symbol,
    MAX(close) as max_price,
    MIN(close) as min_price,
    (MAX(close) - MIN(close)) / MIN(close) * 100 as price_change_pct
FROM stock_prices
GROUP BY symbol
ORDER BY price_change_pct DESC;
```

## 🛠️ Useful Commands

```bash
# Start Dagster development server
dagster dev

# Check MySQL container status
sudo docker ps | grep mysql-stock-data

# View MySQL logs
sudo docker logs mysql-stock-data

# Stop MySQL
sudo docker stop mysql-stock-data

# Start MySQL (if stopped)
sudo docker start mysql-stock-data

# Remove MySQL container
sudo docker rm -f mysql-stock-data
```

