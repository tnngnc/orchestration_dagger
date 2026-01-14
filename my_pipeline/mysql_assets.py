"""
Dagster assets for loading AAPL historical data into MySQL
"""
import pandas as pd
from sqlalchemy import text
from dagster import asset, AssetExecutionContext, Output, MetadataValue
from .resources import MySQLResource


@asset(
    description="Create the stock_prices table in MySQL if it doesn't exist",
    group_name="mysql"
)
def create_stock_prices_table(
    context: AssetExecutionContext,
    mysql: MySQLResource
) -> Output[str]:
    """Create the stock_prices table in MySQL"""
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS stock_prices (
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
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """
    
    try:
        engine = mysql.get_engine()
        with engine.connect() as conn:
            conn.execute(text(create_table_sql))
            conn.commit()
            context.log.info("Successfully created stock_prices table")
        
        return Output(
            value="stock_prices",
            metadata={
                "table_name": "stock_prices",
                "status": "created"
            }
        )
    except Exception as e:
        context.log.error(f"Error creating table: {str(e)}")
        raise



# =============================================================================
# Assets that depend on Tastytrade assets
# =============================================================================

@asset(
    description="Load multi-stock data from Tastytrade into MySQL",
    group_name="mysql",
    deps=[create_stock_prices_table]  # ← Non-data dependency: need table to exist
)
def load_tastytrade_to_mysql(
    context: AssetExecutionContext,
    mysql: MySQLResource,
    multi_stock_historical_candles: list  # ← Data dependency: from tasty_assets
) -> Output[pd.DataFrame]:
    """
    Load multi-stock historical data from Tastytrade into MySQL.
    
    Dependencies:
    - deps=[create_stock_prices_table]: Table must exist (non-data dependency)
    - multi_stock_historical_candles: Data from Tastytrade (data dependency)
    """
    context.log.info("Loading Tastytrade data into MySQL...")
    
    if not multi_stock_historical_candles:
        context.log.warning("No candle data received from Tastytrade")
        return Output(
            value=pd.DataFrame(),
            metadata={"num_rows_loaded": 0, "status": "no_data"}
        )
    
    # Convert list of dicts to DataFrame
    df = pd.DataFrame(multi_stock_historical_candles)
    
    # Rename columns to match database schema
    df = df.rename(columns={
        'time': 'date'
    })
    
    # Ensure proper data types
    df['date'] = pd.to_datetime(df['date'])
    df['open'] = df['open'].astype(float)
    df['high'] = df['high'].astype(float)
    df['low'] = df['low'].astype(float)
    df['close'] = df['close'].astype(float)
    df['volume'] = df['volume'].astype(int)
    
    # Select only the columns we need
    df_to_load = df[['symbol', 'date', 'open', 'high', 'low', 'close', 'volume']]
    
    context.log.info(f"Prepared {len(df_to_load)} rows for loading")
    context.log.info(f"Symbols: {df_to_load['symbol'].unique().tolist()}")
    
    # Load into MySQL with duplicate handling
    try:
        engine = mysql.get_engine()
        
        # Custom method to handle duplicates using INSERT IGNORE
        def insert_ignore(pd_table, conn, keys, data_iter):
            """Custom insert method that ignores duplicates"""
            from sqlalchemy import insert
            from sqlalchemy.dialects.mysql import insert as mysql_insert
            
            data = [dict(zip(keys, row)) for row in data_iter]
            if data:
                # Use INSERT IGNORE to skip duplicates
                stmt = mysql_insert(pd_table.table).values(data)
                stmt = stmt.prefix_with('IGNORE')
                conn.execute(stmt)
        
        # Load data using INSERT IGNORE to handle duplicates gracefully
        rows_loaded = df_to_load.to_sql(
            name='stock_prices',
            con=engine,
            if_exists='append',
            index=False,
            method=insert_ignore,
            chunksize=1000
        )
        
        context.log.info(f"Attempted to load {len(df_to_load)} rows into MySQL (duplicates ignored)")
        
        # Get statistics for each symbol
        stats_list = []
        with engine.connect() as conn:
            for symbol in df_to_load['symbol'].unique():
                result = conn.execute(text(
                    f"SELECT COUNT(*) as total, MIN(date) as min_date, MAX(date) as max_date "
                    f"FROM stock_prices WHERE symbol = '{symbol}'"
                ))
                stats = result.fetchone()
                stats_list.append({
                    'symbol': symbol,
                    'total_rows': int(stats[0]),
                    'date_range': f"{stats[1]} to {stats[2]}"
                })
        
        return Output(
            value=df_to_load,
            metadata={
                "num_rows_attempted": len(df_to_load),
                "symbols": df_to_load['symbol'].unique().tolist(),
                "stats": str(stats_list),
                "duplicate_handling": "INSERT IGNORE (duplicates skipped)",
                "preview": MetadataValue.md(df_to_load.head(10).to_markdown())
            }
        )
    except Exception as e:
        context.log.error(f"Error loading Tastytrade data to MySQL: {str(e)}")
        raise


@asset(
    description="Verify multi-stock data from Tastytrade in MySQL",
    group_name="mysql",
    deps=[load_tastytrade_to_mysql]  # ← Non-data dependency
)
def verify_tastytrade_data(
    context: AssetExecutionContext,
    mysql: MySQLResource
) -> Output[pd.DataFrame]:
    """
    Query and verify the loaded Tastytrade data.
    
    Dependencies:
    - deps=[load_tastytrade_to_mysql]: Data must be loaded first
    """
    query = """
    SELECT 
        symbol,
        date,
        open,
        high,
        low,
        close,
        volume,
        COUNT(*) OVER (PARTITION BY symbol) as symbol_count
    FROM stock_prices
    WHERE symbol IN ('AAPL', 'TSLA', 'MSFT', 'NVDA')
    ORDER BY symbol, date DESC
    """
    
    try:
        engine = mysql.get_engine()
        df = pd.read_sql(query, engine)
        
        context.log.info(f"Retrieved {len(df)} rows from MySQL")
        
        # Get summary by symbol
        summary = df.groupby('symbol').agg({
            'date': ['min', 'max', 'count']
        }).reset_index()
        
        return Output(
            value=df,
            metadata={
                "num_rows": len(df),
                "symbols": df['symbol'].unique().tolist(),
                "summary": MetadataValue.md(summary.to_markdown()),
                "preview": MetadataValue.md(df.head(20).to_markdown())
            }
        )
    except Exception as e:
        context.log.error(f"Error querying Tastytrade data: {str(e)}")
        raise


@asset(
    description="Summary report of all stock data in MySQL",
    group_name="mysql"
)
def stock_data_summary(
    context: AssetExecutionContext,
    verify_tastytrade_data: pd.DataFrame  # ← Data dependency from Tastytrade load
) -> Output[dict]:
    """
    Create a summary report from Tastytrade data.
    
    Dependencies:
    - verify_tastytrade_data: Data from Tastytrade (data dependency)
    """
    context.log.info("Creating stock data summary...")
    
    # Use Tastytrade data
    all_data = verify_tastytrade_data
    
    # Create summary statistics
    summary = {
        "total_rows": len(all_data),
        "unique_symbols": all_data['symbol'].nunique(),
        "symbols_list": all_data['symbol'].unique().tolist(),
        "date_range": {
            "earliest": str(all_data['date'].min()),
            "latest": str(all_data['date'].max())
        },
        "by_symbol": {}
    }
    
    # Add per-symbol statistics
    for symbol in all_data['symbol'].unique():
        symbol_data = all_data[all_data['symbol'] == symbol]
        summary["by_symbol"][symbol] = {
            "count": len(symbol_data),
            "avg_close": float(symbol_data['close'].mean()),
            "max_close": float(symbol_data['close'].max()),
            "min_close": float(symbol_data['close'].min())
        }
    
    context.log.info(f"Summary created for {summary['unique_symbols']} symbols")
    
    return Output(
        value=summary,
        metadata={
            "total_rows": summary["total_rows"],
            "unique_symbols": summary["unique_symbols"],
            "symbols": summary["symbols_list"],
            "summary_json": MetadataValue.json(summary)
        }
    )
