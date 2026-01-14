from typing import Dict, List, Any
import os
import pandas as pd
from dagster import asset, AssetExecutionContext, Output, MetadataValue
from tastytrade import Session, Account, DXLinkStreamer
from tastytrade.dxfeed import Candle
from datetime import datetime, timedelta
import asyncio
from .resources import TastytradeResource


@asset(
    description="Tastytrade API credentials for session authentication",
    group_name="tastytrade",
)
def tastytrade_session_creds(
    context: AssetExecutionContext,
    tastytrade: TastytradeResource
) -> Dict[str, Any]:
    """
    Returns the credentials needed to create a Tastytrade session.
    
    Using a dictionary instead of the Session object directly to avoid
    serialization errors (cannot pickle '_thread.RLock' object).
    
    Returns:
        Dict containing provider_secret, refresh_token, and is_test flag
    """
    context.log.info("Successfully loaded Tastytrade credentials from resource")
    return tastytrade.get_session_config()

@asset(
    description="Fetch account information from Tastytrade API",
    group_name="tastytrade",
)
def tastytrade_accounts(
    context: AssetExecutionContext,
    tastytrade_session_creds: Dict[str, Any]
) -> Output[List[Dict[str, Any]]]:
    """
    Fetches list of accounts from Tastytrade using the session credentials.
    
    Args:
        tastytrade_session_creds: Dictionary containing API credentials
        
    Returns:
        Output containing list of account dictionaries with metadata
    """
    try:
        session = Session(**tastytrade_session_creds)
        accounts = Account.get(session)
        
        # Convert account objects to a list of dicts for processing
        account_data = [
            {
                "account_number": acc.account_number,
                "margin_or_cash": acc.margin_or_cash,
                "account_type_name": acc.account_type_name,
                "nickname": acc.nickname
            }
            for acc in accounts
        ]
        
        context.log.info(f"Successfully fetched {len(account_data)} accounts")
        
        return Output(
            value=account_data,
            metadata={
                "num_accounts": len(account_data),
                "account_types": [acc["account_type_name"] for acc in account_data],
            }
        )
    except Exception as e:
        context.log.error(f"Failed to fetch Tastytrade accounts: {str(e)}")
        raise

@asset(
    description="Fetch 30-day historical price data for multiple stocks",
    group_name="tastytrade",
)
async def multi_stock_historical_candles(
    context: AssetExecutionContext,
    tastytrade_session_creds: Dict[str, Any]
) -> Output[List[Dict[str, Any]]]:
    """
    Fetches daily stock prices (candles) for multiple symbols for the past 30 trading days.
    
    Args:
        tastytrade_session_creds: Dictionary containing API credentials
        
    Returns:
        Output containing list of candle data dictionaries with metadata
    """
    symbols = ['AAPL', 'TSLA', 'MSFT', 'NVDA']
    start_date = datetime.now() - timedelta(days=50)
    
    context.log.info(f"Fetching historical data for {len(symbols)} symbols: {symbols}")
    
    try:
        session = Session(**tastytrade_session_creds)
        if session.is_test:
            data = session._get("/api-quote-tokens")
            session._streamer_refresh(data)
        
        candles = []
        async with DXLinkStreamer(session) as streamer:
            await streamer.subscribe_candle(symbols, interval='1d', start_time=start_date)
            
            try:
                async with asyncio.timeout(15):  # Slightly longer for multiple stocks
                    async for candle in streamer.listen(Candle):
                        if candle.close == 0:
                            continue
                        
                        candles.append({
                            "symbol": candle.event_symbol,
                            "time": datetime.fromtimestamp(candle.time / 1000).strftime('%Y-%m-%d'),
                            "open": float(candle.open),
                            "high": float(candle.high),
                            "low": float(candle.low),
                            "close": float(candle.close),
                            "volume": float(candle.volume)
                        })
            except asyncio.TimeoutError:
                context.log.info(f"Timeout reached, collected {len(candles)} candles")
            except Exception as e:
                context.log.error(f"Error fetching candles: {e}")
                raise
        
        if candles:
            df = pd.DataFrame(candles)
            df['time'] = pd.to_datetime(df['time'])
            # Sort and take last 30 for each symbol
            df = df.sort_values(['symbol', 'time'])
            df = df.groupby('symbol').tail(30)
            
            df['time'] = df['time'].dt.strftime('%Y-%m-%d')
            result = df.to_dict('records')
            
            context.log.info(f"Successfully fetched {len(result)} total candles")
            for symbol in symbols:
                symbol_count = len([c for c in result if c['symbol'] == symbol])
                context.log.info(f"  {symbol}: {symbol_count} candles")
            
            return Output(
                value=result,
                metadata={
                    "num_candles": len(result),
                    "symbols": symbols,
                    "date_range": f"{df['time'].min()} to {df['time'].max()}",
                    "preview": MetadataValue.md(df.head(10).to_markdown()),
                }
            )
        
        context.log.warning("No candle data received")
        return Output(value=[], metadata={"num_candles": 0})
        
    except Exception as e:
        context.log.error(f"Failed to fetch historical candles: {str(e)}")
        raise

@asset(
    description="Export stock data to CSV file",
    group_name="tastytrade",
)
def multi_stock_prices_csv(
    context: AssetExecutionContext,
    multi_stock_historical_candles: List[Dict[str, Any]]
) -> Output[str]:
    """
    Saves multi-stock historical candle data to CSV.
    
    Args:
        multi_stock_historical_candles: List of candle data dictionaries
        
    Returns:
        Output containing the file path with metadata
    """
    if not multi_stock_historical_candles:
        context.log.warning("No data to save to CSV")
        return Output(value="", metadata={"status": "no_data"})
    
    df = pd.DataFrame(multi_stock_historical_candles)
    output_path = "multi_stock_prices.csv"
    df.to_csv(output_path, index=False)
    
    context.log.info(f"Saved {len(df)} rows to {output_path}")
    
    return Output(
        value=output_path,
        metadata={
            "file_path": output_path,
            "num_rows": len(df),
            "file_size_kb": round(os.path.getsize(output_path) / 1024, 2),
        }
    )
