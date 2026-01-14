"""
Unit tests for Tastytrade assets.
"""
import pytest
from dagster import build_asset_context
from my_pipeline.tasty_assets import (
    tastytrade_session_creds,
    multi_stock_prices_csv,
)


def test_tastytrade_session_creds_success(mock_env_vars):
    """Test successful credential loading."""
    context = build_asset_context()
    result = tastytrade_session_creds(context)
    
    assert result["provider_secret"] == "test_secret"
    assert result["refresh_token"] == "test_token"
    assert result["is_test"] is True


def test_tastytrade_session_creds_missing_env():
    """Test that missing credentials raise ValueError."""
    context = build_asset_context()
    
    with pytest.raises(ValueError, match="Missing TASTYTRADE"):
        tastytrade_session_creds(context)


def test_multi_stock_prices_csv_with_data(sample_candle_data, tmp_path):
    """Test CSV export with valid data."""
    import os
    
    # Change to temp directory for test
    original_dir = os.getcwd()
    os.chdir(tmp_path)
    
    try:
        context = build_asset_context()
        result = multi_stock_prices_csv(context, sample_candle_data)
        
        assert result.value == "multi_stock_prices.csv"
        assert result.metadata["num_rows"] == 2
        assert os.path.exists("multi_stock_prices.csv")
    finally:
        os.chdir(original_dir)


def test_multi_stock_prices_csv_empty_data():
    """Test CSV export with empty data."""
    context = build_asset_context()
    result = multi_stock_prices_csv(context, [])
    
    assert result.value == ""
    assert result.metadata["status"] == "no_data"


# Note: Add more tests for async functions and database operations
# These would require more sophisticated mocking
