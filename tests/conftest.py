"""
Test configuration and fixtures for Dagster assets.
"""
import pytest
from dagster import build_asset_context
from unittest.mock import Mock, patch
import os


@pytest.fixture
def mock_env_vars():
    """Mock environment variables for testing."""
    with patch.dict(os.environ, {
        'TASTYTRADE_CLIENT_SECRET': 'test_secret',
        'TASTYTRADE_REFRESH_TOKEN': 'test_token',
        'MYSQL_HOST': 'localhost',
        'MYSQL_PORT': '3306',
        'MYSQL_DATABASE': 'test_db',
        'MYSQL_USER': 'test_user',
        'MYSQL_PASSWORD': 'test_password',
    }):
        yield


@pytest.fixture
def mock_tastytrade_session():
    """Mock Tastytrade session for testing."""
    with patch('my_pipeline.tasty_assets.Session') as mock_session:
        yield mock_session


@pytest.fixture
def sample_candle_data():
    """Sample candle data for testing."""
    return [
        {
            "symbol": "AAPL",
            "time": "2024-01-01",
            "open": 150.0,
            "high": 155.0,
            "low": 149.0,
            "close": 154.0,
            "volume": 1000000.0
        },
        {
            "symbol": "TSLA",
            "time": "2024-01-01",
            "open": 200.0,
            "high": 205.0,
            "low": 198.0,
            "close": 203.0,
            "volume": 2000000.0
        }
    ]
