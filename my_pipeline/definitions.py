import os
from dagster import Definitions, load_assets_from_modules, AssetSelection
from dotenv import load_dotenv

from . import tasty_assets, mysql_assets
from .resources import MySQLResource, TastytradeResource
from .schedules import (
    daily_market_data_schedule,
    weekly_data_quality_schedule,
    refresh_tastytrade_job,
    refresh_mysql_job,
)
from .sensors import data_freshness_sensor, data_quality_alert_sensor

# Load environment variables
load_dotenv()

# Load assets from modules (they have their own group names defined)
tastytrade_assets = load_assets_from_modules([tasty_assets])
mysql_assets_grouped = load_assets_from_modules([mysql_assets])


# Combine all assets
all_assets = [*tastytrade_assets, *mysql_assets_grouped]


defs = Definitions(
    assets=all_assets,
    schedules=[
        daily_market_data_schedule,
        weekly_data_quality_schedule,
    ],
    sensors=[
        data_freshness_sensor,
        data_quality_alert_sensor,
    ],
    jobs=[
        # Only include jobs not attached to schedules
        refresh_tastytrade_job,
        refresh_mysql_job,
    ],
    resources={
        "mysql": MySQLResource(
            host=os.getenv("MYSQL_HOST", "localhost"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE", "stock_data"),
            user=os.getenv("MYSQL_USER", "dagster_user"),
            password=os.getenv("MYSQL_PASSWORD", "dagster_password"),
        ),
        "tastytrade": TastytradeResource(
            client_secret=os.getenv("TASTYTRADE_CLIENT_SECRET", ""),
            refresh_token=os.getenv("TASTYTRADE_REFRESH_TOKEN", ""),
            is_test=True,
        ),
    },
)
