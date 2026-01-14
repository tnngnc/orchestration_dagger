"""
Dagster schedules for automating pipeline execution.
"""
from dagster import (
    ScheduleDefinition,
    AssetSelection,
    define_asset_job,
)


# Job to refresh all stock data (for daily schedule)
refresh_stock_data_daily_job = define_asset_job(
    name="refresh_stock_data_daily",
    selection=AssetSelection.all(),
    description="Daily refresh of all stock data from Tastytrade and load to MySQL"
)

# Job to refresh all stock data (for weekly schedule)
refresh_stock_data_weekly_job = define_asset_job(
    name="refresh_stock_data_weekly",
    selection=AssetSelection.all(),
    description="Weekly refresh of all stock data from Tastytrade and load to MySQL"
)

# Job to refresh only Tastytrade data
refresh_tastytrade_job = define_asset_job(
    name="refresh_tastytrade_only",
    selection=AssetSelection.groups("tastytrade"),
    description="Refresh only Tastytrade API data"
)

# Job to refresh MySQL data
refresh_mysql_job = define_asset_job(
    name="refresh_mysql_only", 
    selection=AssetSelection.groups("mysql"),
    description="Refresh only MySQL operations"
)


# Schedule to run daily after market close (4:30 PM ET)
daily_market_data_schedule = ScheduleDefinition(
    name="daily_market_data_schedule",
    job=refresh_stock_data_daily_job,
    cron_schedule="30 16 * * 1-5",  # 4:30 PM ET, Monday-Friday
    description="Fetch and load daily stock data after market close"
)

# Schedule for weekly data quality check (Sunday at 2 AM)
weekly_data_quality_schedule = ScheduleDefinition(
    name="weekly_data_quality_schedule",
    job=refresh_stock_data_weekly_job,
    cron_schedule="0 2 * * 0",  # 2 AM on Sundays
    description="Weekly data quality verification and summary"
)

