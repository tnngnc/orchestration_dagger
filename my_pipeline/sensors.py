"""
Dagster sensors for monitoring and alerting.
"""
from dagster import (
    sensor,
    RunRequest,
    SensorEvaluationContext,
    AssetMaterialization,
    DefaultSensorStatus,
)
from datetime import datetime, timedelta


@sensor(
    name="data_freshness_sensor",
    minimum_interval_seconds=3600,  # Check every hour
    default_status=DefaultSensorStatus.STOPPED,  # Start manually
    description="Monitor data freshness and trigger refresh if data is stale"
)
def data_freshness_sensor(context: SensorEvaluationContext):
    """
    Sensor that monitors data freshness and triggers a refresh
    if the data is older than 24 hours.
    
    This demonstrates how to build monitoring and alerting into
    your data pipelines.
    """
    # In a real implementation, you would:
    # 1. Query the database for the latest data timestamp
    # 2. Compare with current time
    # 3. Trigger a run if data is stale
    
    # For demo purposes, we'll log the check
    context.log.info("Checking data freshness...")
    
    # Example: Trigger if it's a weekday and after 5 PM
    now = datetime.now()
    if now.weekday() < 5 and now.hour >= 17:  # Monday-Friday after 5 PM
        context.log.info("Market closed, data may be stale. Consider refreshing.")
        # Uncomment to actually trigger runs:
        # yield RunRequest(run_key=f"freshness_check_{now.isoformat()}")
    
    # Return nothing if no action needed
    return


@sensor(
    name="data_quality_alert_sensor",
    minimum_interval_seconds=7200,  # Check every 2 hours
    default_status=DefaultSensorStatus.STOPPED,
    description="Alert on data quality issues"
)
def data_quality_alert_sensor(context: SensorEvaluationContext):
    """
    Sensor that monitors for data quality issues and can trigger
    alerts or remediation jobs.
    
    This could be extended to:
    - Check for missing data
    - Validate data ranges
    - Monitor for anomalies
    - Send notifications (email, Slack, PagerDuty)
    """
    context.log.info("Running data quality checks...")
    
    # In production, you would:
    # 1. Query the database for quality metrics
    # 2. Check against thresholds
    # 3. Send alerts if issues found
    # 4. Optionally trigger remediation jobs
    
    return
