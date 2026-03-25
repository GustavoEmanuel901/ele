# etl/dagster_assets.py
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue, Definitions, ScheduleDefinition
from dagster import ResourceDefinition, resource
from datetime import datetime, timedelta
import pandas as pd
import httpx
from sqlalchemy import create_engine
import os

@resource
def api_client_resource():
    """Resource for API client"""
    base_url = os.getenv("API_BASE_URL", "http://api:8000")
    return {"base_url": base_url}

@resource
def target_db_resource():
    """Resource for target database"""
    db_url = os.getenv("TARGET_DB_URL", "postgresql://target_user:target_pass@target-db:5432/target_db")
    engine = create_engine(db_url)
    return engine

@asset(
    partitions_def=DailyPartitionsDefinition(start_date="2024-01-01", end_date="2024-01-10")
)
def daily_aggregated_data(context: AssetExecutionContext, api_client, target_db):
    """
    Asset that processes daily data through ETL pipeline
    """
    # Get partition date
    partition_date = context.partition_key
    
    # Log partition info
    context.log.info(f"Processing data for {partition_date}")
    
    # Fetch data from API
    start_date = datetime.strptime(partition_date, "%Y-%m-%d")
    end_date = start_date + timedelta(days=1) - timedelta(seconds=1)
    
    api_url = f"{api_client['base_url']}/data"
    params = {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "variables": "wind_speed,power"
    }
    
    with httpx.Client() as client:
        response = client.get(api_url, params=params)
        response.raise_for_status()
        data = response.json()
    
    df_raw = pd.DataFrame(data)
    
    # Aggregate data
    df_raw['timestamp'] = pd.to_datetime(df_raw['timestamp'])
    df_raw.set_index('timestamp', inplace=True)
    
    # Resample to 10 minutes
    df_aggregated = df_raw.resample('10min').agg({
        'wind_speed': ['mean', 'min', 'max', 'std'],
        'power': ['mean', 'min', 'max', 'std']
    })
    
    # Flatten column names
    df_aggregated.columns = [f"{col[0]}_{col[1]}" for col in df_aggregated.columns]
    df_aggregated.reset_index(inplace=True)
    
    # Save to target database
    # This would integrate with the ETL script's save functionality
    
    return MaterializeResult(
        metadata={
            "records_processed": len(df_raw),
            "records_aggregated": len(df_aggregated),
            "partition": MetadataValue.text(partition_date),
        }
    )

# Job and Schedule
etl_job = define_asset_job(name="etl_job", selection=["daily_aggregated_data"])

# Schedule to run daily at 1 AM
etl_schedule = ScheduleDefinition(
    name="daily_etl_schedule",
    cron_schedule="0 1 * * *",  # Run at 1 AM daily
    job=etl_job,
)

defs = Definitions(
    assets=[daily_aggregated_data],
    resources={
        "api_client": api_client_resource,
        "target_db": target_db_resource,
    },
    jobs=[etl_job],
    schedules=[etl_schedule],
)