# etl/etl_script.py
import httpx
import pandas as pd
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, ForeignKey
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, relationship
from datetime import datetime, timedelta
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

Base = declarative_base()

# Target database models
class Signal(Base):
    __tablename__ = 'signal'
    
    id = Column(Integer, primary_key=True)
    name = Column(String(50), unique=True, nullable=False)
    
    # Relationship
    data_points = relationship("Data", back_populates="signal")

class Data(Base):
    __tablename__ = 'data'
    
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    signal_id = Column(Integer, ForeignKey('signal.id'), nullable=False)
    value = Column(Float, nullable=False)
    
    # Relationship
    signal = relationship("Signal", back_populates="data_points")

def init_target_db(db_url):
    """Initialize target database with tables and auxiliary data"""
    engine = create_engine(db_url)
    Base.metadata.create_all(engine)
    
    # Insert auxiliary data (signals)
    Session = sessionmaker(bind=engine)
    session = Session()
    
    # Define signals
    signals = ['wind_speed', 'power']
    
    for signal_name in signals:
        existing = session.query(Signal).filter_by(name=signal_name).first()
        if not existing:
            signal = Signal(name=signal_name)
            session.add(signal)
            logger.info(f"Added signal: {signal_name}")
    
    session.commit()
    session.close()
    
    return engine

def fetch_data_from_api(date, api_base_url):
    """Fetch data from API for a specific date"""
    start_date = datetime.combine(date, datetime.min.time())
    end_date = datetime.combine(date, datetime.max.time())
    
    url = f"{api_base_url}/data"
    params = {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "variables": "wind_speed,power"
    }
    
    try:
        with httpx.Client() as client:
            response = client.get(url, params=params, timeout=30.0)
            response.raise_for_status()
            data = response.json()
            return pd.DataFrame(data)
    except Exception as e:
        logger.error(f"Error fetching data from API: {e}")
        raise

def aggregate_data(df, freq='10min'):
    """Aggregate data to 10-minute intervals with statistics"""
    if df.empty:
        return pd.DataFrame()
    
    # Set timestamp as index
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df.set_index('timestamp', inplace=True)
    
    # Resample and aggregate
    aggregated = pd.DataFrame()
    
    # Wind speed aggregations
    aggregated['wind_speed_mean'] = df['wind_speed'].resample(freq).mean()
    aggregated['wind_speed_min'] = df['wind_speed'].resample(freq).min()
    aggregated['wind_speed_max'] = df['wind_speed'].resample(freq).max()
    aggregated['wind_speed_std'] = df['wind_speed'].resample(freq).std()
    
    # Power aggregations
    aggregated['power_mean'] = df['power'].resample(freq).mean()
    aggregated['power_min'] = df['power'].resample(freq).min()
    aggregated['power_max'] = df['power'].resample(freq).max()
    aggregated['power_std'] = df['power'].resample(freq).std()
    
    # Reset index to get timestamp back as column
    aggregated.reset_index(inplace=True)
    
    return aggregated

def save_to_target_db(df, db_url, date):
    """Save aggregated data to target database"""
    engine = create_engine(db_url)
    Session = sessionmaker(bind=engine)
    session = Session()
    
    # Get signal IDs
    wind_signal = session.query(Signal).filter_by(name='wind_speed').first()
    power_signal = session.query(Signal).filter_by(name='power').first()
    
    # Prepare data for insertion
    data_points = []
    
    for _, row in df.iterrows():
        timestamp = row['timestamp']
        
        # Wind speed data points
        for stat in ['mean', 'min', 'max', 'std']:
            value = row[f'wind_speed_{stat}']
            if not pd.isna(value):
                data_points.append(Data(
                    timestamp=timestamp,
                    signal_id=wind_signal.id,
                    value=value
                ))
        
        # Power data points
        for stat in ['mean', 'min', 'max', 'std']:
            value = row[f'power_{stat}']
            if not pd.isna(value):
                data_points.append(Data(
                    timestamp=timestamp,
                    signal_id=power_signal.id,
                    value=value
                ))
    
    # Bulk insert
    session.bulk_save_objects(data_points)
    session.commit()
    session.close()
    
    logger.info(f"Saved {len(data_points)} data points for date {date}")

def run_etl(date_str, api_base_url, target_db_url):
    """Main ETL function"""
    try:
        # Parse date
        date = datetime.strptime(date_str, '%Y-%m-%d').date()
        
        logger.info(f"Starting ETL for date: {date}")
        
        # Initialize target database
        init_target_db(target_db_url)
        
        # Fetch data from API
        df_raw = fetch_data_from_api(date, api_base_url)
        logger.info(f"Fetched {len(df_raw)} records")
        
        if df_raw.empty:
            logger.warning(f"No data found for date {date}")
            return
        
        # Aggregate data
        df_aggregated = aggregate_data(df_raw)
        logger.info(f"Aggregated to {len(df_aggregated)} 10-minute intervals")
        
        # Save to target database
        save_to_target_db(df_aggregated, target_db_url, date)
        
        logger.info(f"ETL completed successfully for date {date}")
        
    except Exception as e:
        logger.error(f"ETL failed: {e}")
        raise

if __name__ == "__main__":
    import sys
    
    if len(sys.argv) < 2:
        date_str = datetime.now().strftime('%Y-%m-%d')
        logger.info(f"No date argument provided, using current date: {date_str}")
    else:
        date_str = sys.argv[1]

    api_base_url = os.getenv("API_BASE_URL", "http://localhost:8000")
    target_db_url = os.getenv("TARGET_DB_URL", "postgresql://target_user:target_pass@localhost:5432/target_db")
    
    run_etl(date_str, api_base_url, target_db_url)