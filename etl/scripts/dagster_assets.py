# etl/scripts/dagster_assets.py
from dagster import asset, MaterializeResult, MetadataValue, define_asset_job, ScheduleDefinition, Definitions
from datetime import datetime, timedelta
import pandas as pd
import httpx
import os
import sys
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, ForeignKey
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

# Configurar logging básico
import logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

Base = declarative_base()

# Definição dos modelos
class Signal(Base):
    __tablename__ = 'signal'
    id = Column(Integer, primary_key=True)
    name = Column(String(50), unique=True, nullable=False)

class Data(Base):
    __tablename__ = 'data'
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    signal_id = Column(Integer, ForeignKey('signal.id'), nullable=False)
    value = Column(Float, nullable=False)

def init_target_db(db_url):
    """Inicializar banco de dados alvo"""
    try:
        engine = create_engine(db_url)
        Base.metadata.create_all(engine)
        
        Session = sessionmaker(bind=engine)
        session = Session()
        
        # Inserir sinais padrão
        signals = ['wind_speed', 'power']
        for signal_name in signals:
            existing = session.query(Signal).filter_by(name=signal_name).first()
            if not existing:
                signal = Signal(name=signal_name)
                session.add(signal)
                logger.info(f"Signal '{signal_name}' adicionado")
        
        session.commit()
        session.close()
        logger.info("Banco alvo inicializado com sucesso")
        return engine
    except Exception as e:
        logger.error(f"Erro ao inicializar banco alvo: {e}")
        raise

def fetch_data_from_api(date, api_base_url):
    """Buscar dados da API"""
    start_date = datetime.combine(date, datetime.min.time())
    end_date = datetime.combine(date, datetime.max.time())
    
    url = f"{api_base_url}/data"
    params = {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "variables": "wind_speed,power"
    }
    
    logger.info(f"Buscando dados da API: {url}")
    logger.info(f"Parâmetros: {params}")
    
    try:
        with httpx.Client(timeout=30.0) as client:
            response = client.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            
            if not data:
                logger.warning(f"Nenhum dado encontrado para {date}")
                return pd.DataFrame()
            
            df = pd.DataFrame(data)
            logger.info(f"Buscados {len(df)} registros")
            return df
            
    except Exception as e:
        logger.error(f"Erro ao buscar dados: {e}")
        raise

def aggregate_data(df, freq='10min'):
    """Agregar dados para intervalos de 10 minutos"""
    if df.empty:
        logger.warning("DataFrame vazio, nenhuma agregação realizada")
        return pd.DataFrame()
    
    logger.info(f"Agregando dados - frequência: {freq}")
    logger.info(f"Shape original: {df.shape}")
    
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df.set_index('timestamp', inplace=True)
    
    aggregated = pd.DataFrame()
    
    if 'wind_speed' in df.columns:
        aggregated['wind_speed_mean'] = df['wind_speed'].resample(freq).mean()
        aggregated['wind_speed_min'] = df['wind_speed'].resample(freq).min()
        aggregated['wind_speed_max'] = df['wind_speed'].resample(freq).max()
        aggregated['wind_speed_std'] = df['wind_speed'].resample(freq).std()
        logger.info("Agregações de wind_speed concluídas")
    
    if 'power' in df.columns:
        aggregated['power_mean'] = df['power'].resample(freq).mean()
        aggregated['power_min'] = df['power'].resample(freq).min()
        aggregated['power_max'] = df['power'].resample(freq).max()
        aggregated['power_std'] = df['power'].resample(freq).std()
        logger.info("Agregações de power concluídas")
    
    aggregated.reset_index(inplace=True)
    logger.info(f"Dados agregados: {len(aggregated)} intervalos de {freq}")
    
    return aggregated

def save_to_target_db(df, db_url, date):
    """Salvar dados agregados no banco alvo"""
    if df.empty:
        logger.warning(f"Nenhum dado para salvar em {date}")
        return
    
    logger.info(f"Salvando dados no banco alvo para {date}")
    
    engine = create_engine(db_url)
    Session = sessionmaker(bind=engine)
    session = Session()
    
    try:
        # Buscar signals
        wind_signal = session.query(Signal).filter_by(name='wind_speed').first()
        power_signal = session.query(Signal).filter_by(name='power').first()
        
        if not wind_signal or not power_signal:
            logger.error("Signals não encontrados no banco alvo")
            return
        
        data_points = []
        
        for _, row in df.iterrows():
            timestamp = row['timestamp']
            
            # Wind speed data points
            for stat in ['mean', 'min', 'max', 'std']:
                col_name = f'wind_speed_{stat}'
                if col_name in df.columns:
                    value = row[col_name]
                    if not pd.isna(value):
                        data_points.append(Data(
                            timestamp=timestamp,
                            signal_id=wind_signal.id,
                            value=round(value, 2)
                        ))
            
            # Power data points
            for stat in ['mean', 'min', 'max', 'std']:
                col_name = f'power_{stat}'
                if col_name in df.columns:
                    value = row[col_name]
                    if not pd.isna(value):
                        data_points.append(Data(
                            timestamp=timestamp,
                            signal_id=power_signal.id,
                            value=round(value, 2)
                        ))
        
        # Inserir em lote
        if data_points:
            session.bulk_save_objects(data_points)
            session.commit()
            logger.info(f"Salvos {len(data_points)} pontos de dados para {date}")
        else:
            logger.warning(f"Nenhum ponto de dados para salvar em {date}")
            
    except Exception as e:
        session.rollback()
        logger.error(f"Erro ao salvar no banco: {e}")
        raise
    finally:
        session.close()

@asset
def daily_aggregated_data():
    """Asset que processa dados diários"""
    # Usar data atual
    date = datetime.now().date()
    
    api_base_url = os.getenv("API_BASE_URL", "http://api:8000")
    target_db_url = os.getenv("TARGET_DB_URL", "postgresql://target_user:target_pass@target-db:5432/target_db")
    
    logger.info(f"Processando dados para {date}")
    logger.info(f"API URL: {api_base_url}")
    logger.info(f"Target DB: {target_db_url}")
    
    try:
        # 1. Inicializar banco alvo
        init_target_db(target_db_url)
        
        # 2. Buscar dados da API
        df_raw = fetch_data_from_api(date, api_base_url)
        
        if df_raw.empty:
            return MaterializeResult(
                metadata={
                    "status": "no_data",
                    "date": MetadataValue.text(str(date))
                }
            )
        
        # 3. Agregar dados
        df_aggregated = aggregate_data(df_raw)
        
        if df_aggregated.empty:
            return MaterializeResult(
                metadata={
                    "status": "no_aggregated_data",
                    "date": MetadataValue.text(str(date))
                }
            )
        
        # 4. Salvar no banco alvo
        save_to_target_db(df_aggregated, target_db_url, date)
        
        # 5. Retornar resultado
        return MaterializeResult(
            metadata={
                "status": "success",
                "records_processed": len(df_raw),
                "records_aggregated": len(df_aggregated),
                "date": MetadataValue.text(str(date))
            }
        )
        
    except Exception as e:
        logger.error(f"Erro no processamento: {e}")
        raise

# Definir job
etl_job = define_asset_job(name="etl_job", selection=["daily_aggregated_data"])

# Definir schedule (executa diariamente às 1:00)
etl_schedule = ScheduleDefinition(
    name="daily_etl_schedule",
    cron_schedule="0 1 * * *",
    job=etl_job,
)

defs = Definitions(
    assets=[daily_aggregated_data],
    jobs=[etl_job],
    schedules=[etl_schedule],
)