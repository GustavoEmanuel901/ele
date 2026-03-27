from datetime import datetime, timedelta
import logging
import os

import pandas as pd
from dagster import (
    DailyPartitionsDefinition,
    Definitions,
    MaterializeResult,
    MetadataValue,
    asset,
    build_schedule_from_partitioned_job,
    define_asset_job,
    resource,
)
from sqlalchemy import Column, DateTime, Float, ForeignKey, Integer, String, create_engine, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

Base = declarative_base()


class Signal(Base):
    __tablename__ = "signal"
    id = Column(Integer, primary_key=True)
    name = Column(String(50), unique=True, nullable=False)


class Data(Base):
    __tablename__ = "data"
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    signal_id = Column(Integer, ForeignKey("signal.id"), nullable=False)
    value = Column(Float, nullable=False)


@resource(config_schema={"url": str})
def source_db_resource(init_context):
    return create_engine(init_context.resource_config["url"])


@resource(config_schema={"url": str})
def target_db_resource(init_context):
    return create_engine(init_context.resource_config["url"])


def init_target_db(target_engine):
    Base.metadata.create_all(target_engine)

    Session = sessionmaker(bind=target_engine)
    session = Session()
    try:
        for signal_name in ["wind_speed", "power"]:
            if not session.query(Signal).filter_by(name=signal_name).first():
                session.add(Signal(name=signal_name))
                logger.info("Signal '%s' adicionado", signal_name)
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def fetch_data_from_source_db(source_engine, date):
    start_date = datetime.combine(date, datetime.min.time())
    end_date = start_date + timedelta(days=1)

    query = text(
        """
        SELECT timestamp, wind_speed, power
        FROM data
        WHERE timestamp >= :start_date AND timestamp < :end_date
        ORDER BY timestamp
        """
    )

    with source_engine.connect() as connection:
        return pd.read_sql(query, connection, params={"start_date": start_date, "end_date": end_date})


def aggregate_data(df, freq="10min"):
    if df.empty:
        return pd.DataFrame()

    df = df.copy()
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df.set_index("timestamp", inplace=True)

    aggregated = pd.DataFrame()
    aggregated["wind_speed_mean"] = df["wind_speed"].resample(freq).mean()
    aggregated["wind_speed_min"] = df["wind_speed"].resample(freq).min()
    aggregated["wind_speed_max"] = df["wind_speed"].resample(freq).max()
    aggregated["wind_speed_std"] = df["wind_speed"].resample(freq).std()
    aggregated["power_mean"] = df["power"].resample(freq).mean()
    aggregated["power_min"] = df["power"].resample(freq).min()
    aggregated["power_max"] = df["power"].resample(freq).max()
    aggregated["power_std"] = df["power"].resample(freq).std()

    aggregated.reset_index(inplace=True)
    return aggregated


def save_to_target_db(df, target_engine, date):
    if df.empty:
        logger.warning("Nenhum dado para salvar em %s", date)
        return 0

    Session = sessionmaker(bind=target_engine)
    session = Session()

    try:
        wind_signal = session.query(Signal).filter_by(name="wind_speed").first()
        power_signal = session.query(Signal).filter_by(name="power").first()

        if not wind_signal or not power_signal:
            raise ValueError("Signals obrigatórios não encontrados no banco alvo")

        start_date = datetime.combine(date, datetime.min.time())
        end_date = start_date + timedelta(days=1)
        session.query(Data).filter(Data.timestamp >= start_date, Data.timestamp < end_date).delete()

        data_points = []
        for _, row in df.iterrows():
            timestamp = row["timestamp"]
            for stat in ["mean", "min", "max", "std"]:
                wind_value = row[f"wind_speed_{stat}"]
                if not pd.isna(wind_value):
                    data_points.append(
                        Data(timestamp=timestamp, signal_id=wind_signal.id, value=round(float(wind_value), 2))
                    )

                power_value = row[f"power_{stat}"]
                if not pd.isna(power_value):
                    data_points.append(
                        Data(timestamp=timestamp, signal_id=power_signal.id, value=round(float(power_value), 2))
                    )

        if data_points:
            session.bulk_save_objects(data_points)

        session.commit()
        return len(data_points)
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


daily_partitions = DailyPartitionsDefinition(start_date="2024-01-01")


@asset(partitions_def=daily_partitions, required_resource_keys={"source_db", "target_db"})
def daily_aggregated_data(context) -> MaterializeResult:
    partition_key = context.partition_key or datetime.now().strftime("%Y-%m-%d")
    date = datetime.strptime(partition_key, "%Y-%m-%d").date()

    logger.info("Processando partição diária: %s", partition_key)

    source_engine = context.resources.source_db
    target_engine = context.resources.target_db

    init_target_db(target_engine)
    df_raw = fetch_data_from_source_db(source_engine, date)

    if df_raw.empty:
        return MaterializeResult(
            metadata={
                "status": "no_data",
                "partition": MetadataValue.text(partition_key),
                "records_processed": 0,
            }
        )

    df_aggregated = aggregate_data(df_raw)
    records_written = save_to_target_db(df_aggregated, target_engine, date)

    return MaterializeResult(
        metadata={
            "status": "success",
            "partition": MetadataValue.text(partition_key),
            "records_processed": len(df_raw),
            "records_aggregated": len(df_aggregated),
            "records_written": records_written,
        }
    )


etl_job = define_asset_job(name="etl_job", selection=["daily_aggregated_data"])

etl_schedule = build_schedule_from_partitioned_job(
    etl_job,
    name="daily_etl_schedule",
    hour_of_day=1,
    minute_of_hour=0,
)

defs = Definitions(
    assets=[daily_aggregated_data],
    jobs=[etl_job],
    schedules=[etl_schedule],
    resources={
        "source_db": source_db_resource.configured(
            {
                "url": os.getenv(
                    "SOURCE_DB_URL",
                    "postgresql://source_user:source_pass@source-db:5432/source_db",
                )
            }
        ),
        "target_db": target_db_resource.configured(
            {
                "url": os.getenv(
                    "TARGET_DB_URL",
                    "postgresql://target_user:target_pass@target-db:5432/target_db",
                )
            }
        ),
    },
)