from fastapi import FastAPI, Query, HTTPException
from sqlalchemy import create_engine, column, select, table, text
from datetime import datetime
from typing import List, Optional
import os
from pydantic import BaseModel

app = FastAPI(title="Source Database API")

# Database connection
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://source_user:source_pass@localhost:5432/source_db")
engine = create_engine(DATABASE_URL)

# Whitelist de colunas permitidas para segurança contra SQL injection
ALLOWED_COLUMNS = {
    'wind_speed': 'wind_speed',
    'power': 'power',
    'ambient_temperature': 'ambient_temperature'
}

class DataResponse(BaseModel):
    timestamp: datetime
    wind_speed: Optional[float] = None
    power: Optional[float] = None
    ambient_temperature: Optional[float] = None

@app.get("/")
async def root():
    return {"message": "Source Database API is running"}

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return {"status": "healthy", "database": "connected"}
    except Exception as e:
        return {"status": "unhealthy", "database": "disconnected", "error": str(e)}

@app.get("/data", response_model=List[DataResponse])
async def get_data(
    start_date: datetime = Query(..., description="Start date (YYYY-MM-DD HH:MM:SS)"),
    end_date: datetime = Query(..., description="End date (YYYY-MM-DD HH:MM:SS)"),
    variables: Optional[str] = Query(None, description="Comma-separated variables: wind_speed,power,ambient_temperature")
):
    """Get data filtered by time range and selected variables"""
    
    # Validar e construir lista de colunas solicitadas
    if variables:
        requested_vars = [v.strip() for v in variables.split(',') if v.strip()]
        # Verificar se há variáveis inválidas
        invalid_vars = [v for v in requested_vars if v not in ALLOWED_COLUMNS]
        if invalid_vars:
            raise HTTPException(
                status_code=400, 
                detail=f"Invalid variables: {', '.join(invalid_vars)}. Allowed: {', '.join(ALLOWED_COLUMNS.keys())}"
            )
    else:
        requested_vars = list(ALLOWED_COLUMNS.keys())
    
    # Definir a tabela com SQLAlchemy (seguro contra SQL injection)
    data_table = table(
        'data',
        column('timestamp'),
        column('wind_speed'),
        column('power'),
        column('ambient_temperature')
    )
    
    # Construir query SELECT com colunas seguras
    columns_to_select = [data_table.c.timestamp] + [data_table.c[var] for var in requested_vars]
    query = select(*columns_to_select).where(
        (data_table.c.timestamp >= start_date) & 
        (data_table.c.timestamp <= end_date)
    ).order_by(data_table.c.timestamp)
    
    try:
        with engine.connect() as conn:
            result = conn.execute(query)
            
            data = []
            for row in result:
                row_dict = {"timestamp": row[0]}
                for i, var in enumerate(requested_vars, 1):
                    row_dict[var] = row[i]
                data.append(row_dict)
            
            return data
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database error: {str(e)}")

@app.get("/data/available-variables")
async def get_available_variables():
    """Get list of available variables"""
    return {
        "variables": list(ALLOWED_COLUMNS.keys()),
        "description": "All variables are available in the data table"
    }