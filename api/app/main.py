from fastapi import FastAPI, Query, HTTPException
from sqlalchemy import create_engine, text
from datetime import datetime
from typing import List, Optional
import os
from pydantic import BaseModel

app = FastAPI(title="Source Database API")

# Database connection
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://source_user:source_pass@localhost:5432/source_db")
engine = create_engine(DATABASE_URL)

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
    allowed_vars = ['wind_speed', 'power', 'ambient_temperature']
    
    if variables:
        requested_vars = [v.strip() for v in variables.split(',') if v.strip() in allowed_vars]
    else:
        requested_vars = allowed_vars
    
    if not requested_vars:
        raise HTTPException(status_code=400, detail="No valid variables requested")
    
    select_clause = ['timestamp'] + requested_vars
    query = text(f"""
        SELECT {', '.join(select_clause)}
        FROM data
        WHERE timestamp BETWEEN :start_date AND :end_date
        ORDER BY timestamp
    """)
    
    try:
        with engine.connect() as conn:
            result = conn.execute(query, {
                "start_date": start_date,
                "end_date": end_date
            })
            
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
        "variables": ["wind_speed", "power", "ambient_temperature"],
        "description": "All variables are available in the data table"
    }