import os
from fastapi import FastAPI, HTTPException
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import text
from typing import List
from dotenv import load_dotenv

load_dotenv()

DB_USER = os.getenv("POSTGRES_USER", "user")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "password")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DB_NAME = os.getenv("POSTGRES_DB", "telemetry")

# Database connection URL (asyncpg driver)
DATABASE_URL = f"postgresql+asyncpg://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

engine = create_async_engine(DATABASE_URL, echo=False)
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

app = FastAPI(title="Infrastructure Telemetry API")

@app.get("/servers/{server_id}/metrics")
async def get_server_metrics(server_id: str):
    """Fetch the last 10 aggregated windows for a specific server."""
    async with async_session() as session:
        # This query uses your (server_id, window_start) composite index
        query = text("""
            SELECT window_start, cpu_avg, mem_max 
            FROM metrics_aggregated 
            WHERE server_id = :sid 
            ORDER BY window_start DESC 
            LIMIT 10
        """)
        result = await session.execute(query, {"sid": server_id})
        rows = result.all()
        
        if not rows:
            raise HTTPException(status_code=404, detail="Server not found")
            
        return [{"time": r[0], "cpu": round(r[1], 2), "mem": round(r[2], 2)} for r in rows]

@app.get("/alerts")
async def get_high_cpu_alerts():
    """Find all servers with avg CPU > 80. Uses our Partial Index!"""
    async with async_session() as session:
        # This query is instant because of: CREATE INDEX ... WHERE cpu_avg > 80
        query = text("""
            SELECT server_id, window_start, cpu_avg 
            FROM metrics_aggregated 
            WHERE cpu_avg > 80 
            ORDER BY window_start DESC
        """)
        result = await session.execute(query)
        return [{"server": r[0], "time": r[1], "cpu": r[2]} for r in result.all()]

@app.get("/analytics/summary")
async def get_summary():
    """Cluster-wide health check."""
    async with async_session() as session:
        query = text("SELECT COUNT(DISTINCT server_id), AVG(cpu_avg) FROM metrics_aggregated")
        result = await session.execute(query)
        stats = result.one()
        return {"active_servers": stats[0], "cluster_avg_cpu": round(stats[1] or 0, 2)}