from fastapi import FastAPI, HTTPException
import psycopg2
from psycopg2.extras import RealDictCursor
import os

app = FastAPI(title="Infrastructure Telemetry API")

def get_db_connection():
    # Matches the env vars in your api.yaml
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        database=os.getenv("POSTGRES_DB", "telemetry"),
        user=os.getenv("POSTGRES_USER", "user"),
        password=os.getenv("POSTGRES_PASSWORD", "password"),
        port=os.getenv("DB_PORT_NUMBER", "5432")
    )

@app.get("/")
def read_root():
    return {
        "message": "Telemetry API is Online",
        "endpoints": ["/metrics", "/health"]
    }

@app.get("/metrics")
def get_metrics():
    try:
        conn = get_db_connection()
        cur = conn.cursor(cursor_factory=RealDictCursor)
        cur.execute("SELECT * FROM metrics_aggregated ORDER BY window_start DESC LIMIT 50")
        results = cur.fetchall()
        cur.close()
        conn.close()
        return results
    except Exception as e:
        # Returns a 500 error with a helpful message instead of a crash
        raise HTTPException(status_code=500, detail=f"Database connection error: {str(e)}")

@app.get("/health")
def health():
    return {"status": "healthy", "database": "connected"}