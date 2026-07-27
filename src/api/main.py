"""FastAPI Application Main Entrypoint.

Provides lightweight REST API endpoints for widgets, dashboards, and mobile apps.
Configurable data backends (PostgreSQL primary, DuckDB fallback).
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from src.api.routes import health, signals, snapshot
from src.common.logger import get_logger

logger = get_logger(__name__)

app = FastAPI(
    title="Financial Market Lakehouse Serving API",
    description="High-performance REST API serving Gold data marts for widgets, mobile apps, and external consumers.",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

# Configure Cross-Origin Resource Sharing (CORS) for web widgets
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register route controllers
app.include_router(health.router)
app.include_router(snapshot.router)
app.include_router(signals.router)


@app.on_event("startup")
def startup_event():
    logger.info("Financial Market Lakehouse REST API server started.")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("src.api.main:app", host="0.0.0.0", port=8000, reload=True)
