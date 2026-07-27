"""API Health Endpoint Controller."""

from fastapi import APIRouter
from src.api.schemas import HealthResponse
from src.api.services.query_service import get_postgres_connection

router = APIRouter(prefix="/api/v1", tags=["Health"])


@router.get("/health", response_model=HealthResponse)
def health_check():
    """Check REST API uptime and verify live PostgreSQL database connection."""
    conn = get_postgres_connection()
    conn.close()
    return HealthResponse(
        status="healthy",
        backend="postgres",
        version="1.0.0",
    )
