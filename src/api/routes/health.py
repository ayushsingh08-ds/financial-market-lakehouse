"""API Health Endpoint Controller."""

from fastapi import APIRouter
from src.api.schemas import HealthResponse
from src.api.services.query_service import check_active_backend

router = APIRouter(prefix="/api/v1", tags=["Health"])


@router.get("/health", response_model=HealthResponse)
def health_check():
    """Check REST API uptime and verify live active database backend (postgres or duckdb)."""
    backend = check_active_backend()
    return HealthResponse(
        status="healthy",
        backend=backend,
        version="1.0.0",
    )
