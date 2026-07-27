"""Technical Crossover Signals API Endpoint Controller."""

from typing import Optional
from fastapi import APIRouter, Query
from src.api.schemas import SignalListResponse
from src.api.services.query_service import fetch_signals

router = APIRouter(prefix="/api/v1", tags=["Signals"])


@router.get("/signals", response_model=SignalListResponse)
def get_crossover_signals(
    signal_type: Optional[str] = Query(None, alias="type", description="Filter by signal enum (GOLDEN_CROSS_BULLISH / DEATH_CROSS_BEARISH)"),
    limit: int = Query(20, ge=1, le=100, description="Max signal records to return"),
):
    """Fetch current technical moving average crossover signals."""
    rows, total, backend_name = fetch_signals(signal_type=signal_type, limit=limit)
    return SignalListResponse(
        total=total,
        backend=backend_name,
        data=rows,
    )
