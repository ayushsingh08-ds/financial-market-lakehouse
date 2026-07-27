"""Stock Snapshot API Endpoint Controller."""

from typing import Optional
from fastapi import APIRouter, HTTPException, Query, status
from src.api.schemas import SnapshotListResponse, StockSnapshot
from src.api.services.query_service import fetch_all_snapshots, fetch_snapshot_by_symbol

router = APIRouter(prefix="/api/v1", tags=["Snapshot"])


@router.get("/snapshot", response_model=SnapshotListResponse)
def get_stock_snapshots(
    limit: int = Query(50, ge=1, le=500, description="Max records to return"),
    offset: int = Query(0, ge=0, description="Pagination offset"),
    search: Optional[str] = Query(None, description="Optional ticker symbol filter string"),
):
    """Fetch paginated stock market snapshots for widgets and mobile apps."""
    rows, total, backend_name = fetch_all_snapshots(limit=limit, offset=offset, search=search)
    return SnapshotListResponse(
        total=total,
        limit=limit,
        offset=offset,
        backend=backend_name,
        data=rows,
    )


@router.get("/snapshot/{symbol}", response_model=StockSnapshot)
def get_single_stock_snapshot(symbol: str):
    """Fetch latest snapshot record for a specific ticker symbol (case-insensitive)."""
    record, _ = fetch_snapshot_by_symbol(symbol=symbol)
    if not record:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Stock snapshot for symbol '{symbol.upper()}' was not found.",
        )
    return record
