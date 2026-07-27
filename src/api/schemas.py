"""Pydantic schemas for REST API endpoints."""

import datetime
from typing import List, Optional
from pydantic import BaseModel, Field


class StockSnapshot(BaseModel):
    """Pydantic schema for stock snapshot records."""

    symbol: str = Field(..., description="Ticker symbol (e.g. AAPL)")
    date: datetime.date = Field(..., description="Trading date YYYY-MM-DD")
    close_price: float = Field(..., description="Latest closing price")
    open_price: Optional[float] = Field(None, description="Opening price")
    high_price: Optional[float] = Field(None, description="Daily high price")
    low_price: Optional[float] = Field(None, description="Daily low price")
    volume: int = Field(..., description="Daily trading volume")
    daily_return_pct: Optional[float] = Field(None, description="1-day percentage return")
    ma_7d: Optional[float] = Field(None, description="7-day simple moving average")
    ma_20d: Optional[float] = Field(None, description="20-day simple moving average")
    ma_50d: Optional[float] = Field(None, description="50-day simple moving average")
    volatility_20d: Optional[float] = Field(None, description="20-day rolling return volatility")
    signal: str = Field(..., description="Technical crossover signal (GOLDEN_CROSS_BULLISH / DEATH_CROSS_BEARISH / NEUTRAL)")
    fifty_two_week_high: Optional[float] = Field(None, description="52-week high price")
    fifty_two_week_low: Optional[float] = Field(None, description="52-week low price")


class SnapshotListResponse(BaseModel):
    """Paginated response for snapshot list endpoint."""

    total: int = Field(..., description="Total available snapshot records")
    limit: int = Field(..., description="Requested limit")
    offset: int = Field(..., description="Requested offset")
    backend: str = Field(..., description="Active data backend source (postgres / duckdb)")
    data: List[StockSnapshot] = Field(..., description="List of stock snapshot items")


class SignalItem(BaseModel):
    """Technical crossover signal record."""

    symbol: str
    date: datetime.date
    close_price: float
    ma_7d: Optional[float] = None
    ma_20d: Optional[float] = None
    signal: str


class SignalListResponse(BaseModel):
    """Response model for technical signals endpoint."""

    total: int
    backend: str
    data: List[SignalItem]


class HealthResponse(BaseModel):
    """API health status response model."""

    status: str = Field("healthy", description="API operational status")
    backend: str = Field(..., description="Active database query backend (postgres / duckdb)")
    timestamp: datetime.datetime = Field(default_factory=datetime.datetime.utcnow, description="Current UTC timestamp")
    version: str = Field("1.0.0", description="API version")
