"""
Pydantic schemas for request / response validation.
"""

from typing import Optional
from pydantic import BaseModel, Field


# ── Incoming Payloads ───────────────────────────────────────────────────

class SyncRequest(BaseModel):
    data: str = Field(
        ..., min_length=1, max_length=10_000,
        description="Arbitrary string to hash",
    )
    iterations: Optional[int] = Field(
        None, ge=1, le=100_000,
        description="Number of SHA-256 rounds (default from server config)",
    )


class AsyncRequest(BaseModel):
    data: str = Field(
        ..., min_length=1, max_length=10_000,
        description="Arbitrary string to hash",
    )
    iterations: Optional[int] = Field(
        None, ge=1, le=100_000,
        description="Number of SHA-256 rounds (default from server config)",
    )
    callback_url: str = Field(
        ..., min_length=1, max_length=2048,
        description="URL that will receive the result via POST",
    )


# ── Response Schemas ────────────────────────────────────────────────────

class SyncResponse(BaseModel):
    request_id: str
    status: str
    result: dict
    duration_ms: float


class AsyncAckResponse(BaseModel):
    request_id: str
    status: str
    message: str


class HealthResponse(BaseModel):
    status: str
    queue_size: int
    total_requests: int
    uptime_seconds: float


class ErrorResponse(BaseModel):
    detail: str
