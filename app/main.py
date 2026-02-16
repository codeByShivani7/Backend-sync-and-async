"""
FastAPI application — Sync vs Async (Callback) API.

Endpoints:
  POST /sync          – do work and return result inline
  POST /async         – accept work, ack immediately, deliver result via callback
  GET  /requests      – list recent requests (filterable by mode)
  GET  /requests/{id} – look up a single request
  GET  /healthz       – health / readiness probe
"""

import json
import logging
import time
import uuid
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.config import (
    BLOCK_PRIVATE_IPS,
    CALLBACK_ALLOWED_SCHEMES,
    DEFAULT_ITERATIONS,
    RATE_LIMIT_REQUESTS,
    RATE_LIMIT_WINDOW_SECONDS,
)
from app.database import (
    close_db,
    count_requests,
    create_request,
    get_request_by_id,
    get_requests,
    init_db,
    update_request_status,
)
from app.models import (
    AsyncAckResponse,
    AsyncRequest,
    HealthResponse,
    SyncRequest,
    SyncResponse,
)
from app.security import validate_callback_url
from app.work import compute_work_async
from app.worker import AsyncWorkerPool

# ── Logging ─────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)
logger = logging.getLogger(__name__)

# ── Application State ───────────────────────────────────────────────────

worker_pool = AsyncWorkerPool()
_start_time: float = 0.0


# ── Lifespan ────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _start_time
    _start_time = time.time()
    await init_db()
    await worker_pool.start()
    logger.info("Application started")
    yield
    await worker_pool.stop()
    await close_db()
    logger.info("Application stopped")


app = FastAPI(
    title="Sync vs Async API — Request-Storm Demo",
    description=(
        "Two endpoints that perform the same deterministic work in "
        "different interaction styles: synchronous (inline response) and "
        "asynchronous (callback-based)."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Rate Limiter (sliding window, per-IP) ───────────────────────────────

_rate_buckets = defaultdict(list)


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    """
    Simple sliding-window rate limiter.

    Exempt paths: /healthz, /docs, /openapi.json
    """
    if request.url.path in ("/healthz", "/docs", "/openapi.json", "/redoc"):
        return await call_next(request)

    client_ip = request.client.host if request.client else "unknown"
    now = time.time()
    window_start = now - RATE_LIMIT_WINDOW_SECONDS

    # Prune old timestamps
    bucket = _rate_buckets[client_ip]
    _rate_buckets[client_ip] = bucket = [
        t for t in bucket if t > window_start
    ]

    if len(bucket) >= RATE_LIMIT_REQUESTS:
        return JSONResponse(
            status_code=429,
            content={"detail": "Rate limit exceeded. Try again later."},
        )

    bucket.append(now)
    return await call_next(request)


# ── POST /sync ──────────────────────────────────────────────────────────

@app.post("/sync", response_model=SyncResponse)
async def sync_endpoint(payload: SyncRequest):
    """
    Perform the work synchronously and return the result inline.
    """
    request_id = str(uuid.uuid4())
    iterations = payload.iterations or DEFAULT_ITERATIONS

    await create_request(request_id, "sync", payload.data, iterations)

    now = datetime.now(timezone.utc).isoformat()
    await update_request_status(
        request_id, "processing", processing_started_at=now
    )

    import asyncio
    start = asyncio.get_event_loop().time()
    result = await compute_work_async(payload.data, iterations)
    elapsed_ms = (asyncio.get_event_loop().time() - start) * 1000

    now = datetime.now(timezone.utc).isoformat()
    await update_request_status(
        request_id, "completed",
        result=result,
        completed_at=now,
        duration_ms=round(elapsed_ms, 2),
    )

    return SyncResponse(
        request_id=request_id,
        status="completed",
        result=result,
        duration_ms=round(elapsed_ms, 2),
    )


# ── POST /async ─────────────────────────────────────────────────────────

@app.post("/async", response_model=AsyncAckResponse, status_code=202)
async def async_endpoint(payload: AsyncRequest):
    """
    Accept work, return an acknowledgement immediately, and deliver
    the result to **callback_url** when ready.
    """
    # Validate callback URL
    ok, reason = validate_callback_url(
        payload.callback_url,
        allowed_schemes=CALLBACK_ALLOWED_SCHEMES,
        block_private=BLOCK_PRIVATE_IPS,
    )
    if not ok:
        raise HTTPException(status_code=400, detail=f"Invalid callback URL: {reason}")

    request_id = str(uuid.uuid4())
    iterations = payload.iterations or DEFAULT_ITERATIONS

    await create_request(
        request_id, "async", payload.data, iterations,
        callback_url=payload.callback_url,
    )

    enqueued = worker_pool.enqueue(
        request_id, payload.data, iterations, payload.callback_url
    )
    if not enqueued:
        await update_request_status(
            request_id, "callback_failed",
            callback_last_error="Queue full — server overloaded",
        )
        raise HTTPException(
            status_code=503,
            detail="Server is overloaded. Please retry later.",
        )

    return AsyncAckResponse(
        request_id=request_id,
        status="pending",
        message="Request accepted. Result will be delivered to your callback URL.",
    )


# ── GET /requests ───────────────────────────────────────────────────────

@app.get("/requests")
async def list_requests(
    mode: Optional[str] = Query(
        None, pattern="^(sync|async)$",
        description="Filter by mode",
    ),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """
    List recent requests, optionally filtered by mode (sync|async).
    """
    records = await get_requests(mode=mode, limit=limit, offset=offset)
    return {
        "requests": records,
        "count": len(records),
        "limit": limit,
        "offset": offset,
    }


# ── GET /requests/{id} ─────────────────────────────────────────────────

@app.get("/requests/{request_id}")
async def get_single_request(request_id: str):
    """
    Retrieve full details for a single request (sync or async),
    including callback delivery status for async requests.
    """
    record = await get_request_by_id(request_id)
    if not record:
        raise HTTPException(status_code=404, detail="Request not found")
    return record


# ── GET /healthz ────────────────────────────────────────────────────────

@app.get("/healthz", response_model=HealthResponse)
async def health_check():
    total = await count_requests()
    return HealthResponse(
        status="healthy",
        queue_size=worker_pool.queue_size,
        total_requests=total,
        uptime_seconds=round(time.time() - _start_time, 2),
    )
