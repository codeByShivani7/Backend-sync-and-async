#!/usr/bin/env python3
"""
Minimal callback receiver for testing the async flow.

Run this on a separate port so POST /async has somewhere to deliver
results.  It logs every incoming callback and stores them in memory
for easy inspection.

Usage:
    python callback_server.py          # defaults to port 9000
    python callback_server.py --port 9001
"""

import argparse
import hmac
import json
import logging
import time
from collections import defaultdict
from datetime import datetime, timezone

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
)
logger = logging.getLogger("callback_server")

app = FastAPI(title="Callback Receiver (test helper)")

# ── In-memory store ─────────────────────────────────────────────────────

callbacks_received: list[dict] = []
_lock = None  # will be set in startup


@app.on_event("startup")
async def _startup():
    global _lock
    import asyncio
    _lock = asyncio.Lock()


@app.post("/callback")
async def receive_callback(request: Request):
    """
    Accept a callback from the async API.

    Logs the payload and stores it for later retrieval via
    GET /callbacks.
    """
    body = await request.body()
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return JSONResponse(status_code=400, content={"detail": "Invalid JSON"})

    entry = {
        "received_at": datetime.now(timezone.utc).isoformat(),
        "request_id": payload.get("request_id"),
        "status": payload.get("status"),
        "signature": request.headers.get("X-Callback-Signature", ""),
        "result_hash": (payload.get("result") or {}).get("result_hash", ""),
    }

    async with _lock:
        callbacks_received.append(entry)

    logger.info(
        "Callback received  request_id=%s  status=%s",
        entry["request_id"], entry["status"],
    )
    return {"status": "ok"}


@app.get("/callbacks")
async def list_callbacks(limit: int = 100):
    """Return the most recent callbacks received."""
    async with _lock:
        recent = callbacks_received[-limit:]
    return {
        "total": len(callbacks_received),
        "callbacks": recent,
    }


@app.get("/callbacks/count")
async def callback_count():
    return {"count": len(callbacks_received)}


@app.delete("/callbacks")
async def clear_callbacks():
    """Reset the store (useful between load-test runs)."""
    async with _lock:
        callbacks_received.clear()
    return {"status": "cleared"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Callback receiver server")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--host", type=str, default="0.0.0.0")
    args = parser.parse_args()

    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
