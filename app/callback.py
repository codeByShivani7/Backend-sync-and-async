"""
Callback delivery with exponential back-off and retry.

Design decisions:
  • Retries use exponential back-off (1 s → 2 s → 4 s) so we don't
    hammer a struggling receiver.
  • We never follow redirects — a malicious callback_url could redirect
    to an internal service.
  • Each attempt is recorded in the DB so the full delivery history
    is traceable via GET /requests/{id}.
  • Timeout per attempt is configurable (default 10 s).
"""

import asyncio
import json
import logging
from datetime import datetime, timezone

import httpx

from app.config import (
    CALLBACK_HMAC_SECRET,
    CALLBACK_MAX_RETRIES,
    CALLBACK_TIMEOUT_SECONDS,
)
from app.security import generate_hmac_signature

logger = logging.getLogger(__name__)

# Type alias for Python 3.9 compat
from typing import Optional


async def deliver_callback(
    callback_url: str,
    request_id: str,
    result: dict,
    update_status_fn,
) -> bool:
    """
    POST the *result* to *callback_url* with retries.

    Returns True on success, False after all retries are exhausted.
    """
    payload = json.dumps(
        {
            "request_id": request_id,
            "status": "completed",
            "result": result,
            "completed_at": datetime.now(timezone.utc).isoformat(),
        },
        separators=(",", ":"),
    )

    signature = generate_hmac_signature(payload, CALLBACK_HMAC_SECRET)

    headers = {
        "Content-Type": "application/json",
        "X-Request-Id": request_id,
        "X-Callback-Signature": signature,
        "User-Agent": "Consuma-Async-Callback/1.0",
    }

    last_error: Optional[str] = None

    for attempt in range(1, CALLBACK_MAX_RETRIES + 1):
        try:
            await update_status_fn(
                request_id,
                "callback_sending",
                callback_attempts=attempt,
            )

            async with httpx.AsyncClient() as client:
                resp = await client.post(
                    callback_url,
                    content=payload,
                    headers=headers,
                    timeout=CALLBACK_TIMEOUT_SECONDS,
                    follow_redirects=False,
                )

            if 200 <= resp.status_code < 300:
                now = datetime.now(timezone.utc).isoformat()
                await update_status_fn(
                    request_id,
                    "callback_sent",
                    callback_sent_at=now,
                    callback_attempts=attempt,
                )
                logger.info(
                    "Callback delivered for %s (attempt %d)", request_id, attempt
                )
                return True

            last_error = f"HTTP {resp.status_code}: {resp.text[:200]}"
            logger.warning(
                "Callback HTTP error for %s attempt %d: %s",
                request_id, attempt, last_error,
            )

        except httpx.TimeoutException:
            last_error = f"Timeout after {CALLBACK_TIMEOUT_SECONDS}s"
            logger.warning(
                "Callback timeout for %s attempt %d", request_id, attempt
            )
        except httpx.ConnectError as exc:
            last_error = f"Connection error: {str(exc)[:200]}"
            logger.warning(
                "Callback connect error for %s attempt %d", request_id, attempt
            )
        except Exception as exc:
            last_error = f"Unexpected: {str(exc)[:200]}"
            logger.error(
                "Callback unexpected error for %s attempt %d: %s",
                request_id, attempt, exc, exc_info=True,
            )

        # Exponential back-off before the next attempt
        if attempt < CALLBACK_MAX_RETRIES:
            backoff = 2 ** (attempt - 1)
            await asyncio.sleep(backoff)

    # All attempts exhausted
    await update_status_fn(
        request_id,
        "callback_failed",
        callback_last_error=last_error,
        callback_attempts=CALLBACK_MAX_RETRIES,
    )
    logger.error(
        "Callback delivery failed for %s after %d attempts",
        request_id, CALLBACK_MAX_RETRIES,
    )
    return False
