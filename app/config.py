"""
Centralized configuration — all tunables in one place.
Defaults are sane for local development; override via environment variables.
"""

import os

# ── Server ──────────────────────────────────────────────────────────────
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8000"))

# ── Database ────────────────────────────────────────────────────────────
DATABASE_PATH = os.getenv("DATABASE_PATH", "requests.db")

# ── Work ────────────────────────────────────────────────────────────────
# Number of SHA-256 iterations when the caller doesn't specify.
DEFAULT_ITERATIONS = int(os.getenv("DEFAULT_ITERATIONS", "5000"))

# ── Async Worker Pool ──────────────────────────────────────────────────
WORKER_COUNT = int(os.getenv("WORKER_COUNT", "10"))
QUEUE_MAX_SIZE = int(os.getenv("QUEUE_MAX_SIZE", "10000"))

# ── Callback Delivery ──────────────────────────────────────────────────
CALLBACK_TIMEOUT_SECONDS = int(os.getenv("CALLBACK_TIMEOUT_SECONDS", "10"))
CALLBACK_MAX_RETRIES = int(os.getenv("CALLBACK_MAX_RETRIES", "3"))
CALLBACK_HMAC_SECRET = os.getenv("CALLBACK_HMAC_SECRET", "change-me-in-production")

# ── Security ────────────────────────────────────────────────────────────
# In production, set to "true" to block callbacks to RFC-1918 / loopback.
BLOCK_PRIVATE_IPS = os.getenv("BLOCK_PRIVATE_IPS", "false").lower() == "true"
CALLBACK_ALLOWED_SCHEMES = {"http", "https"}

# ── Rate Limiting (sliding-window per IP) ───────────────────────────────
RATE_LIMIT_REQUESTS = int(os.getenv("RATE_LIMIT_REQUESTS", "5000"))
RATE_LIMIT_WINDOW_SECONDS = int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60"))
