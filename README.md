# Sync API vs Async API (Callback) Under Request Storms

A Python backend demonstrating two interaction styles for the same deterministic work:

| Endpoint | Style | Behaviour |
|----------|-------|-----------|
| `POST /sync` | Synchronous | Request → Work → Response (inline) |
| `POST /async` | Async (callback) | Request → Ack (202) → Work → `POST callback_url` |

The system is built to survive **request storms**: high-volume bursts of traffic that stress queues, database writes, and callback delivery.

---

## Quick Start

### 1. Install dependencies

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Start the main API server

```bash
uvicorn app.main:app --reload --port 8000
```

### 3. Start the callback receiver (separate terminal)

```bash
python callback_server.py --port 9000
```

### 4. Try it manually

```bash
# Sync
curl -X POST http://localhost:8000/sync \
  -H "Content-Type: application/json" \
  -d '{"data": "hello", "iterations": 1000}'

# Async
curl -X POST http://localhost:8000/async \
  -H "Content-Type: application/json" \
  -d '{"data": "hello", "iterations": 1000, "callback_url": "http://localhost:9000/callback"}'

# List requests
curl "http://localhost:8000/requests?mode=async"

# Health
curl http://localhost:8000/healthz
```

### 5. Run the load generator

```bash
# Prereqs:
# - API server is running on :8000
# - callback_server.py is running on :9000 (required for async tests)
#
# Default: 100 requests to each endpoint, 20 concurrent
python load_generator.py

# Heavy load
python load_generator.py -n 500 -c 50

# Only sync
python load_generator.py -n 1000 -c 100 --mode sync

# Only async
python load_generator.py -n 300 -c 30 --mode async

# Custom iterations (lighter work → faster)
python load_generator.py -n 300 -c 30 --iterations 500
```

---

## API Reference

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/sync` | Perform work synchronously, return result inline |
| `POST` | `/async` | Accept work, return `202` ack, deliver result to `callback_url` |
| `GET` | `/requests?mode=sync\|async&limit=50&offset=0` | List recent requests |
| `GET` | `/requests/{id}` | Get full details for a single request |
| `GET` | `/healthz` | Health probe (queue size, uptime, total requests) |
| `GET` | `/docs` | Interactive Swagger UI |

---

## Key Design Decisions & Trade-offs

### 1. Shared work function
Both `/sync` and `/async` call the same `compute_work()` — iterative SHA-256 hashing. The async path wraps it in `run_in_executor` to avoid blocking the event loop. This guarantees identical results for identical inputs regardless of the delivery mode.

### 2. Bounded queue with back-pressure
The async worker pool uses `asyncio.Queue(maxsize=10000)`. When the queue is full, `/async` returns **503 Service Unavailable** instead of silently buffering until memory runs out. This is a deliberate choice: the client can retry with exponential back-off, and the system stays healthy.

### 3. Callback failure handling
- **3 retries** with **exponential back-off** (1s → 2s → 4s).
- Each attempt is recorded in the DB (`callback_attempts`, `callback_last_error`).
- Requests that exhaust retries land in `callback_failed` status — queryable via `GET /requests?mode=async`.
- No redirects are followed on the callback POST (SSRF mitigation).

### 4. SSRF protection
`validate_callback_url()` checks:
- Scheme must be `http` or `https`
- Hostname must be non-empty
- When `BLOCK_PRIVATE_IPS=true`: resolves the hostname and rejects private/loopback/reserved IPs

For local development, `BLOCK_PRIVATE_IPS` defaults to `false` (since the callback receiver runs on localhost).

### 5. HMAC signature on callbacks
Every callback POST includes an `X-Callback-Signature` header (HMAC-SHA256 of the body). The receiver can verify the payload hasn't been tampered with and that it came from this service. The secret is configurable via `CALLBACK_HMAC_SECRET`.

### 6. Database: SQLite with WAL mode
- **WAL mode** allows concurrent readers while writes proceed.
- A **write lock** (`asyncio.Lock`) serialises mutations to prevent `SQLITE_BUSY`.
- A **connection pool** (8 connections) avoids per-request connection overhead.
- `busy_timeout=5000ms` handles any residual contention gracefully.

Trade-off: SQLite is single-writer. For true horizontal scaling, swap in PostgreSQL. The pool abstraction makes this straightforward.

### 7. Rate limiting
A per-IP sliding-window rate limiter (default: 5000 req/60s) protects against abuse without interfering with normal load tests. All limits are configurable via environment variables.

### 8. CPU-bound work off the event loop
`compute_work_async()` runs the hashing in the default `ThreadPoolExecutor`, keeping the FastAPI event loop responsive for new requests even under heavy sync load.

### 9. Graceful shutdown
The worker pool sends sentinel `None` values through the queue on shutdown, allowing in-flight tasks to complete before the process exits.

---

## Configuration (Environment Variables)

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `8000` | Server port |
| `DATABASE_PATH` | `requests.db` | SQLite database file |
| `DEFAULT_ITERATIONS` | `5000` | SHA-256 rounds when not specified |
| `WORKER_COUNT` | `10` | Async worker coroutines |
| `QUEUE_MAX_SIZE` | `10000` | Max pending async tasks |
| `CALLBACK_TIMEOUT_SECONDS` | `10` | Per-attempt callback timeout |
| `CALLBACK_MAX_RETRIES` | `3` | Callback delivery attempts |
| `CALLBACK_HMAC_SECRET` | `change-me-in-production` | HMAC signing key |
| `BLOCK_PRIVATE_IPS` | `false` | Block callbacks to private IPs |
| `RATE_LIMIT_REQUESTS` | `5000` | Max requests per window per IP |
| `RATE_LIMIT_WINDOW_SECONDS` | `60` | Rate limit window |

---

## Gotchas & Edge Cases Addressed

1. **Database write contention** — SQLite is single-writer. The write lock + WAL + busy_timeout prevent crashes under concurrent writes.
2. **Event loop blocking** — CPU-bound hashing runs in a thread pool, not on the event loop.
3. **Unbounded queue growth** — Queue is bounded; overflow returns 503 (back-pressure).
4. **Callback to internal services (SSRF)** — URL validation + optional private IP blocking + no redirect following.
5. **Callback receiver down** — Retries with exponential back-off; final state is `callback_failed` (not silently lost).
6. **Payload tampering** — HMAC signature on every callback.
7. **Large payloads** — Input data capped at 10KB, iterations capped at 100K.
8. **Memory leak in rate limiter** — Old timestamps are pruned on every request.
9. **Graceful shutdown** — Workers drain the queue before exiting.
10. **Request traceability** — Every request has a UUID, full lifecycle timestamps, and status transitions persisted in the DB.

---

## Project Structure

```
├── app/
│   ├── main.py          # FastAPI app, endpoints, middleware
│   ├── config.py         # All tunables (env vars)
│   ├── models.py         # Pydantic request/response schemas
│   ├── database.py       # SQLite pool + CRUD operations
│   ├── work.py           # Shared deterministic work logic
│   ├── worker.py         # Async task queue + worker pool
│   ├── callback.py       # Callback delivery with retries
│   └── security.py       # HMAC signatures, URL validation
├── load_generator.py     # CLI load tester with latency stats
├── callback_server.py    # Test callback receiver
├── requirements.txt
└── README.md
```
