"""
Persistence layer — async SQLite with WAL mode.

Design notes:
  • WAL journal mode allows concurrent readers while a write is in progress.
  • busy_timeout prevents "database is locked" errors under contention.
  • A module-level write lock serialises mutations so we never get
    SQLITE_BUSY from overlapping async writes.
  • Connection pooling is handled via a bounded asyncio.Queue.
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import List, Optional

import aiosqlite

from app.config import DATABASE_PATH

logger = logging.getLogger(__name__)

_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS requests (
    id                    TEXT PRIMARY KEY,
    mode                  TEXT    NOT NULL,
    status                TEXT    NOT NULL DEFAULT 'pending',
    input_data            TEXT    NOT NULL,
    iterations            INTEGER NOT NULL,
    result                TEXT,
    callback_url          TEXT,
    callback_attempts     INTEGER DEFAULT 0,
    callback_last_error   TEXT,
    created_at            TEXT    NOT NULL,
    processing_started_at TEXT,
    completed_at          TEXT,
    callback_sent_at      TEXT,
    duration_ms           REAL
);
"""

_CREATE_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_req_mode       ON requests(mode);",
    "CREATE INDEX IF NOT EXISTS idx_req_status     ON requests(status);",
    "CREATE INDEX IF NOT EXISTS idx_req_created_at ON requests(created_at DESC);",
]


# ── Connection Pool ─────────────────────────────────────────────────────

class DatabasePool:
    """
    Lightweight async connection pool for aiosqlite.

    Connections are pre-created during init() and recycled via an
    asyncio.Queue.  A single write-lock serialises all mutations.
    """

    def __init__(self, path: str = DATABASE_PATH, pool_size: int = 8):
        self._path = path
        self._pool_size = pool_size
        self._pool: asyncio.Queue[aiosqlite.Connection] = asyncio.Queue(
            maxsize=pool_size
        )
        self._write_lock = asyncio.Lock()

    async def init(self):
        """Create pool connections and ensure schema exists."""
        for _ in range(self._pool_size):
            conn = await self._make_connection()
            await self._pool.put(conn)

        # Run DDL once
        async with self.acquire() as db:
            await db.execute(_CREATE_TABLE)
            for idx_sql in _CREATE_INDEXES:
                await db.execute(idx_sql)
            await db.commit()

        logger.info(
            "Database pool initialised (%d connections, WAL mode)",
            self._pool_size,
        )

    async def _make_connection(self) -> aiosqlite.Connection:
        conn = await aiosqlite.connect(self._path)
        await conn.execute("PRAGMA journal_mode=WAL")
        await conn.execute("PRAGMA busy_timeout=5000")
        await conn.execute("PRAGMA synchronous=NORMAL")
        conn.row_factory = aiosqlite.Row
        return conn

    @asynccontextmanager
    async def acquire(self):
        """Borrow a connection from the pool (returns it automatically)."""
        conn = await self._pool.get()
        try:
            yield conn
        finally:
            await self._pool.put(conn)

    @asynccontextmanager
    async def acquire_write(self):
        """
        Borrow a connection *and* hold the write lock.
        Use this for any INSERT / UPDATE / DELETE.
        """
        async with self._write_lock:
            conn = await self._pool.get()
            try:
                yield conn
            finally:
                await self._pool.put(conn)

    async def close(self):
        while not self._pool.empty():
            conn = await self._pool.get()
            await conn.close()
        logger.info("Database pool closed")


# ── Singleton ───────────────────────────────────────────────────────────

pool: Optional[DatabasePool] = None


async def init_db():
    global pool
    pool = DatabasePool()
    await pool.init()


async def close_db():
    global pool
    if pool:
        await pool.close()
        pool = None


def _get_pool() -> DatabasePool:
    assert pool is not None, "Database not initialised — call init_db() first"
    return pool


# ── CRUD helpers ────────────────────────────────────────────────────────

async def create_request(
    request_id: str,
    mode: str,
    input_data: str,
    iterations: int,
    callback_url: Optional[str] = None,
):
    now = datetime.now(timezone.utc).isoformat()
    async with _get_pool().acquire_write() as db:
        await db.execute(
            """INSERT INTO requests
               (id, mode, status, input_data, iterations, callback_url, created_at)
               VALUES (?, ?, 'pending', ?, ?, ?, ?)""",
            (request_id, mode, input_data, iterations, callback_url, now),
        )
        await db.commit()


async def update_request_status(request_id: str, status: str, **kwargs):
    """
    Update the status (and any extra columns) for a request.

    Accepted keyword args map directly to column names.
    The special key ``result`` is JSON-serialised automatically.
    """
    sets = ["status = ?"]
    values = [status]
    for key, value in kwargs.items():
        if value is not None:
            sets.append(f"{key} = ?")
            values.append(json.dumps(value) if key == "result" else value)
    values.append(request_id)
    async with _get_pool().acquire_write() as db:
        await db.execute(
            f"UPDATE requests SET {', '.join(sets)} WHERE id = ?",
            values,
        )
        await db.commit()


async def get_request_by_id(request_id: str) -> Optional[dict]:
    async with _get_pool().acquire() as db:
        cur = await db.execute("SELECT * FROM requests WHERE id = ?", (request_id,))
        row = await cur.fetchone()
        return _row_to_dict(row) if row else None


async def get_requests(
    mode: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
) -> List[dict]:
    async with _get_pool().acquire() as db:
        if mode:
            cur = await db.execute(
                "SELECT * FROM requests WHERE mode = ? "
                "ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (mode, limit, offset),
            )
        else:
            cur = await db.execute(
                "SELECT * FROM requests ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (limit, offset),
            )
        return [_row_to_dict(r) for r in await cur.fetchall()]


async def count_requests() -> int:
    async with _get_pool().acquire() as db:
        cur = await db.execute("SELECT COUNT(*) FROM requests")
        row = await cur.fetchone()
        return row[0]


def _row_to_dict(row) -> dict:
    d = dict(row)
    # Deserialise the JSON result column
    if d.get("result") and isinstance(d["result"], str):
        try:
            d["result"] = json.loads(d["result"])
        except json.JSONDecodeError:
            pass
    return d
