"""
Async task worker pool.

An asyncio.Queue with a bounded size provides natural back-pressure:
when the queue is full, POST /async returns 503 immediately rather
than silently buffering until memory runs out.

N worker coroutines drain the queue.  Each worker:
  1. Marks the request as "processing"
  2. Runs the CPU work in a thread-pool executor
  3. Records the result
  4. Delivers the callback (with retries)
"""

import asyncio
import logging
from datetime import datetime, timezone

from app.callback import deliver_callback
from app.config import QUEUE_MAX_SIZE, WORKER_COUNT
from app.database import update_request_status
from app.work import compute_work_async

logger = logging.getLogger(__name__)


class AsyncWorkerPool:
    def __init__(
        self,
        worker_count: int = WORKER_COUNT,
        queue_max_size: int = QUEUE_MAX_SIZE,
    ):
        self._worker_count = worker_count
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=queue_max_size)
        self._tasks = []
        self._running = False

    # ── Lifecycle ───────────────────────────────────────────────────

    async def start(self):
        self._running = True
        for i in range(self._worker_count):
            t = asyncio.create_task(self._worker_loop(i), name=f"worker-{i}")
            self._tasks.append(t)
        logger.info("Started %d async workers (queue capacity %d)",
                     self._worker_count, self.queue.maxsize)

    async def stop(self):
        """Graceful shutdown: drain the queue, then stop workers."""
        self._running = False
        for _ in self._tasks:
            await self.queue.put(None)  # sentinel
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("All workers stopped")

    # ── Public API ──────────────────────────────────────────────────

    def enqueue(
        self,
        request_id: str,
        data: str,
        iterations: int,
        callback_url: str,
    ) -> bool:
        """
        Add a task to the queue.  Returns False if the queue is full
        (back-pressure signal to the caller).
        """
        try:
            self.queue.put_nowait({
                "request_id": request_id,
                "data": data,
                "iterations": iterations,
                "callback_url": callback_url,
            })
            return True
        except asyncio.QueueFull:
            return False

    @property
    def queue_size(self) -> int:
        return self.queue.qsize()

    # ── Internal ────────────────────────────────────────────────────

    async def _worker_loop(self, worker_id: int):
        logger.debug("Worker %d started", worker_id)
        while True:
            try:
                task = await self.queue.get()
                if task is None:
                    break  # shutdown sentinel
                await self._process(task)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Worker %d unhandled error", worker_id)
            finally:
                self.queue.task_done()
        logger.debug("Worker %d stopped", worker_id)

    async def _process(self, task: dict):
        rid = task["request_id"]
        try:
            now = datetime.now(timezone.utc).isoformat()
            await update_request_status(
                rid, "processing", processing_started_at=now
            )

            start = asyncio.get_event_loop().time()
            result = await compute_work_async(task["data"], task["iterations"])
            elapsed_ms = (asyncio.get_event_loop().time() - start) * 1000

            now = datetime.now(timezone.utc).isoformat()
            await update_request_status(
                rid, "completed",
                result=result,
                completed_at=now,
                duration_ms=round(elapsed_ms, 2),
            )

            await deliver_callback(
                callback_url=task["callback_url"],
                request_id=rid,
                result=result,
                update_status_fn=update_request_status,
            )
        except Exception:
            logger.exception("Failed to process task %s", rid)
            try:
                await update_request_status(
                    rid, "callback_failed",
                    callback_last_error="Internal processing error",
                )
            except Exception:
                logger.exception("Failed to update status for %s", rid)
