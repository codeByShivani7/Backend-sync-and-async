"""
Shared "work" logic — used by both sync and async code paths.

The task: iterative SHA-256 hashing.
  Given a string `data` and an integer `iterations`, hash the data
  `iterations` times in sequence.  The result is fully deterministic
  and the cost scales linearly, which makes it easy to reason about
  under load.
"""

import asyncio
import hashlib
from functools import partial


def compute_work(data: str, iterations: int) -> dict:
    """
    Deterministic CPU-bound work.

    Returns a dict with the final hex digest and metadata so the
    caller (or callback receiver) can verify the result.
    """
    current = data.encode("utf-8")
    for _ in range(iterations):
        current = hashlib.sha256(current).digest()
    return {
        "input_data": data,
        "iterations": iterations,
        "result_hash": current.hex(),
        "algorithm": "sha256-iterated",
    }


async def compute_work_async(data: str, iterations: int) -> dict:
    """
    Run compute_work in the default thread-pool executor so we never
    block the event loop (the hashing is pure CPU work).
    """
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        None, partial(compute_work, data, iterations)
    )
