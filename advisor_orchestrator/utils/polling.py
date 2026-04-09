from __future__ import annotations

import asyncio
from typing import Awaitable, Callable


async def poll_until_complete(
    get_status: Callable[[str], Awaitable[str]],
    job_id: str,
    interval_seconds: int,
    max_attempts: int,
) -> str:
    attempts = 0
    while attempts < max_attempts:
        status = (await get_status(job_id)).upper()
        if status in {"SUCCESS", "SUCCEEDED", "OK", "COMPLETED"}:
            return status
        if status in {"ERROR", "FAILED", "FAILURE"}:
            raise RuntimeError(f"Job {job_id} failed with status={status}")
        await asyncio.sleep(interval_seconds)
        attempts += 1
    raise TimeoutError(f"Polling timeout for job_id={job_id}")
