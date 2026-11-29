"""HTTP executor built on httpx.AsyncClient."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Iterable
from urllib.parse import urlparse
from uuid import UUID

import httpx

from ..contracts import ExecContext, Executor

logger = logging.getLogger(__name__)


class HttpExecutor(Executor):
    kind = "http"

    def __init__(self, *, allowed_hosts: Iterable[str] | None = None) -> None:
        self._allowed_hosts = (
            frozenset(h.lower() for h in allowed_hosts) if allowed_hosts is not None else None
        )
        self._warned_unrestricted = False

    def _check_url(self, url: str) -> None:
        host = (urlparse(url).hostname or "").lower()
        if self._allowed_hosts is None:
            if not self._warned_unrestricted:
                logger.warning(
                    "HttpExecutor running without allowed_hosts; "
                    "do not expose enqueue to untrusted callers."
                )
                self._warned_unrestricted = True
            return
        if host not in self._allowed_hosts:
            raise PermissionError(f"http host {host!r} is not in the allowlist")

    async def run(self, *, job_id: UUID, payload: dict, ctx: ExecContext) -> dict:
        method = payload.get("method", "GET").upper()
        url = payload["url"]
        self._check_url(url)
        timeout = payload.get("timeout", 30)
        retries = payload.get("retries", 0)
        backoff = payload.get("backoff", 0.5)
        data = payload.get("data")
        json_payload = payload.get("json")
        headers = payload.get("headers")
        async with httpx.AsyncClient(timeout=timeout) as client:
            attempt = 0
            while True:
                try:
                    started = time.perf_counter()
                    resp = await client.request(
                        method,
                        url,
                        data=data,
                        json=json_payload,
                        headers=headers,
                    )
                    duration = int((time.perf_counter() - started) * 1000)
                    await ctx.log(f"{method} {url} -> {resp.status_code} in {duration}ms")
                    body: object
                    if "application/json" in resp.headers.get("content-type", ""):
                        body = resp.json()
                    else:
                        body = resp.text
                    return {
                        "status": resp.status_code,
                        "headers": dict(resp.headers),
                        "body": body,
                        "duration_ms": duration,
                    }
                except asyncio.CancelledError:
                    # Propagate cancellation without retrying so that jobs stop promptly.
                    raise
                except Exception as exc:
                    if attempt >= retries:
                        await ctx.log(f"http executor failed: {exc}", stream="stderr")
                        raise
                    await ctx.log(f"attempt {attempt+1} failed: {exc}", stream="stderr")
                    await asyncio.sleep(backoff * (2**attempt))
                    attempt += 1
