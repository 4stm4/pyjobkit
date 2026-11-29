"""In-process packed job ring (optional native backend).

``SQLBackend`` / ``RedisBackend`` / ``MemoryBackend`` are unchanged.
This backend is opt-in: construct ``Engine(backend=PackedRingBackend())``.

It is a fire-and-forget ring, not a job store: claimed slots are gone,
``get`` raises, leases/retries are no-ops. Use it with
``watch_leases=False`` and either ``Executor.run`` (claim_batch) or
``Executor.run_n`` (Worker packed path).
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from uuid import UUID

from ..contracts import QueueBackend
from ..native.ring import JobRing, available as ring_available

_EMPTY: dict[str, Any] = {}


def available() -> bool:
    return ring_available()


class PackedRingBackend(QueueBackend):
    """``QueueBackend`` over the C packed ring (id, kind, payload pointer)."""

    def __init__(self, *, cap: int = 1 << 16, arena: int = 1 << 20) -> None:
        if not ring_available():
            raise RuntimeError(
                "packed job ring native library is not available. "
                "Compile it with: python -m pyjobkit.native"
            )
        self._ring = JobRing(cap=cap, arena=arena)
        self._kind_to_code: dict[str, int] = {}
        self._code_to_kind: dict[int, str] = {}
        self._payload_cache: dict[tuple[int, int], dict[str, Any]] = {}
        self._next_kind = 1

    @property
    def cap(self) -> int:
        return self._ring.cap

    def qsize(self) -> int:
        return self._ring.qsize()

    def claim_packed(self, limit: int) -> int:
        return self._ring.claim(limit)

    def add_jobs(
        self, n: int, *, kind: str = "default", payload: dict | None = None
    ) -> int:
        if n <= 0:
            return 0
        code = self._kind_code(kind)
        off, plen = self._intern_payload(payload or _EMPTY)
        return self._ring.produce_n(
            n, kind=code, payload_off=off, payload_len=plen
        )

    def _kind_code(self, kind: str) -> int:
        code = self._kind_to_code.get(kind)
        if code is not None:
            return code
        code = self._next_kind
        self._next_kind += 1
        self._kind_to_code[kind] = code
        self._code_to_kind[code] = kind
        return code

    def _intern_payload(self, payload: dict) -> tuple[int, int]:
        raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
        off, plen = self._ring.intern(raw)
        self._payload_cache[(off, plen)] = payload if payload else _EMPTY
        return off, plen

    def _payload_of(self, off: int, length: int) -> dict[str, Any]:
        cached = self._payload_cache.get((off, length))
        if cached is not None:
            return cached
        raw = self._ring.read_payload(off, length)
        if not raw:
            return _EMPTY
        parsed = json.loads(raw.decode())
        if not isinstance(parsed, dict):
            return _EMPTY
        self._payload_cache[(off, length)] = parsed
        return parsed

    def _row(self, slot_id: int, kind_code: int, payload: dict) -> dict:
        kind = self._code_to_kind.get(kind_code, "default")
        return {
            "id": UUID(int=slot_id),
            "kind": kind,
            "payload": payload,
            "timeout_s": None,
            "lease_until": None,
            "version": 1,
            "attempts": 0,
            "max_attempts": 3,
        }

    async def enqueue(
        self,
        *,
        kind: str,
        payload: dict,
        priority: int = 100,
        scheduled_for: datetime | None = None,
        max_attempts: int = 3,
        idempotency_key: str | None = None,
        timeout_s: int | None = None,
    ) -> UUID:
        del priority, scheduled_for, max_attempts, idempotency_key, timeout_s
        before = self._ring.peek_next_id()
        n = self.add_jobs(1, kind=kind, payload=payload)
        if n == 0:
            raise RuntimeError("packed job ring is full")
        return UUID(int=before)

    async def enqueue_many(self, jobs: list[dict]) -> list[UUID]:
        out: list[UUID] = []
        for spec in jobs:
            out.append(
                await self.enqueue(
                    kind=spec["kind"],
                    payload=spec.get("payload") or _EMPTY,
                    priority=spec.get("priority", 100),
                    scheduled_for=spec.get("scheduled_for"),
                    max_attempts=spec.get("max_attempts", 3),
                    idempotency_key=spec.get("idempotency_key"),
                    timeout_s=spec.get("timeout_s"),
                )
            )
        return out

    async def get(self, job_id: UUID) -> dict:
        raise KeyError(job_id)

    async def cancel(self, job_id: UUID) -> None:
        return None

    async def is_cancelled(self, job_id: UUID) -> bool:
        return False

    async def claim_batch(
        self, worker_id: UUID, *, limit: int = 1
    ) -> list[QueueBackend.ClaimedJob]:
        del worker_id
        slots = self._ring.claim_copy(limit)
        rows: list[QueueBackend.ClaimedJob] = []
        for slot in slots:
            rows.append(
                self._row(
                    slot.id,
                    slot.kind,
                    self._payload_of(slot.payload_off, slot.payload_len),
                )
            )
        return rows

    async def mark_running(self, job_id: UUID, worker_id: UUID) -> None:
        return None

    async def extend_lease(
        self,
        job_id: UUID,
        worker_id: UUID,
        ttl_s: int,
        *,
        expected_version: int | None = None,
    ) -> None:
        return None

    async def succeed(
        self,
        job_id: UUID,
        result: dict,
        *,
        expected_version: int | None = None,
    ) -> None:
        return None

    async def fail(
        self,
        job_id: UUID,
        reason: dict,
        *,
        expected_version: int | None = None,
    ) -> None:
        return None

    async def timeout(
        self, job_id: UUID, *, expected_version: int | None = None
    ) -> None:
        return None

    async def retry(self, job_id: UUID, *, delay: float) -> None:
        return None

    async def reap_expired(self) -> int:
        return 0

    async def queue_depth(self) -> int:
        return self._ring.qsize()

    async def check_connection(self) -> None:
        return None
