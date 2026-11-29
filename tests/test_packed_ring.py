"""Optional C packed ring: in-process only. Redis / SQL are unchanged."""

from __future__ import annotations

import asyncio
from uuid import UUID

import pytest

from pyjobkit.engine import Engine
from pyjobkit.worker import Worker

pytest.importorskip("pyjobkit.native")

from pyjobkit.native.ring import JobRing, available  # noqa: E402
from pyjobkit.backends.ring import PackedRingBackend  # noqa: E402

if not available():
    pytest.skip("native job ring could not be compiled", allow_module_level=True)


def test_job_ring_produce_claim_qsize() -> None:
    ring = JobRing(cap=16, arena=256)
    off, plen = ring.intern(b"hello")
    assert ring.produce_n(3, kind=1, payload_off=off, payload_len=plen) == 3
    assert ring.qsize() == 3
    assert ring.claim(2) == 2
    assert ring.qsize() == 1
    slots = ring.claim_copy(8)
    assert len(slots) == 1
    assert slots[0].kind == 1
    assert ring.read_payload(slots[0].payload_off, slots[0].payload_len) == b"hello"
    assert ring.qsize() == 0
    assert ring.claim(4) == 0


def test_job_ring_rejects_non_power_of_two_cap() -> None:
    with pytest.raises(ValueError, match="power of two"):
        JobRing(cap=15, arena=64)


def test_packed_ring_backend_enqueue_claim_batch() -> None:
    backend = PackedRingBackend(cap=32, arena=1024)

    async def _run() -> None:
        jid = await backend.enqueue(kind="hash", payload={"n": 1})
        assert isinstance(jid, UUID)
        rows = await backend.claim_batch(UUID(int=9), limit=8)
        assert len(rows) == 1
        assert rows[0]["kind"] == "hash"
        assert rows[0]["payload"] == {"n": 1}
        assert await backend.queue_depth() == 0

    asyncio.run(_run())


def test_packed_ring_backend_add_jobs_claim_packed() -> None:
    backend = PackedRingBackend(cap=64, arena=1024)
    assert backend.add_jobs(10, kind="hash", payload={}) == 10
    assert backend.claim_packed(4) == 4
    assert backend.qsize() == 6
    assert backend.claim_packed(100) == 6
    assert backend.claim_packed(1) == 0


def test_worker_packed_run_n_on_ring() -> None:
    class _Exe:
        kind = "hash"

        def __init__(self) -> None:
            self.got = 0

        def run_n(self, n: int) -> None:
            self.got += n

        async def run(self, *, job_id, payload, ctx):
            return {}

    async def _run() -> None:
        backend = PackedRingBackend(cap=64, arena=1024)
        backend.add_jobs(7, kind="hash")
        exe = _Exe()
        engine = Engine(backend=backend, executors=[exe])  # type: ignore[arg-type]
        worker = Worker(
            engine,
            max_concurrency=1,
            batch=4,
            poll_interval=0.01,
            watch_leases=False,
            cancel_poll_s=0,
        )
        await asyncio.wait_for(worker.run(once=True), timeout=1)
        assert exe.got == 7
        assert backend.qsize() == 0

    asyncio.run(_run())


def test_worker_python_path_without_run_n() -> None:
    class _Exe:
        kind = "hash"

        def __init__(self) -> None:
            self.calls = 0

        async def run(self, *, job_id, payload, ctx):
            self.calls += 1
            return {"ok": True}

    async def _run() -> None:
        backend = PackedRingBackend(cap=64, arena=1024)
        await backend.enqueue(kind="hash", payload={"x": 2})
        await backend.enqueue(kind="hash", payload={"x": 2})
        exe = _Exe()
        engine = Engine(backend=backend, executors=[exe])  # type: ignore[arg-type]
        worker = Worker(
            engine,
            max_concurrency=2,
            batch=2,
            poll_interval=0.01,
            watch_leases=False,
            cancel_poll_s=0,
        )
        await asyncio.wait_for(worker.run(once=True), timeout=1)
        assert exe.calls == 2

    asyncio.run(_run())


def test_sql_and_redis_have_no_claim_packed() -> None:
    from pyjobkit.backends.memory import MemoryBackend
    from pyjobkit.backends.sql import SQLBackend

    assert not hasattr(MemoryBackend, "claim_packed")
    assert not hasattr(SQLBackend, "claim_packed")
    import pyjobkit.backends.redis as redis_mod

    assert not hasattr(redis_mod.RedisBackend, "claim_packed")
