"""Extra coverage for the SQL backend: retry/reap/purge/cancel/generic claim."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from pyjobkit.backends.sql import SQLBackend
from pyjobkit.backends.sql.schema import metadata


@pytest.fixture
async def backend(tmp_path):
    db_path = tmp_path / "pyjobkit.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)
    yield SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=5)
    await engine.dispose()


def _run(coro):
    return asyncio.run(coro)


def test_generic_claim_warns_once_and_claims(tmp_path, caplog):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'x.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=5)
        from uuid import uuid4

        # SQLite's CURRENT_TIMESTAMP is second-granular, so backdating
        # the schedule keeps the generic-claim path deterministic.
        await backend.enqueue(
            kind="echo",
            payload={},
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        import logging

        with caplog.at_level(logging.WARNING, logger="pyjobkit.backends.sql.backend"):
            claimed = await backend.claim_batch(uuid4(), limit=1)
        assert len(claimed) == 1
        assert any("SKIP LOCKED" in r.message for r in caplog.records)
        # Subsequent claim does NOT re-warn.
        caplog.clear()
        await backend.claim_batch(uuid4(), limit=1)
        assert not [r for r in caplog.records if "SKIP LOCKED" in r.message]
        await engine.dispose()

    _run(_go())


def test_is_cancelled_reflects_flag(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'c.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        jid = await backend.enqueue(kind="echo", payload={})
        assert await backend.is_cancelled(jid) is False
        await backend.cancel(jid)
        assert await backend.is_cancelled(jid) is True
        await engine.dispose()

    _run(_go())


def test_retry_resets_scheduled_for_and_status(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'r.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        jid = await backend.enqueue(kind="echo", payload={})
        await backend.fail(jid, {"error": "boom"})
        await backend.retry(jid, delay=2.0)
        rec = await backend.get(jid)
        assert rec["status"] == "queued"
        # SQLite returns naive datetimes; compare against a naive baseline.
        sched = rec["scheduled_for"]
        if sched.tzinfo is not None:
            sched = sched.astimezone(timezone.utc).replace(tzinfo=None)
        assert sched >= datetime.utcnow() - timedelta(seconds=5)
        await engine.dispose()

    _run(_go())


def test_retry_from_running_releases_lease(tmp_path):
    """Worker retries while status is still running; SQL must honour that."""

    async def _go():
        from uuid import uuid4

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'rr.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=30)
        jid = await backend.enqueue(
            kind="echo",
            payload={},
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        worker = uuid4()
        claimed = await backend.claim_batch(worker, limit=1)
        assert claimed
        await backend.mark_running(jid, worker)
        await backend.retry(jid, delay=0)
        rec = await backend.get(jid)
        assert rec["status"] == "queued"
        assert rec["leased_by"] is None
        assert rec["lease_until"] is None
        await engine.dispose()

    _run(_go())


def test_retry_from_queued_clears_lease_for_kind_filter(tmp_path):
    async def _go():
        from uuid import uuid4

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'rq.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=30)
        jid = await backend.enqueue(
            kind="echo",
            payload={},
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        await backend.claim_batch(uuid4(), limit=1)
        await backend.retry(jid, delay=0)
        rec = await backend.get(jid)
        assert rec["status"] == "queued"
        assert rec["leased_by"] is None
        await engine.dispose()

    _run(_go())


def test_retry_does_not_revive_terminal_jobs(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'rt.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        jid = await backend.enqueue(kind="echo", payload={})
        await backend.succeed(jid, {"ok": True})
        await backend.retry(jid, delay=0)
        rec = await backend.get(jid)
        assert rec["status"] == "success"
        await engine.dispose()

    _run(_go())


def test_reap_expired_finalises_orphaned_leases(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'reap.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=1)
        from uuid import uuid4

        jid = await backend.enqueue(
            kind="echo",
            payload={},
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        await backend.claim_batch(uuid4(), limit=1)
        # Backdate the lease so reap_expired finds it.
        from sqlalchemy import update
        from pyjobkit.backends.sql.schema import JobTasks

        async with backend.sessionmaker() as session:
            await session.execute(
                update(JobTasks)
                .where(JobTasks.c.id == str(jid))
                .values(lease_until=datetime.now(timezone.utc) - timedelta(seconds=10))
            )
            await session.commit()
        n = await backend.reap_expired()
        assert n == 1
        rec = await backend.get(jid)
        assert rec["status"] == "queued"
        assert rec["leased_by"] is None
        await engine.dispose()

    _run(_go())


def test_reap_expired_fails_when_attempts_exhausted(tmp_path):
    async def _go():
        from uuid import uuid4
        from sqlalchemy import update
        from pyjobkit.backends.sql.schema import JobTasks

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'reap2.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=1)
        jid = await backend.enqueue(
            kind="echo",
            payload={},
            max_attempts=1,
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        await backend.claim_batch(uuid4(), limit=1)
        async with backend.sessionmaker() as session:
            await session.execute(
                update(JobTasks)
                .where(JobTasks.c.id == str(jid))
                .values(lease_until=datetime.now(timezone.utc) - timedelta(seconds=10))
            )
            await session.commit()
        assert await backend.reap_expired() == 1
        rec = await backend.get(jid)
        assert rec["status"] == "failed"
        assert rec["result"] == {"error": "lease_expired"}
        await engine.dispose()

    _run(_go())


def test_queue_depth_counts_only_queued_and_due(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'q.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        await backend.enqueue(
            kind="echo",
            payload={},
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        # Future-scheduled job should NOT count.
        future = datetime.now(timezone.utc) + timedelta(hours=1)
        await backend.enqueue(kind="echo", payload={}, scheduled_for=future)
        depth = await backend.queue_depth()
        assert depth == 1
        await engine.dispose()

    _run(_go())


def test_check_connection_pings(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'p.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        await backend.check_connection()
        await engine.dispose()

    _run(_go())


def test_purge_finished_with_and_without_cutoff(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'pf.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        a = await backend.enqueue(kind="echo", payload={})
        await backend.succeed(a, {"ok": True})
        b = await backend.enqueue(kind="echo", payload={})
        await backend.fail(b, {"error": "x"})

        # cutoff far in the past: nothing matches.
        removed = await backend.purge_finished(older_than=timedelta(days=30))
        assert removed == 0

        # No cutoff: drops every terminal row.
        removed = await backend.purge_finished()
        assert removed == 2
        await engine.dispose()

    _run(_go())


def test_finish_optimistic_lock_mismatch(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'ol.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        from pyjobkit.contracts import OptimisticLockError

        jid = await backend.enqueue(kind="echo", payload={})
        with pytest.raises(OptimisticLockError):
            await backend.succeed(jid, {"ok": True}, expected_version=99)
        await engine.dispose()

    _run(_go())


def test_enqueue_many_bulk_insert(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'b.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        backdated = datetime.now(timezone.utc) - timedelta(seconds=2)
        ids = await backend.enqueue_many(
            [
                {"kind": "echo", "payload": {"x": 1}, "scheduled_for": backdated},
                {
                    "kind": "echo",
                    "payload": {"x": 2},
                    "priority": 50,
                    "scheduled_for": backdated,
                },
                {
                    "kind": "echo",
                    "payload": {"x": 3},
                    "idempotency_key": "k1",
                    "scheduled_for": backdated,
                },
            ]
        )
        assert len(ids) == 3
        assert await backend.queue_depth() == 3
        with pytest.raises(ValueError):
            await backend.enqueue_many([{"payload": {}}])  # missing kind
        # Empty batch returns empty list (no-op).
        assert await backend.enqueue_many([]) == []
        await engine.dispose()

    _run(_go())


def test_sql_enqueue_returns_existing_id_for_idempotency_key(tmp_path):
    async def _go():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'idemp.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)
        first = await backend.enqueue(
            kind="echo", payload={"n": 1}, idempotency_key="same"
        )
        second = await backend.enqueue(
            kind="echo", payload={"n": 2}, idempotency_key="same"
        )
        assert first == second
        rec = await backend.get(first)
        assert rec["payload"] == {"n": 1}
        # Cross-batch enqueue_many must also collapse to the existing id.
        many = await backend.enqueue_many(
            [{"kind": "echo", "payload": {"n": 3}, "idempotency_key": "same"}]
        )
        assert many == [first]
        await engine.dispose()

    _run(_go())


def test_retry_with_backoff_eventually_raises(tmp_path):
    async def _go():
        from sqlalchemy.exc import DBAPIError

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'rb.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)

        attempts = {"n": 0}

        async def always_fails():
            attempts["n"] += 1
            raise DBAPIError("statement", {}, Exception("boom"))

        with pytest.raises(DBAPIError):
            await backend._retry_with_backoff(always_fails, attempts=3, base_delay=0.001)
        assert attempts["n"] == 3
        await engine.dispose()

    _run(_go())


def test_retry_with_backoff_retries_then_succeeds(tmp_path):
    async def _go():
        from sqlalchemy.exc import DBAPIError

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'rb2.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False)

        calls = {"n": 0}

        async def flaky():
            calls["n"] += 1
            if calls["n"] < 2:
                raise DBAPIError("statement", {}, Exception("transient"))
            return "ok"

        result = await backend._retry_with_backoff(
            flaky, attempts=3, base_delay=0.001
        )
        assert result == "ok"
        assert calls["n"] == 2
        await engine.dispose()

    _run(_go())


def test_worker_retry_after_exception_on_sql(tmp_path):
    """Exception path must requeue on SQL, not leave the job running."""

    async def _go():
        from pyjobkit import Engine, Worker
        from pyjobkit.contracts import Executor

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'wr.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=30)

        class _Boom(Executor):
            kind = "boom"

            async def run(self, *, job_id, payload, ctx):
                raise RuntimeError("transient")

        kit = Engine(backend=backend, executors=[_Boom()])
        jid = await kit.enqueue(
            kind="boom",
            payload={},
            max_attempts=3,
            retry_policy="fixed:60",
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        worker = Worker(kit, poll_interval=0.01, retry_policy="fixed:60")
        await asyncio.wait_for(worker.run(once=True), timeout=5)
        rec = await backend.get(jid)
        assert rec["status"] == "queued", rec
        assert rec["leased_by"] is None
        await engine.dispose()

    _run(_go())


def test_worker_succeeds_on_sql_with_claimed_version(tmp_path):
    async def _go():
        from pyjobkit import Engine, Worker
        from pyjobkit.contracts import Executor

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'ws.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        backend = SQLBackend(engine, prefer_pg_skip_locked=False, lease_ttl_s=30)

        class _Ok(Executor):
            kind = "ok"

            async def run(self, *, job_id, payload, ctx):
                return {"ok": True}

        kit = Engine(backend=backend, executors=[_Ok()])
        jid = await kit.enqueue(
            kind="ok",
            payload={},
            scheduled_for=datetime.now(timezone.utc) - timedelta(seconds=2),
        )
        worker = Worker(kit, poll_interval=0.01)
        await asyncio.wait_for(worker.run(once=True), timeout=5)
        rec = await backend.get(jid)
        assert rec["status"] == "success", rec
        assert rec["result"] == {"ok": True}
        await engine.dispose()

    _run(_go())
