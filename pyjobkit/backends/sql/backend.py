"""SQL backend implemented with SQLAlchemy async sessions."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
from time import perf_counter
from typing import Any, Awaitable, Callable, Iterable, List
from uuid import UUID, uuid4

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from sqlalchemy.exc import DBAPIError, IntegrityError

from .schema import JobTasks
from ...contracts import OptimisticLockError, QueueBackend
from ... import metrics

UTC = timezone.utc
logger = logging.getLogger(__name__)


class SQLBackend(QueueBackend):
    def __init__(
        self,
        engine: AsyncEngine,
        *,
        prefer_pg_skip_locked: bool = True,
        lease_ttl_s: int = 30,
    ) -> None:
        self.engine = engine
        self.prefer_pg_skip_locked = prefer_pg_skip_locked
        self.lease_ttl_s = lease_ttl_s
        self.sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        self._warned_about_skip_locked = False

    def __repr__(self) -> str:  # pragma: no cover - debugging helper
        return (
            "SQLBackend("
            f"engine={self.engine.url!s}, "
            f"prefer_pg_skip_locked={self.prefer_pg_skip_locked}, "
            f"lease_ttl_s={self.lease_ttl_s}"
            ")"
        )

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
        job_id = uuid4()
        now = datetime.now(UTC)
        values = dict(
            id=str(job_id),
            status="queued",
            created_at=now,
            scheduled_for=scheduled_for or now,
            max_attempts=max_attempts,
            priority=priority,
            kind=kind,
            payload=payload,
            idempotency_key=idempotency_key,
            timeout_s=timeout_s,
        )
        async with self.sessionmaker() as session:
            try:
                await session.execute(JobTasks.insert().values(**values))
                await session.commit()
            except IntegrityError:
                await session.rollback()
                if idempotency_key is None:
                    raise
                existing = await self._id_for_idempotency_key(session, idempotency_key)
                if existing is None:
                    raise
                return existing
        return job_id

    async def enqueue_many(self, jobs: Iterable[dict]) -> list[UUID]:
        """Insert several jobs in a single round trip.

        Each entry is a kwargs mapping accepted by :meth:`enqueue`.
        Every spec is validated up front (presence of ``kind``,
        no duplicate ``idempotency_key`` within the batch) so the
        method either inserts the whole batch atomically or raises
        before touching the database.         Cross-batch idempotency collisions return the existing job id
        (same contract as :meth:`enqueue`) rather than raising
        ``IntegrityError``.
        """

        specs = list(jobs)
        if not specs:
            return []

        # Validate up-front so we never half-build a row list.
        seen_keys: set[str] = set()
        for idx, spec in enumerate(specs):
            if "kind" not in spec or not spec["kind"]:
                raise ValueError(f"enqueue_many[{idx}]: 'kind' is required")
            key = spec.get("idempotency_key")
            if key is not None:
                if key in seen_keys:
                    raise ValueError(
                        f"enqueue_many: duplicate idempotency_key {key!r} in batch"
                    )
                seen_keys.add(key)

        now = datetime.now(UTC)
        ids: list[UUID] = []
        rows: list[dict] = []
        for spec in specs:
            job_id = uuid4()
            ids.append(job_id)
            rows.append(
                dict(
                    id=str(job_id),
                    status="queued",
                    created_at=now,
                    scheduled_for=spec.get("scheduled_for") or now,
                    max_attempts=spec.get("max_attempts", 3),
                    priority=spec.get("priority", 100),
                    kind=spec["kind"],
                    payload=spec.get("payload", {}),
                    idempotency_key=spec.get("idempotency_key"),
                    timeout_s=spec.get("timeout_s"),
                )
            )
        async with self.sessionmaker() as session:
            try:
                await session.execute(JobTasks.insert(), rows)
                await session.commit()
            except IntegrityError:
                await session.rollback()
                # Fall back to per-row insert so colliding keys resolve
                # to the existing id instead of aborting the batch.
                ids = []
                for spec in specs:
                    kwargs = dict(spec)
                    kwargs.setdefault("payload", {})
                    ids.append(await self.enqueue(**kwargs))
                return ids
        return ids

    async def _id_for_idempotency_key(
        self, session, idempotency_key: str
    ) -> UUID | None:
        row = (
            await session.execute(
                select(JobTasks.c.id).where(
                    JobTasks.c.idempotency_key == idempotency_key
                )
            )
        ).first()
        if row is None:
            return None
        value = row.id
        return UUID(value) if isinstance(value, str) else value

    async def get(self, job_id: UUID) -> dict:
        async with self.sessionmaker() as session:
            row = (
                await session.execute(select(JobTasks).where(JobTasks.c.id == str(job_id)))
            ).mappings().first()
            if not row:
                raise KeyError(job_id)
            return self._row_to_dict(row)

    async def cancel(self, job_id: UUID) -> None:
        async with self.sessionmaker() as session:
            await session.execute(
                update(JobTasks).where(JobTasks.c.id == str(job_id)).values(cancel_requested=True)
            )
            await session.execute(
                update(JobTasks)
                .where(JobTasks.c.id == str(job_id))
                .where(JobTasks.c.status.in_(["queued", "running"]))
                .values(
                    cancel_requested=True,
                    status="cancelled",
                    finished_at=datetime.now(UTC),
                    result={"error": "cancelled"},
                    lease_until=None,
                    leased_by=None,
                    version=JobTasks.c.version + 1,
                )
            )
            await session.commit()

    async def is_cancelled(self, job_id: UUID) -> bool:
        async with self.sessionmaker() as session:
            row = (
                await session.execute(
                    select(JobTasks.c.cancel_requested).where(JobTasks.c.id == str(job_id))
                )
            ).first()
            return bool(row and row.cancel_requested)

    async def claim_batch(
        self, worker_id: UUID, *, limit: int = 1
    ) -> List[QueueBackend.ClaimedJob]:
        if self.engine.dialect.name == "postgresql" and self.prefer_pg_skip_locked:
            rows = await self._claim_pg(worker_id, limit)
        else:
            if not getattr(self, "_warned_about_skip_locked", False):
                logger.warning(
                    "Running without SKIP LOCKED; concurrent workers may double-claim jobs"
                )
                self._warned_about_skip_locked = True
            rows = await self._claim_generic(worker_id, limit)
        return [self._row_to_dict(row) for row in rows]

    async def _claim_pg(self, worker_id: UUID, limit: int) -> Iterable[dict]:
        sql = text(
            """
            WITH picked AS (
                SELECT id FROM job_tasks
                WHERE status='queued' AND scheduled_for <= NOW()
                  AND (lease_until IS NULL OR lease_until <= NOW())
                ORDER BY priority ASC, created_at ASC
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            UPDATE job_tasks jt
               SET leased_by=:worker,
                   lease_until=NOW() + (:ttl * interval '1 second'),
                   version=jt.version+1
             FROM picked
            WHERE jt.id = picked.id
            RETURNING jt.*;
            """
        )
        async with self.sessionmaker() as session:
            rows = (
                await session.execute(
                    sql,
                    {"worker": str(worker_id), "ttl": self.lease_ttl_s, "limit": limit},
                )
            ).mappings().all()
            await session.commit()
            return rows

    async def _claim_generic(self, worker_id: UUID, limit: int) -> Iterable[dict]:
        picked: list[dict] = []
        async with self.sessionmaker() as session:
            for _ in range(limit):
                query = (
                    select(JobTasks)
                    .where(JobTasks.c.status == "queued")
                    .where(JobTasks.c.scheduled_for <= func.now())
                    .where(
                        (JobTasks.c.lease_until.is_(None))
                        | (JobTasks.c.lease_until <= func.now())
                    )
                    .order_by(JobTasks.c.priority.asc(), JobTasks.c.created_at.asc())
                    .limit(1)
                )
                row = (await session.execute(query)).mappings().first()
                if not row:
                    break
                job_id = row["id"]
                lease_until = datetime.now(UTC) + timedelta(seconds=self.lease_ttl_s)
                stmt = (
                    update(JobTasks)
                    .where(JobTasks.c.id == job_id)
                    .where(JobTasks.c.version == row["version"])
                    .values(
                        leased_by=str(worker_id),
                        lease_until=lease_until,
                        version=JobTasks.c.version + 1,
                    )
                )
                res = await session.execute(stmt)
                if res.rowcount:
                    await session.commit()
                    claimed = dict(row)
                    claimed["leased_by"] = str(worker_id)
                    claimed["lease_until"] = lease_until
                    claimed["version"] = (row["version"] or 0) + 1
                    picked.append(claimed)
                else:
                    await session.rollback()
            return picked

    async def mark_running(self, job_id: UUID, worker_id: UUID) -> None:
        async with self.sessionmaker() as session:
            await session.execute(
                update(JobTasks)
                .where(JobTasks.c.id == str(job_id))
                .where(JobTasks.c.leased_by == str(worker_id))
                .where(JobTasks.c.status.in_(["queued", "running"]))
                .values(
                    status="running",
                    started_at=datetime.now(UTC),
                    attempts=JobTasks.c.attempts + 1,
                )
            )
            await session.commit()

    async def extend_lease(
        self,
        job_id: UUID,
        worker_id: UUID,
        ttl_s: int,
        *,
        expected_version: int | None = None,
    ) -> None:
        start = perf_counter()

        async def _op() -> None:
            async with self.sessionmaker() as session:
                try:
                    stmt = (
                        update(JobTasks)
                        .where(JobTasks.c.id == str(job_id))
                        .where(JobTasks.c.leased_by == str(worker_id))
                    )
                    if expected_version is not None:
                        stmt = stmt.where(JobTasks.c.version == expected_version)
                    res = await session.execute(
                        stmt.values(lease_until=datetime.now(UTC) + timedelta(seconds=ttl_s))
                    )
                    if expected_version is not None and res.rowcount == 0:
                        raise OptimisticLockError(
                            f"extend_lease failed for {job_id} due to version mismatch"
                        )
                    await session.commit()
                except Exception:
                    await session.rollback()
                    raise

        try:
            await self._retry_with_backoff(_op)
        except OptimisticLockError:
            metrics.extend_lease_conflicts.inc()
            logger.warning(
                "Version mismatch on extend_lease for job %s by worker %s (expected_version=%s)",
                job_id,
                worker_id,
                expected_version,
            )
            raise
        finally:
            metrics.extend_lease_latency.observe(perf_counter() - start)
            metrics.lease_ttl_seconds.observe(ttl_s)

    async def succeed(
        self, job_id: UUID, result: dict, *, expected_version: int | None = None
    ) -> None:
        await self._finish(job_id, "success", result, expected_version=expected_version)

    async def fail(
        self, job_id: UUID, reason: dict, *, expected_version: int | None = None
    ) -> None:
        await self._finish(job_id, "failed", reason, expected_version=expected_version)

    async def timeout(
        self, job_id: UUID, *, expected_version: int | None = None
    ) -> None:
        await self._finish(
            job_id, "timeout", {"error": "timeout"}, expected_version=expected_version
        )

    async def retry(self, job_id: UUID, *, delay: float) -> None:
        retry_at = datetime.now(UTC) + timedelta(seconds=delay)
        async with self.sessionmaker() as session:
            await session.execute(
                update(JobTasks)
                .where(JobTasks.c.id == str(job_id))
                .where(JobTasks.c.status.in_(["queued", "running", "failed"]))
                .values(
                    status="queued",
                    scheduled_for=retry_at,
                    lease_until=None,
                    leased_by=None,
                    version=JobTasks.c.version + 1,
                )
            )
            await session.commit()

    async def reap_expired(self) -> int:
        now = datetime.now(UTC)
        async with self.sessionmaker() as session:
            expired_rows = (
                await session.execute(
                    select(
                        JobTasks.c.id,
                        JobTasks.c.version,
                        JobTasks.c.attempts,
                        JobTasks.c.max_attempts,
                        JobTasks.c.status,
                    )
                    .where(JobTasks.c.leased_by.is_not(None))
                    .where(JobTasks.c.lease_until.is_not(None))
                    .where(JobTasks.c.lease_until <= now)
                    .where(JobTasks.c.status.in_(["queued", "running"]))
                )
            ).mappings().all()

            updated = 0
            for row in expired_rows:
                attempts = int(row["attempts"] or 0)
                max_attempts = int(row["max_attempts"] or 3)
                # mark_running already counted a running attempt.
                counted = attempts if row["status"] == "running" else attempts + 1
                if counted >= max_attempts:
                    values = dict(
                        status="failed",
                        finished_at=now,
                        result={"error": "lease_expired"},
                        attempts=counted,
                        lease_until=None,
                        leased_by=None,
                        version=JobTasks.c.version + 1,
                    )
                else:
                    values = dict(
                        status="queued",
                        scheduled_for=now,
                        attempts=counted,
                        finished_at=None,
                        result=None,
                        lease_until=None,
                        leased_by=None,
                        version=JobTasks.c.version + 1,
                    )
                stmt = (
                    update(JobTasks)
                    .where(JobTasks.c.id == row["id"])
                    .where(JobTasks.c.version == row["version"])
                    .values(**values)
                )
                res = await session.execute(stmt)
                updated += res.rowcount
            await session.commit()
            return updated

    async def queue_depth(self) -> int:
        async with self.sessionmaker() as session:
            result = await session.execute(
                select(func.count()).select_from(
                    select(JobTasks.c.id)
                    .where(JobTasks.c.status == "queued")
                    .where(JobTasks.c.scheduled_for <= func.now())
                    .subquery()
                )
            )
            count = result.scalar()
            return int(count or 0)

    async def check_connection(self) -> None:
        async with self.engine.connect() as conn:
            await conn.execute(text("SELECT 1"))

    async def purge_finished(
        self,
        *,
        older_than: timedelta | None = None,
        statuses: tuple[str, ...] = ("success", "failed", "timeout", "cancelled"),
    ) -> int:
        """Delete terminal jobs older than ``older_than`` and return the count.

        ``older_than`` is matched against ``finished_at`` (falling back
        to ``created_at`` when a job has no recorded finish). When
        ``older_than`` is ``None`` every job whose ``status`` is in
        ``statuses`` is removed.
        """

        from sqlalchemy import delete, or_

        async with self.sessionmaker() as session:
            stmt = delete(JobTasks).where(JobTasks.c.status.in_(statuses))
            if older_than is not None:
                cutoff = datetime.now(UTC) - older_than
                stmt = stmt.where(
                    or_(
                        JobTasks.c.finished_at <= cutoff,
                        (JobTasks.c.finished_at.is_(None))
                        & (JobTasks.c.created_at <= cutoff),
                    )
                )
            result = await session.execute(stmt)
            await session.commit()
            return int(result.rowcount or 0)

    async def _finish(
        self, job_id: UUID, status: str, result: dict, *, expected_version: int | None
    ) -> None:
        async def _op() -> None:
            async with self.sessionmaker() as session:
                try:
                    stmt = (
                        update(JobTasks)
                        .where(JobTasks.c.id == str(job_id))
                        .where(JobTasks.c.status.in_(["queued", "running"]))
                    )
                    if expected_version is not None:
                        stmt = stmt.where(JobTasks.c.version == expected_version)
                    res = await session.execute(
                        stmt.values(
                            status=status,
                            finished_at=datetime.now(UTC),
                            result=result,
                            lease_until=None,
                            leased_by=None,
                            version=JobTasks.c.version + 1,
                        )
                    )
                    if expected_version is not None and res.rowcount == 0:
                        raise OptimisticLockError(
                            f"finish failed for {job_id} due to version mismatch"
                        )
                    await session.commit()
                except Exception:
                    await session.rollback()
                    raise

        try:
            await self._retry_with_backoff(_op)
        except OptimisticLockError:
            logger.warning(
                "Version mismatch on finish for job %s (expected_version=%s)",
                job_id,
                expected_version,
            )
            raise

    async def _retry_with_backoff(
        self,
        func: Callable[[], Awaitable[Any]],
        *,
        attempts: int = 3,
        base_delay: float = 0.1,
        max_delay: float = 2.0,
    ) -> Any:
        delay = base_delay
        last_exc: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                return await func()
            except (DBAPIError, ConnectionError) as exc:
                last_exc = exc
                if attempt == attempts:
                    raise
                logger.warning(
                    "Transient backend error on attempt %s/%s; retrying in %.2fs",
                    attempt,
                    attempts,
                    delay,
                    exc_info=exc,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, max_delay)
        if last_exc:
            raise last_exc

    @staticmethod
    def _row_to_dict(row: Any) -> dict:
        data = dict(row)
        data["id"] = UUID(data["id"]) if isinstance(data["id"], str) else data["id"]
        return data
