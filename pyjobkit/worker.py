"""Async worker implementation built on :mod:`asyncio` primitives.

The worker coordinates claiming jobs from a backend and executing them with a
bounded degree of concurrency. It provides cooperative shutdown hooks to allow
callers to signal termination and await graceful teardown via
:meth:`request_stop` and :meth:`wait_stopped`.
"""

from __future__ import annotations

import asyncio
import logging
import random
from asyncio import Task
from contextlib import suppress
from time import perf_counter
from typing import Any, Iterable
from uuid import UUID, uuid4

from typing import Awaitable, Callable

from .contracts import OptimisticLockError
from .engine import (
    CHAIN_PAYLOAD_KEY,
    Engine,
    SHADOW_PAYLOAD_KEY,
    TAGS_PAYLOAD_KEY,
)
from .tracing import (
    TRACE_CONTEXT_PAYLOAD_KEY,
    restore_trace_context,
    span as _trace_span,
)
from .ratelimit import RateLimitSpec, TokenBucket, parse_rate_limits
from .retry import (
    DEFAULT_RETRY_POLICY,
    RETRY_POLICY_PAYLOAD_KEY,
    RetryPolicy,
    parse_policy,
)
from .webhooks import WEBHOOK_PAYLOAD_KEY
from . import webhooks as _webhooks

LeaseLostCallback = Callable[[UUID, dict], Awaitable[None]]
HeartbeatCallback = Callable[[UUID], Awaitable[None]]

logger = logging.getLogger(__name__)


class LeaseLostError(RuntimeError):
    """Raised when a worker loses its lease for a job."""


class Worker:
    def __init__(
        self,
        engine: Engine,
        *,
        max_concurrency: int = 8,
        batch: int = 1,
        poll_interval: float = 0.5,
        lease_ttl: int = 30,
        queue_capacity: int | None = None,
        stop_timeout: float | None = 60,
        retry_policy: RetryPolicy | str | None = None,
        watchdog_interval_s: float | None = None,
        rate_limits: dict | None = None,
        on_lease_lost: LeaseLostCallback | None = None,
        kinds: Iterable[str] | None = None,
        tags: Iterable[str] | None = None,
        heartbeat_interval_s: float | None = None,
        on_heartbeat: HeartbeatCallback | None = None,
        watch_leases: bool = True,
        cancel_poll_s: float | None = None,
    ) -> None:
        self.engine = engine
        self.max_concurrency = max_concurrency
        self.batch = batch
        self.poll_interval = poll_interval
        self.lease_ttl = lease_ttl
        self.queue_capacity = queue_capacity
        self.stop_timeout = stop_timeout
        if watchdog_interval_s is not None and watchdog_interval_s <= 0:
            raise ValueError("watchdog_interval_s must be > 0")
        self.watchdog_interval_s = (
            float(watchdog_interval_s)
            if watchdog_interval_s is not None
            else float(lease_ttl)
        )
        if retry_policy is None:
            self.retry_policy: RetryPolicy = DEFAULT_RETRY_POLICY
        elif isinstance(retry_policy, RetryPolicy):
            self.retry_policy = retry_policy
        else:
            self.retry_policy = parse_policy(retry_policy)
        normalized_limits = parse_rate_limits(rate_limits)
        self.rate_limits: dict[str, RateLimitSpec] = normalized_limits
        self._buckets: dict[str, TokenBucket] = {
            kind: TokenBucket(rate, burst)
            for kind, (rate, burst) in normalized_limits.items()
        }
        self.on_lease_lost = on_lease_lost
        self.kinds: frozenset[str] | None = (
            frozenset(kinds) if kinds is not None else None
        )
        self.tags: frozenset[str] | None = (
            frozenset(tags) if tags is not None else None
        )
        if heartbeat_interval_s is not None and heartbeat_interval_s <= 0:
            raise ValueError("heartbeat_interval_s must be > 0")
        self.heartbeat_interval_s = (
            float(heartbeat_interval_s) if heartbeat_interval_s is not None else None
        )
        self.on_heartbeat = on_heartbeat
        self.watch_leases = bool(watch_leases)
        if cancel_poll_s is None:
            # Claim poll can be 10ms for throughput; cancel checks must not
            # follow that cadence or every in-flight job wakes 100×/s.
            self.cancel_poll_s = max(float(poll_interval), 1.0)
        else:
            if cancel_poll_s < 0:
                raise ValueError("cancel_poll_s must be >= 0")
            self.cancel_poll_s = float(cancel_poll_s)
        self.worker_id = uuid4()
        self._stop = asyncio.Event()
        self._stopped = asyncio.Event()
        self._sem = asyncio.Semaphore(max_concurrency)
        self._tasks: set[Task[None]] = set()
        self._active_jobs = 0
        self._active_jobs_zero = asyncio.Event()
        self._active_jobs_zero.set()
        self._releasing_on_shutdown = False
        self._inbox: asyncio.Queue[Any] | None = None
        self._cached_ctx: Any = None
        self._validate_configuration()
        self._claim_limit = min(self.batch, self.max_concurrency)
        if self.batch > self.max_concurrency:
            logger.debug(
                "batch size %s exceeds concurrency %s; limiting claims per poll",
                self.batch,
                self.max_concurrency,
            )
        backend_lease_ttl = getattr(self.engine.backend, "lease_ttl_s", None)
        if backend_lease_ttl is not None and backend_lease_ttl != self.lease_ttl:
            logger.warning(
                "Worker lease_ttl=%s differs from backend lease_ttl_s=%s; renewals may drift",
                self.lease_ttl,
                backend_lease_ttl,
            )

    def __repr__(self) -> str:  # pragma: no cover - debugging helper
        return (
            f"Worker(id={self.worker_id}, concurrency={self.max_concurrency}, "
            f"batch={self.batch})"
        )

    def request_stop(self) -> None:
        self._stop.set()

    async def wait_stopped(self) -> None:
        """Wait until the worker finishes processing current tasks."""

        await self._stopped.wait()

    async def __aenter__(self) -> "Worker":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if not self._stopped.is_set():
            self.request_stop()
            with suppress(Exception):
                await self.wait_stopped()

    async def run(self, *, once: bool = False) -> None:
        """Run the worker loop.

        When ``once`` is set the worker drains the queue (claims jobs
        until ``claim_batch`` returns empty, processes them, repeats
        only while jobs were claimed) and then exits gracefully. This
        is useful for batch / cron-style invocations that should finish
        when there is nothing left to do.

        A worker instance is single-shot: once :meth:`run` has returned,
        calling it again raises :class:`RuntimeError`. Spin up a fresh
        :class:`Worker` for the next invocation.
        """

        if self._stopped.is_set():
            raise RuntimeError(
                "Worker.run cannot be called twice; create a new Worker instance"
            )
        try:
            async with asyncio.TaskGroup() as tg:
                if not once:
                    tg.create_task(self._reap_loop())
                    if self.heartbeat_interval_s is not None:  # pragma: no cover - optional path
                        tg.create_task(self._heartbeat_loop())
                else:
                    try:
                        reaped = await self.engine.reap_expired()
                        if reaped:
                            logger.info(
                                "once-mode watchdog reaped expired jobs",
                                extra={
                                    "event": "watchdog.reaped",
                                    "worker_id": str(self.worker_id),
                                    "count": reaped,
                                },
                            )
                    except Exception as exc:
                        logger.warning(
                            "reap_expired failed before once-drain: %s",
                            exc,
                            exc_info=True,
                        )
                if self._fast_path:
                    await self._run_pooled(tg, once=once)
                else:
                    await self._run_per_job(tg, once=once)
                # Drain while the TaskGroup is still active so stop_timeout
                # can cancel in-flight work. After this block
                # __aexit__ only waits for already-finished children.
                await self._wait_for_drain()
        except asyncio.CancelledError:
            self._stop.set()
            raise
        finally:
            try:
                if not self._stopped.is_set():
                    await self._wait_for_drain()
            finally:
                self._stopped.set()

    def _partition_by_filter(
        self, rows: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        accepted: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []
        for row in rows:
            if self.kinds is not None and row.get("kind") not in self.kinds:
                rejected.append(row)
                continue
            if self.tags is not None:
                payload = row.get("payload") or {}
                job_tags = set(payload.get(TAGS_PAYLOAD_KEY) or ())
                if not (job_tags & self.tags):
                    rejected.append(row)
                    continue
            accepted.append(row)
        return accepted, rejected

    @property
    def _fast_path(self) -> bool:
        return not self.watch_leases and self.cancel_poll_s <= 0

    async def _filter_claimed(
        self, rows: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        if self.kinds is None and self.tags is None:
            return rows
        accepted, rejected = self._partition_by_filter(rows)
        for skipped in rejected:
            try:
                await self.engine.retry(
                    skipped["id"]
                    if isinstance(skipped["id"], UUID)
                    else UUID(str(skipped["id"])),
                    delay=0,
                )
            except Exception as exc:  # pragma: no cover - defensive
                logger.warning(
                    "failed to release %s back to queue: %s",
                    skipped.get("id"),
                    exc,
                )
        return accepted

    async def _pump_claims(self, *, once: bool, dispatch: Callable) -> None:
        backoff = self.poll_interval
        while not self._stop.is_set():
            try:
                rows = await self.engine.claim_batch(
                    self.worker_id, limit=self._claim_limit
                )
                backoff = self.poll_interval
            except Exception as exc:
                logger.warning(
                    "claim_batch failed, backing off for %.2fs: %s",
                    backoff,
                    exc,
                    exc_info=True,
                )
                await asyncio.sleep(self._jitter(backoff))
                backoff = min(backoff * 2, 30)
                continue

            rows = await self._filter_claimed(rows)
            if not rows:
                if once:
                    break
                await asyncio.sleep(self._jitter(self.poll_interval))
                continue
            await dispatch(rows)

    async def _run_per_job(self, tg: asyncio.TaskGroup, *, once: bool) -> None:
        async def _dispatch(rows: list[dict[str, Any]]) -> None:
            for row in rows:
                await self._sem.acquire()
                self._increment_active()
                task = tg.create_task(self._run_row(row))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)

        await self._pump_claims(once=once, dispatch=_dispatch)

    def _packed_handlers(self) -> tuple[Callable, Callable] | None:
        """Optional backend.claim_packed + executor.run_n fast path."""

        claim = getattr(self.engine.backend, "claim_packed", None)
        if not callable(claim):
            return None
        ex_map = getattr(self.engine, "executors", None)
        if not ex_map:
            ex_map = getattr(self.engine, "_executors", None) or {}
        values = ex_map.values() if isinstance(ex_map, dict) else ex_map
        for ex in values:
            run_n = getattr(ex, "run_n", None)
            if callable(run_n):
                return claim, run_n
        return None

    async def _run_packed(
        self,
        tg: asyncio.TaskGroup,
        *,
        once: bool,
        claim_packed: Callable,
        run_n: Callable,
    ) -> None:
        """Claim packed slots in C and run a batch of jobs in one call."""

        async def _slot() -> None:
            limit = max(self._claim_limit, 128)
            try:
                while not self._stop.is_set():
                    n = claim_packed(limit)
                    if not n:
                        if once:
                            return
                        if self._stop.is_set():
                            return
                        await asyncio.sleep(0)
                        continue
                    self._increment_active()
                    try:
                        result = run_n(n)
                        if asyncio.iscoroutine(result):
                            await result
                    finally:
                        self._decrement_active()
            except asyncio.CancelledError:
                return

        for _ in range(self.max_concurrency):
            task = tg.create_task(_slot())
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

        if once:
            while not self._stop.is_set():
                if all(t.done() for t in list(self._tasks)):
                    break
                await asyncio.sleep(self.poll_interval)
        else:
            await self._stop.wait()

    async def _run_pooled(self, tg: asyncio.TaskGroup, *, once: bool) -> None:
        """Long-lived slots instead of one Task per job.

        Short unwatched jobs otherwise spend more time in TaskGroup
        bookkeeping than in the executor.
        """

        packed = self._packed_handlers()
        if packed is not None:
            claim_packed, run_n = packed
            await self._run_packed(
                tg, once=once, claim_packed=claim_packed, run_n=run_n
            )
            return

        inbox: asyncio.Queue[Any] = asyncio.Queue(maxsize=self.max_concurrency * 2)
        self._inbox = inbox

        async def _slot() -> None:
            try:
                while True:
                    row = await inbox.get()
                    try:
                        if row is None:
                            return
                        self._increment_active()
                        try:
                            await self._execute_row(row)
                        finally:
                            self._decrement_active()
                    finally:
                        inbox.task_done()
            except asyncio.CancelledError:
                return

        for _ in range(self.max_concurrency):
            task = tg.create_task(_slot())
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

        async def _dispatch(rows: list[dict[str, Any]]) -> None:
            for row in rows:
                await inbox.put(row)

        await self._pump_claims(once=once, dispatch=_dispatch)

    async def _run_row(self, row: dict[str, Any]) -> None:
        try:
            await self._execute_row(row)
        finally:
            self._sem.release()
            self._decrement_active()

    async def _enqueue_chain_tail(
        self,
        rest: list[dict[str, Any]],
        *,
        previous_job_id: UUID,
        previous_result: Any,
    ) -> None:
        """Enqueue the next step of a chain after the head completed.

        Failures here are unrecoverable from the worker's perspective:
        the head job is already marked ``success`` and the tail can no
        longer be reached by automatic retry. We emit the structured
        ``chain.broken`` event, bump the
        ``pyjobkit_chain_broken_total`` counter, and re-raise neither
        (the worker has nothing useful to do) but operators have both a
        log entry and a metric to alert on.
        """

        if not rest:  # pragma: no cover - guard
            return
        next_step = dict(rest[0])
        next_payload = dict(next_step.get("payload") or {})
        next_payload["previous_result"] = previous_result
        next_payload["previous_job_id"] = str(previous_job_id)
        if len(rest) > 1:
            next_payload[CHAIN_PAYLOAD_KEY] = rest[1:]
        next_step["payload"] = next_payload
        try:
            await self.engine.enqueue(**next_step)
        except Exception as exc:
            from . import metrics

            metrics.chain_broken_total.inc()
            self._log_state(
                "chain.broken",
                job_id=previous_job_id,
                status="success",  # head finished, tail did not
                started_at=None,
                exception_type=type(exc).__name__,
                detail=str(exc),
                remaining=len(rest),
            )
            logger.warning(
                "failed to enqueue chain tail after job %s (%d step(s) lost): %s",
                previous_job_id,
                len(rest),
                exc,
                exc_info=True,
            )

    @staticmethod
    def _age_seconds(row: dict[str, Any]) -> float | None:
        created = row.get("created_at")
        if created is None:
            return None
        if isinstance(created, str):
            from datetime import datetime as _dt

            try:
                created = _dt.fromisoformat(created)
            except ValueError:
                return None
        from datetime import datetime, timezone

        if getattr(created, "tzinfo", None) is None:
            created = created.replace(tzinfo=timezone.utc)
        try:
            return (datetime.now(timezone.utc) - created).total_seconds()
        except TypeError:
            return None

    async def _fire_webhook(
        self,
        webhooks_spec: dict[str, str] | None,
        *,
        status: str,
        job_id: UUID,
        kind: str,
        attempts: int,
        started_at: float | None,
        result: Any,
    ) -> None:
        if not webhooks_spec:
            return
        from time import perf_counter

        duration_ms = (
            round((perf_counter() - started_at) * 1000, 3)
            if started_at is not None
            else None
        )
        await _webhooks.fire(
            webhooks=webhooks_spec,
            status=status,
            job_id=job_id,
            kind=kind,
            attempts=attempts,
            duration_ms=duration_ms,
            result=result,
        )

    def _log_state(
        self,
        event: str,
        *,
        job_id: UUID,
        status: str,
        started_at: float | None,
        **extra: Any,
    ) -> None:
        if not logger.isEnabledFor(logging.INFO):
            return
        payload: dict[str, Any] = {
            "event": event,
            "job_id": str(job_id),
            "worker_id": str(self.worker_id),
            "status": status,
        }
        if started_at is not None:
            payload["duration_ms"] = round((perf_counter() - started_at) * 1000, 3)
        payload.update(extra)
        logger.info("job state changed", extra=payload)

    async def _execute_unwatched(
        self,
        row: dict[str, Any],
        *,
        job_id: UUID,
        executor: Any,
        payload: dict[str, Any],
        ctx: Any,
        expected_version: int | None,
        is_shadow: bool,
        webhooks_spec: dict[str, str] | None,
        chain_rest: list[dict[str, Any]],
        retry_policy: RetryPolicy,
        started_at: float,
    ) -> None:
        """Run a job without lease-extend or cancel-poll tasks.

        Used when ``watch_leases`` is off and ``cancel_poll_s`` is 0.
        Short jobs otherwise pay for three Tasks each, which dominates
        throughput long before the executor body does.

        Skips ``mark_running``: backends already accept ``succeed`` from
        ``queued``, and the extra round-trip dominates short jobs.
        """

        try:
            timeout = row.get("timeout_s")
            if timeout:
                async with asyncio.timeout(timeout):
                    result = await executor.run(
                        job_id=job_id, payload=payload, ctx=ctx
                    )
            else:
                result = await executor.run(job_id=job_id, payload=payload, ctx=ctx)
            if is_shadow:
                shadow_result = {"shadow": True, "result_discarded": True}
                await self.engine.succeed(
                    job_id, shadow_result, expected_version=expected_version
                )
                await self._fire_webhook(
                    webhooks_spec,
                    status="success",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=(row.get("attempts") or 0) + 1,
                    started_at=started_at,
                    result=shadow_result,
                )
                return
            await self.engine.succeed(
                job_id, result, expected_version=expected_version
            )
            if webhooks_spec:
                await self._fire_webhook(
                    webhooks_spec,
                    status="success",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=(row.get("attempts") or 0) + 1,
                    started_at=started_at,
                    result=result,
                )
            if chain_rest:
                await self._enqueue_chain_tail(
                    chain_rest, previous_job_id=job_id, previous_result=result
                )
        except asyncio.TimeoutError:
            attempts = (row.get("attempts") or 0) + 1
            max_attempts = row.get("max_attempts", 3)
            age = self._age_seconds(row)
            give_up_age = age is not None and retry_policy.should_give_up(age)
            if attempts >= max_attempts or give_up_age:
                await self.engine.timeout(job_id, expected_version=expected_version)
                await self._fire_webhook(
                    webhooks_spec,
                    status="timeout",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=attempts,
                    started_at=started_at,
                    result={"error": "timeout"},
                )
            else:
                await self.engine.retry(job_id, delay=retry_policy.delay(attempts))
        except asyncio.CancelledError:
            current = asyncio.current_task()
            cancelled_by_drain = (
                self._releasing_on_shutdown
                and current is not None
                and current.cancelling() > 0
            )
            if cancelled_by_drain:
                await self.engine.retry(job_id, delay=0)
            else:
                await self.engine.cancel(job_id)
            return
        except OptimisticLockError:
            return
        except Exception as exc:
            attempts = (row.get("attempts") or 0) + 1
            age = self._age_seconds(row)
            give_up_age = age is not None and retry_policy.should_give_up(age)
            if attempts >= row.get("max_attempts", 3) or give_up_age:
                fail_result = {
                    "error": repr(exc),
                    **({"reason": "age_exhausted"} if give_up_age else {}),
                }
                await self.engine.fail(
                    job_id, fail_result, expected_version=expected_version
                )
                await self._fire_webhook(
                    webhooks_spec,
                    status="failed",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=attempts,
                    started_at=started_at,
                    result=fail_result,
                )
            else:
                await self.engine.retry(job_id, delay=retry_policy.delay(attempts))

    async def _execute_row(self, row: dict[str, Any]) -> None:
        if self._fast_path:
            await self._execute_row_traced(row)
            return
        with restore_trace_context(row.get("payload") or {}):
            with _trace_span(
                "pyjobkit.execute",
                kind=row.get("kind"),
                job_id=str(row.get("id")),
            ):
                await self._execute_row_traced(row)

    async def _execute_row_traced(self, row: dict[str, Any]) -> None:
        job_id = UUID(row["id"]) if not isinstance(row["id"], UUID) else row["id"]
        executor = self.engine.executor_for(row["kind"])
        if executor is None:
            await self.engine.fail(job_id, {"error": "unknown_kind", "kind": row["kind"]})
            self._log_state(
                "job.failed",
                job_id=job_id,
                status="failed",
                started_at=None,
                reason="unknown_kind",
                kind=row["kind"],
            )
            return
        raw_payload = row["payload"]
        is_shadow = bool(raw_payload.get(SHADOW_PAYLOAD_KEY))
        webhooks_spec = raw_payload.get(WEBHOOK_PAYLOAD_KEY) or None
        per_job_policy_spec = raw_payload.get(RETRY_POLICY_PAYLOAD_KEY)
        retry_policy = self.retry_policy
        if per_job_policy_spec:
            try:
                retry_policy = parse_policy(per_job_policy_spec)
            except ValueError:
                logger.warning(
                    "ignoring invalid per-job retry policy %r for job %s",
                    per_job_policy_spec,
                    job_id,
                )
        chain_rest = raw_payload.get(CHAIN_PAYLOAD_KEY) or []
        _strip = (
            SHADOW_PAYLOAD_KEY,
            RETRY_POLICY_PAYLOAD_KEY,
            WEBHOOK_PAYLOAD_KEY,
            TAGS_PAYLOAD_KEY,
            TRACE_CONTEXT_PAYLOAD_KEY,
            CHAIN_PAYLOAD_KEY,
        )
        if raw_payload and any(k in raw_payload for k in _strip):
            payload = {k: v for k, v in raw_payload.items() if k not in _strip}
        else:
            payload = raw_payload
        ctx = self._ctx_for(job_id, is_shadow=is_shadow)
        expected_version = row.get("version")
        started_at = perf_counter()
        self._log_state(
            "job.started",
            job_id=job_id,
            status="running",
            started_at=None,
            kind=row["kind"],
            shadow=is_shadow,
        )
        bucket = self._buckets.get(row["kind"])
        if bucket is not None:
            await bucket.acquire()
        if not self.watch_leases and self.cancel_poll_s <= 0:
            await self._execute_unwatched(
                row,
                job_id=job_id,
                executor=executor,
                payload=payload,
                ctx=ctx,
                expected_version=expected_version,
                is_shadow=is_shadow,
                webhooks_spec=webhooks_spec,
                chain_rest=chain_rest,
                retry_policy=retry_policy,
                started_at=started_at,
            )
            return
        lease_lost = asyncio.Event()
        lease_task = asyncio.create_task(
            self._extend_loop(job_id, expected_version, lease_lost)
        )
        cancel_task: asyncio.Task[None] | None = None
        try:
            await self.engine.mark_running(job_id, self.worker_id)
            timeout = row.get("timeout_s") or 300
            exec_task = asyncio.create_task(
                executor.run(job_id=job_id, payload=payload, ctx=ctx)
            )

            lease_watch = asyncio.create_task(lease_lost.wait())

            async def _watch_cancel() -> None:  # pragma: no cover - timing-dependent
                while True:
                    await asyncio.sleep(self.cancel_poll_s)
                    if await ctx.is_cancelled():
                        exec_task.cancel()
                        return

            if self.cancel_poll_s > 0:
                cancel_task = asyncio.create_task(_watch_cancel())
            async with asyncio.timeout(timeout):
                done, _ = await asyncio.wait(
                    {exec_task, lease_watch}, return_when=asyncio.FIRST_COMPLETED
                )
            if lease_watch in done:  # pragma: no cover - timing-dependent
                exec_task.cancel()
                raise LeaseLostError(job_id)
            lease_watch.cancel()
            with suppress(asyncio.CancelledError):
                await lease_watch
            result = await exec_task
            if await ctx.is_cancelled():  # pragma: no cover - cancel race
                self._log_state(
                    "job.cancelled",
                    job_id=job_id,
                    status="cancelled",
                    started_at=started_at,
                    note="completed after cancellation request",
                )
                await self.engine.cancel(job_id)
                return
            if is_shadow:
                shadow_result = {"shadow": True, "result_discarded": True}
                await self.engine.succeed(
                    job_id, shadow_result, expected_version=expected_version
                )
                self._log_state(
                    "job.shadow_succeeded",
                    job_id=job_id,
                    status="success",
                    started_at=started_at,
                    shadow=True,
                )
                await self._fire_webhook(
                    webhooks_spec,
                    status="success",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=(row.get("attempts") or 0) + 1,
                    started_at=started_at,
                    result=shadow_result,
                )
            else:
                await self.engine.succeed(
                    job_id, result, expected_version=expected_version
                )
                self._log_state(
                    "job.succeeded",
                    job_id=job_id,
                    status="success",
                    started_at=started_at,
                )
                await self._fire_webhook(
                    webhooks_spec,
                    status="success",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=(row.get("attempts") or 0) + 1,
                    started_at=started_at,
                    result=result,
                )
                if chain_rest:
                    await self._enqueue_chain_tail(
                        chain_rest, previous_job_id=job_id, previous_result=result
                    )
        except asyncio.TimeoutError:
            exec_task.cancel()
            with suppress(asyncio.CancelledError):
                await exec_task
            attempts = (row.get("attempts") or 0) + 1
            max_attempts = row.get("max_attempts", 3)
            age = self._age_seconds(row)
            give_up_age = (
                age is not None and retry_policy.should_give_up(age)
            )
            if attempts >= max_attempts or give_up_age:
                await self.engine.timeout(job_id, expected_version=expected_version)
                self._log_state(
                    "job.timeout",
                    job_id=job_id,
                    status="timeout",
                    started_at=started_at,
                    attempts=attempts,
                    age_exhausted=give_up_age,
                )
                await self._fire_webhook(
                    webhooks_spec,
                    status="timeout",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=attempts,
                    started_at=started_at,
                    result={"error": "timeout"},
                )
            else:
                delay = retry_policy.delay(attempts)
                await self.engine.retry(job_id, delay=delay)
                self._log_state(
                    "job.retry",
                    job_id=job_id,
                    status="queued",
                    started_at=started_at,
                    attempts=attempts,
                    reason="timeout",
                    retry_delay_s=delay,
                )
        except LeaseLostError:
            self._log_state(
                "job.lease_lost",
                job_id=job_id,
                status="running",
                started_at=started_at,
            )
            if self.on_lease_lost is not None:
                try:
                    await self.on_lease_lost(job_id, dict(row))
                except Exception as exc:  # pragma: no cover - defensive
                    logger.warning(
                        "on_lease_lost callback raised for job %s: %s",
                        job_id,
                        exc,
                        exc_info=True,
                    )
            return
        except asyncio.CancelledError:
            user_cancelled = False
            try:
                user_cancelled = await ctx.is_cancelled()
            except Exception:  # pragma: no cover - defensive
                pass
            current = asyncio.current_task()
            cancelled_by_drain = (
                self._releasing_on_shutdown
                and current is not None
                and current.cancelling() > 0
            )
            if user_cancelled or not cancelled_by_drain:
                self._log_state(
                    "job.cancelled",
                    job_id=job_id,
                    status="cancelled",
                    started_at=started_at,
                )
                await self.engine.cancel(job_id)
            else:
                # Worker is draining; put the job back on the queue so
                # another process can finish it instead of losing it.
                self._log_state(
                    "job.released",
                    job_id=job_id,
                    status="queued",
                    started_at=started_at,
                    reason="shutdown",
                )
                await self.engine.retry(job_id, delay=0)
            return
        except OptimisticLockError as exc:
            self._log_state(
                "job.lock_conflict",
                job_id=job_id,
                status="running",
                started_at=started_at,
                detail=str(exc),
            )
            return
        except Exception as exc:  # pragma: no cover - defensive
            attempts = (row.get("attempts") or 0) + 1
            age = self._age_seconds(row)
            give_up_age = age is not None and retry_policy.should_give_up(age)
            if attempts >= row.get("max_attempts", 3) or give_up_age:
                fail_result = {
                    "error": repr(exc),
                    **({"reason": "age_exhausted"} if give_up_age else {}),
                }
                await self.engine.fail(job_id, fail_result, expected_version=expected_version)
                self._log_state(
                    "job.failed",
                    job_id=job_id,
                    status="failed",
                    started_at=started_at,
                    attempts=attempts,
                    exception_type=type(exc).__name__,
                    age_exhausted=give_up_age,
                )
                await self._fire_webhook(
                    webhooks_spec,
                    status="failed",
                    job_id=job_id,
                    kind=row["kind"],
                    attempts=attempts,
                    started_at=started_at,
                    result=fail_result,
                )
            else:
                delay = retry_policy.delay(attempts)
                await self.engine.retry(job_id, delay=delay)
                self._log_state(
                    "job.retry",
                    job_id=job_id,
                    status="queued",
                    started_at=started_at,
                    attempts=attempts,
                    reason="exception",
                    exception_type=type(exc).__name__,
                    retry_delay_s=delay,
                )
        finally:
            if "lease_watch" in locals():
                lease_watch.cancel()
                with suppress(asyncio.CancelledError):
                    await lease_watch
            if cancel_task:
                cancel_task.cancel()
                with suppress(asyncio.CancelledError):
                    await asyncio.shield(cancel_task)
            lease_task.cancel()
            with suppress(asyncio.CancelledError):
                await asyncio.shield(lease_task)

    async def _extend_loop(
        self,
        job_id: UUID,
        expected_version: int | None,
        lease_lost: asyncio.Event | None = None,
    ) -> None:
        if lease_lost is None:
            lease_lost = asyncio.Event()
        interval = self.lease_ttl * 0.5
        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    await self.engine.extend_lease(
                        job_id,
                        self.worker_id,
                        self.lease_ttl,
                        expected_version=expected_version,
                    )
                except asyncio.CancelledError:
                    raise
                except OptimisticLockError:
                    lease_lost.set()
                    logger.info("Lost lease while extending job %s; stopping", job_id)
                    return
                except Exception as exc:  # pragma: no cover - defensive logging
                    logger.warning(
                        "extend_lease failed for job %s; retrying", job_id, exc_info=exc
                    )
        except asyncio.CancelledError:
            return

    async def _heartbeat_loop(self) -> None:
        """Periodically emit a structured heartbeat for this worker.

        The loop fires `event="worker.heartbeat"` log records and, if a
        callback is registered, invokes ``on_heartbeat(worker_id)``.
        Exceptions raised by the callback are logged and otherwise
        swallowed; the loop keeps running until the worker stops.
        """

        interval = self.heartbeat_interval_s
        assert interval is not None
        try:
            while True:
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=interval)
                    return
                except asyncio.TimeoutError:
                    logger.info(
                        "worker heartbeat",
                        extra={
                            "event": "worker.heartbeat",
                            "worker_id": str(self.worker_id),
                            "interval_s": interval,
                        },
                    )
                    if self.on_heartbeat is not None:
                        try:
                            await self.on_heartbeat(self.worker_id)
                        except Exception as exc:  # pragma: no cover - defensive
                            logger.warning(
                                "on_heartbeat callback raised: %s",
                                exc,
                                exc_info=True,
                            )
        except asyncio.CancelledError:
            return

    async def _reap_loop(self) -> None:
        try:
            while True:
                try:
                    await asyncio.wait_for(
                        self._stop.wait(), timeout=self.watchdog_interval_s
                    )
                    return
                except asyncio.TimeoutError:
                    try:
                        reaped = await self.engine.reap_expired()
                        if reaped:
                            logger.info(
                                "watchdog reaped expired jobs",
                                extra={
                                    "event": "watchdog.reaped",
                                    "worker_id": str(self.worker_id),
                                    "count": reaped,
                                },
                            )
                    except Exception as exc:
                        logger.warning(
                            "reap_expired failed, continuing to retry: %s",
                            exc,
                            exc_info=True,
                        )
        except asyncio.CancelledError:
            logger.info("reap loop cancelled; shutting down")
            raise

    async def _wait_for_drain(self) -> None:
        self._stop.set()
        self._releasing_on_shutdown = True
        if self._inbox is not None:
            await self._drain_pool()
            return
        try:
            if self.stop_timeout is None:  # pragma: no cover - unbounded shutdown is unusual
                await self._active_jobs_zero.wait()
                return
            await asyncio.wait_for(self._active_jobs_zero.wait(), timeout=self.stop_timeout)
        except asyncio.TimeoutError:
            logger.error(
                "Worker shutdown timed out after %.2fs; %d tasks may still be running",
                self.stop_timeout,
                len(self._tasks),
            )
            for task in list(self._tasks):
                task.cancel()
        finally:
            try:
                if self._tasks:
                    results = await asyncio.gather(
                        *self._tasks, return_exceptions=True
                    )
                    for result in results:
                        if isinstance(result, asyncio.CancelledError):
                            logger.info("Task cancelled during shutdown")
                            continue
                        if isinstance(result, Exception):  # pragma: no cover - rare path
                            logger.warning(
                                "Task raised during shutdown: %s",
                                result,
                                exc_info=result,
                            )
            finally:
                if not self._active_jobs_zero.is_set():  # pragma: no cover - drain races
                    await self._active_jobs_zero.wait()
                self._stopped.set()

    async def _drain_pool(self) -> None:
        inbox = self._inbox
        self._inbox = None
        slots = list(self._tasks)
        live = [t for t in slots if not t.done()]
        if inbox is None or not live:
            self._stopped.set()
            return
        # TaskGroup cancellation already cancelled slots; don't enqueue
        # sentinels into a queue nobody is reading.
        if any(t.cancelled() for t in live):
            await asyncio.gather(*live, return_exceptions=True)
            self._stopped.set()
            return
        n_slots = self.max_concurrency
        try:
            async with asyncio.timeout(self.stop_timeout):
                for _ in range(n_slots):
                    await inbox.put(None)
                results = await asyncio.gather(*live, return_exceptions=True)
                for result in results:
                    if isinstance(result, asyncio.CancelledError):
                        logger.info("Task cancelled during shutdown")
                    elif isinstance(result, Exception):  # pragma: no cover
                        logger.warning(
                            "Task raised during shutdown: %s",
                            result,
                            exc_info=result,
                        )
        except TimeoutError:
            logger.error(
                "Worker shutdown timed out after %.2fs; %d tasks may still be running",
                self.stop_timeout,
                len(self._tasks),
            )
            for task in list(self._tasks):
                task.cancel()
            if self._tasks:
                await asyncio.gather(*self._tasks, return_exceptions=True)
        finally:
            if not self._active_jobs_zero.is_set():  # pragma: no cover
                await self._active_jobs_zero.wait()
            self._stopped.set()

    def _ctx_for(self, job_id: UUID, *, is_shadow: bool) -> Any:
        if not self._fast_path:
            return self.engine.make_ctx(job_id, is_shadow=is_shadow)
        ctx = self._cached_ctx
        if ctx is None:
            ctx = self.engine.make_ctx(job_id, is_shadow=is_shadow)
            self._cached_ctx = ctx
        ctx.job_id = job_id
        ctx.is_shadow = is_shadow
        return ctx

    async def check_health(self) -> dict[str, Any]:
        try:
            await self.engine.check_connection()
        except Exception as exc:
            return {"status": "unhealthy", "reason": repr(exc)}

        depth = await self.engine.queue_depth()
        overflow = self.queue_capacity is not None and depth >= self.queue_capacity
        status = "unhealthy" if overflow else "healthy"
        return {
            "status": status,
            "queue_depth": depth,
            "queue_overflow": overflow,
        }

    @staticmethod
    def _jitter(value: float) -> float:
        return value * (0.8 + random.random() * 0.4)

    def _increment_active(self) -> None:
        self._active_jobs += 1
        if self._active_jobs == 1:
            self._active_jobs_zero.clear()

    def _decrement_active(self) -> None:
        self._active_jobs -= 1
        if self._active_jobs == 0:
            self._active_jobs_zero.set()

    def _validate_configuration(self) -> None:
        if self.max_concurrency <= 0:
            raise ValueError("max_concurrency must be greater than 0")
        if self.batch <= 0:
            raise ValueError("batch must be greater than 0")
        if self.poll_interval <= 0:
            raise ValueError("poll_interval must be greater than 0")
        if self.lease_ttl <= 0:
            raise ValueError("lease_ttl must be greater than 0")
        if self.queue_capacity is not None and self.queue_capacity <= 0:
            raise ValueError("queue_capacity must be greater than 0 when provided")
        if self.stop_timeout is not None and self.stop_timeout <= 0:
            raise ValueError("stop_timeout must be greater than 0 when provided")
