# Pyjobkit vs Celery, RQ, Dramatiq

This document positions Pyjobkit against three of the most established
Python job-processing libraries. The goal is not to crown a "best"
toolkit - each of them is an excellent fit for some workloads - but to
help you decide whether Pyjobkit's trade-offs match your project.

## At a glance

| Dimension | **Pyjobkit** | Celery | RQ | Dramatiq |
|---|---|---|---|---|
| Primary transport | **Your SQL database** (Postgres / SQLite / MySQL via SQLAlchemy) | RabbitMQ, Redis, SQS, ... | Redis | RabbitMQ, Redis |
| External broker required | **No** | Yes | Yes (Redis) | Yes |
| Async (`async def`) executors | **First-class** (`async def run(...)`) | Limited (Celery 5 added asyncio support, but the worker model is sync) | Sync only | Sync only (asyncio via plugins) |
| Public type surface | **PEP 561 (`py.typed`) + TypedDicts** | Partial | Partial | Partial |
| Optimistic concurrency / lease versioning | **Yes** (per-job `version`) | No | No (atomic Redis ops) | No |
| Lease / heartbeat for long jobs | **Yes** (`extend_lease`) | Visibility timeout only | Optional `Job.refresh_ttl` | `Worker` heartbeats |
| Built-in scheduler | `scheduled_for`, `enqueue_at`, `enqueue_in` | Celery Beat | rq-scheduler (separate) | dramatiq-periodiq / actors `with_delay` |
| Cron-style recurring jobs | Roadmap | Celery Beat | rq-scheduler | dramatiq-cron |
| Rate limiting | Per-kind (token bucket) | Per-task `rate_limit` | No | Built-in rate limiter |
| Retry policies | **Pluggable** (fixed / exponential / jittered, or custom) | Built-in (`autoretry_for`) | Per-job | Built-in (`Retries` middleware) |
| Dry-run / shadow mode | **Yes** (`enqueue(..., shadow=True)`) | No | No | No |
| Per-job idempotency key | **Yes** | Manual | Manual | Manual |
| Structured logging | **JSON formatter built in** | Standard logging | Standard logging | Standard logging |
| Prometheus metrics | Built-in counters/histograms | celery-exporter (3rd party) | rq-exporter (3rd party) | dramatiq-prometheus |
| Pluggable executors | **Yes** (`Executor` ABC, entry points) | Tasks are functions; "executors" map to pools | Jobs are callables | Actors |
| Wire format | JSON in your SQL row | Pickle / JSON / msgpack | Pickle | JSON / Pickle |
| In-process throughput (see below) | **~270–310k jobs/s** on a Pi 5 | Redis no-op ~0.8–1.7k/s | Redis no-op ~0.1–0.4k/s | Redis no-op ~1.8–4.9k/s |
| Production maturity | 1.0 (API frozen, focused surface) | Battle-tested, very large surface area | Battle-tested, simple | Mature, smaller community |

## When Pyjobkit is a good fit

* You already run Postgres and would rather not deploy a broker just to
  run background jobs.
* Your jobs are naturally `async` (HTTP I/O, database I/O, streaming
  APIs) and you want to avoid the cost of dispatching them through a
  sync worker.
* You want first-class observability without bolting on third-party
  exporters - JSON logs and Prometheus metrics ship with the library.
* You want strong typing on the producer side - `JobRecord`, `JobResult`,
  `FailureReason` are TypedDicts, the package is marked `py.typed`.
* You want explicit, inspectable retry semantics (`RetryPolicy`
  instances, not opaque kwargs).

## Throughput

These numbers are **not** the same experiment. Pyjobkit's figure is an
in-process unwatched worker (no SQL, no Redis broker, no pickle) on a
Raspberry Pi 5. Celery / RQ / Dramatiq figures are published Redis
no-op benches on a laptop. Treat them as order-of-magnitude framing
cost, not a bake-off.

| System | Jobs / s | Hardware | What was measured |
|---|---|---|---|
| **Pyjobkit 1.0.1** (unwatched slot pool, 4 processes) | **~270–310k** (soak ~298k) | Raspberry Pi 5, 4× Cortex-A76 | SHA-256 × 10 per job, ARM SHA-256 crypto in the executor, in-memory credits, `watch_leases=False`, `cancel_poll_s=0`. Six-day soak: ~159 billion jobs, no leaks. Dashboard: sibling [pyjobkit-loadtest](https://github.com/4stm4/pyjobkit-loadtest). |
| Dramatiq (threads) | ~4.9k | MacBook Pro 14" M2 Pro, Redis | 20 000 no-op jobs, 10 workers ([Steven Yue, 2024](https://stevenyue.com/blogs/exploring-python-task-queue-libraries-with-load-test)) |
| Celery (threads) | ~1.7k | same bench | same |
| RQ | ~0.4k | same bench | same |

A Redis-backed queue pays serialization and a round trip per job.
Pyjobkit pays that too once you use `SQLBackend` or `RedisBackend` —
those paths will not hit hundreds of thousands of jobs/s on one Pi.
The unwatched in-process path is what the worker can do when the
backend is a counter and the job is already in RAM.

The SHA-256 loop in the load test is C + ARMv8 Crypto (`SHA256H` /
`SHA256H2` / `SU0` / `SU1`) so ten iterations stay in one FFI call.
That is the **executor**, not the library. OpenSSL `hashlib` already
uses the same hardware; collapsing the Python loop is the win. The
jump from ~60k to ~300k jobs/s came from the slot pool in `Worker`,
not from more assembly.

The library itself may compile an optional packed job ring
(``PackedRingBackend``, C11 atomics). Redis and SQL backends do not
use it. There is no handwritten assembly in pyjobkit, and no SHA
implementation in the wheel.

## When something else is probably better

* **A durable broker at extreme fan-out.** Redis-backed Celery / RQ /
  Dramatiq still win when every job must survive a process crash and
  cross a network hop. Pyjobkit's SQL backend is the production
  default; it will not match the in-process load-test number.
* **Workflows / canvases / chained chords.** Celery's canvas (groups,
  chains, chords, links) is far richer than anything Pyjobkit offers
  today.
* **Sync-only codebase.** If none of your tasks are async, Celery and
  Dramatiq's sync-first execution models will feel more natural.
* **You want a huge ecosystem of community-maintained tasks.** Celery
  has by far the largest plugin surface; Pyjobkit is intentionally
  small.

## Feature matrix details

### Transport and durability

Pyjobkit treats your SQL database as the queue. The default schema is
versioned via Alembic migrations and uses `SELECT ... FOR UPDATE SKIP
LOCKED` on Postgres to avoid contention. There is no separate "broker"
or "result backend" - jobs and their results live in the same row, so
operational tooling (backups, replicas, audit trails) just works.

### Async-first execution

`Executor.run` is an `async def`. The worker's concurrency model is
`asyncio` - the `--concurrency` CLI flag bounds the number of
simultaneously-running coroutines, not OS threads or processes. This
makes Pyjobkit cheap for I/O-bound workloads (HTTP callouts, downstream
APIs, streaming uploads).

### Lease + optimistic locking

Every claim grants the worker a versioned lease. The worker extends the
lease periodically; if the worker crashes, the watchdog reclaims the job
after the lease expires. State transitions (`succeed`, `fail`, `retry`)
check the expected `version` so racing workers can never both finalize
the same row.

### Pluggable retry policies

```python
from pyjobkit import Worker, ExponentialBackoff, JitteredExponentialBackoff

Worker(engine, retry_policy=JitteredExponentialBackoff(1, 2, max_delay_s=60))
# or
Worker(engine, retry_policy="exponential_jitter:1:2:60:0.1")
```

Per-job overrides are supported via `Engine.enqueue(...,
retry_policy="fixed:5")`.

### Shadow / dry-run mode

`Engine.enqueue(..., shadow=True)` lets you exercise the full pipeline
(claim, lease, executor invocation, logs, progress updates) without
recording the executor's return value. Executors can branch on
`ctx.is_shadow` to skip irreversible side effects.

## Versioning

Pyjobkit 1.0.1 is the first supported 1.0 on PyPI. Public API surface
is annotated and re-exported from the package root; breaking changes
require a 2.0 and are called out in the changelog per
`docs/stability.md`.
