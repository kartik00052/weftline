# DECISIONS.md — Weftline

> **Save as `docs/decisions.md`.** Written 2026-12-07 as recommended defaults. **They become binding when you commit this file.**
> Agents: treat every decision here as approved and do not re-ask. If one turns out wrong, stop and report it (do not work around it). The owner changes a decision by editing this file and adding a dated line to the change log.
> These close proposals **P1–P14** and the open items in `workflow.md` (v2) Sections 0.2 and 11.1. Library versions are **not** decided here: the agent must check the latest stable version that supports Java 21 and record it in `status.md`.

---

## 1. Summary

| ID | Decision | Short answer |
|---|---|---|
| P1 | Fence from day one | **Adopt** |
| P2 | Database time for leases and delays | **Adopt** |
| P3 | `retry` is policy only; `job` owns `dead_letters` | **Adopt** |
| P4 | Workers claim only supported job types | **Adopt** |
| P5 | `result`, `request_hash`, `cancel_requested_at` columns | **Adopt** |
| P6 | Workflow advances after commit + reconciler | **Adopt** |
| P7 | Separate `COMPENSATION_FAILED` workflow state | **Adopt** |
| P8 | Attempt status `RELEASED` on graceful shutdown | **Adopt** |
| P9 | ArchUnit enforces module boundaries | **Adopt** |
| P10 | Tenant fairness via virtual-time table | **Adopt**, behind a `fifo|fair` flag |
| P11 | One outbox relay via advisory lock | **Adopt** |
| P12 | Phase 9 (splitting the monolith) | **Adopt 9a only**; 9b/9c stay closed until measured need |
| P13 | Structured JSON conditions + `joinPolicy` | **Adopt** |
| P14 | Dead-letter reprocess creates a new job | **Adopt** |
| D1–D12 | Platform, defaults, limits, tooling, demo | Sections 2–7 |

---

## 2. Platform and tooling decisions

| ID | Decision | Reason |
|---|---|---|
| D1 | **Java 21**, **Maven** with wrapper, single Maven module, `groupId com.weftline`, root package `com.weftline` | Matches the project spec; one module keeps the build simple while packages enforce modularity |
| D2 | **Spring Boot: latest stable 4.0.x**, unless the agent finds a blocking incompatibility; then the newest 3.5.x patch. Record the exact version. | The 3.5 line leaves open-source support during 2026; starter/package names changed in 4.x, so the agent must read the migration notes first |
| D3 | **PostgreSQL 17**, pinned to the same major in `compose.yaml`, CI and Testcontainers (use 16 everywhere if 17 is unavailable to you) | Single source of truth for all coordination |
| D4 | **Platform threads** for workers (bounded pool); virtual threads **not** used for job execution in v1 | Explicit capacity and predictable backpressure; revisit with a measured benchmark |
| D5 | **JDBC (`NamedParameterJdbcTemplate`) for every job state transition**; JPA for read models and for the `workflow` module (with a pessimistic lock on the workflow row) | Claiming and fenced updates need exact SQL; workflow definitions benefit from JPA mapping |
| D6 | **No Lombok.** Use records for DTOs, commands, views, events | Fewer annotation-processing surprises |
| D7 | **Spotless** (`google-java-format`) checked in `verify`; `.gitattributes` forces LF | Consistent diffs on Windows and Linux |
| D8 | **springdoc-openapi** for API docs if it supports the chosen Boot version; otherwise hand-written `docs/api.md` | Generated docs stay in sync |
| D9 | **Awaitility** (test scope) for condition waiting; **no Toxiproxy** in v1 | Removes sleeps; fault injection is simulated by database state |
| D10 | **Metrics: Micrometer + Prometheus + Grafana** (Phase 8). **Tracing is out of scope.** Logs are JSON with a correlation id. | Enough observability for the goals; avoids a large extra surface |
| D11 | **Kafka:** the official Apache Kafka image in single-node KRaft mode, **Spring for Apache Kafka**, topic `workflow.events`, 3 partitions (key = `workflowId`), idempotent producer, `acks=all`. Added to Compose only in Phase 7. | Matches the phase plan; ordering per workflow |
| D12 | **Benchmarks:** k6 for HTTP submission load; a plain JUnit-based harness (timers, fixed seeds) for claim throughput; JMH is **not** used (easy to misuse) | Results must be reproducible and described with their environment |

**Dependency approvals:** everything in workflow.md Appendix B for the phase being worked on is approved by this file. Anything else needs a new request.

**Git/CI:** feature branches `feat/<phase>-<topic>`, Conventional Commits, no direct pushes to `main`; CI runs `./mvnw -B verify` on Linux with Docker.

**ADR list (create under `docs/adr/` at the stated time):** 0001 modular monolith and boundaries (Phase 0) · 0002 PostgreSQL as coordination store (Phase 0) · 0003 leases + fencing + database time (Phase 1) · 0004 retry classification and backoff (Phase 2) · 0005 workflow advancement after commit (Phase 4) · 0006 compensation algorithm and `COMPENSATION_FAILED` (Phase 5) · 0007 tenant fairness (Phase 6) · 0008 outbox and Kafka ordering (Phase 7) · 0009 development authentication (Phase 1) · 0010 deployment roles and Phase 9 gating (Phase 8).

---

## 3. Default configuration values (`application.yml`; all overridable)

| Setting | Default | Notes |
|---|---|---|
| `weftline.role` | `all` | `api`, `worker`, `relay` available from Phase 8 |
| `weftline.worker.pool-size` | 8 | |
| `weftline.worker.poll-interval` | 500 ms ± 20% jitter | |
| `weftline.worker.claim-batch-size` | 10 | Claims never exceed free worker slots |
| `weftline.lease.duration` | 30 s | |
| `weftline.lease.heartbeat-interval` | 10 s | Must stay below one third of the lease |
| Job execution timeout | 5 min default; configurable per job type, max 1 h | |
| Recovery sweep interval | 5 s ± jitter, batch 50 | |
| Workflow reconciler interval | 5 s ± jitter; stale threshold 10 s | |
| Retry | base delay 1 s, max delay 5 min, default max attempts 3, hard cap 20 | Full-jitter backoff |
| Priority | integer 0–9, higher first, default 0 | |
| Payload limit | 256 KB (HTTP and database check) | |
| Workflow limits | ≤ 200 steps, ≤ 1,000 dependencies | Rejected at creation |
| Pagination | `limit` default 50, max 100 | Keyset |
| Graceful shutdown grace | 30 s | |
| Outbox relay | poll 200 ms, batch 100, max 10 publish attempts | |
| Hikari pool | `workers + 1 + 1 + 1 + 1 + 10` = **22**, set 24 | workers + heartbeater + recovery + reconciler + relay + API headroom |

Identifier formats: `tenantId` `^[A-Za-z0-9._-]{1,64}$`; `jobType` `^[a-z0-9._-]{1,100}$`; workflow `stepKey` `^[a-z0-9-]{1,64}$`.

---

## 4. Authentication (workflow.md Section 11.1 — decided)

- `X-Weftline-Api-Key` compared in constant time with `WEFTLINE_API_KEY`; missing or wrong ⇒ 401.
- `X-Tenant-Id` is trusted **only** after the key is valid.
- Admin endpoints (`/api/v1/admin/**`, dead-letter reprocess, tenant scheduling) additionally require `X-Weftline-Admin-Key` matching `WEFTLINE_ADMIN_KEY`.
- Actuator exposes `health` and `info` only.
- Document the limits (shared secret, no per-user identity, no rotation) in `docs/architecture.md`. Gateway-signed requests replace this at integration.

---

## 5. Demo scenario and sample handlers

A saga that exercises every feature, used in tests, the README demo and the benchmarks:

**`order-fulfilment` workflow**
`reserve-inventory` → `charge-payment` → (`create-shipment` ∥ `send-confirmation`) → `notify-warehouse` (join).
Compensations: `release-inventory`, `refund-payment`, `cancel-shipment`. `send-confirmation` has none.
A conditional branch `fraud-review` runs only when `charge-payment` output says `riskScore > 70` (structured `GT` condition).

**Demo handlers** (profile `demo`, package `execution.worker.demo`): all take `{ "failAttempts": n, "delayMs": m, "failPermanently": bool }` in the payload, so tests and demos can inject retries, delays and permanent failures deterministically. They perform **no real side effects**; they record calls to an in-memory ledger that tests inspect to prove idempotent behaviour and compensation order.

**Demo operations (`docs/demo.md`):** happy path, retry with backoff, worker killed mid-job (process kill of a worker JVM), duplicate submission, tenant flood versus small tenant (Phase 6), compensation after failure, event stream read from Kafka (Phase 7).

---

## 6. Open design questions — resolved

| Question | Decision |
|---|---|
| Does lease expiry consume an attempt? | Yes (counts at claim). Graceful `release` does not (decrements). |
| Can an owner with an expired lease still complete? | Yes, if its fencing token is still current and the job is still `RUNNING`. |
| Does `cancel` overwrite a finished job? | Never. Terminal jobs return 409. Completion beats cancellation when they race. |
| How are dead letters reprocessed? | New job, idempotency key derived from the dead-letter id; original stays `FAILED`. |
| Step output size | Output is the job `result`, same 256 KB limit. |
| Can a workflow step start another workflow? | No (out of scope for v1). |
| Scheduled / cron workflows | Out of scope for v1. `scheduledAt` for single jobs only. |
| Per-handler timeouts | Yes (Section 3), enforced by cancel + interrupt; fencing is the real protection. |
| Retry of failed workflow from the failed step | Out of scope for v1 (only manual compensation retry in Phase 5). |
| Multi-region, sharding, partitioned tables | Out of scope; revisit only with measured limits. |
| Job history retention | Keep forever in v1; document growth and mention partitioning as future work. |
| Phase 9 | Only **9a** (separate processes by role). 9b/9c are closed until `docs/performance.md` shows a measured need and the README non-goal text is updated. |

---

## 7. Inputs only you can provide

1. Commit this file (approves P1–P14 and everything above), or edit any line you disagree with.
2. Confirm the README says Weftline is a learning/portfolio implementation of guarantees that Quartz, JobRunr, db-scheduler and Temporal already provide (workflow.md Section 0.1).
3. Rename `README_1.md` to `README.md` in the repo.
4. Confirm your machine can run Docker (Testcontainers and Compose need it).

---

## Change log

| Date | Change | By |
|---|---|---|
| 2026-12-07 | Initial recommended decisions | proposed |
