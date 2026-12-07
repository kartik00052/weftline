# WEFTLINE — MASTER ENGINEERING WORKFLOW

> **Document type:** Master implementation specification  
> **Project:** Weftline  
> **Category:** Durable Job and Workflow Execution Engine  
> **Architecture:** Modular Monolith  
> **Implementation status:** Not started  
> **Primary language:** Java 21  
> **Framework:** Spring Boot  
> **Build system:** Maven  
> **Source of truth:** PostgreSQL  
> **Revision:** v2 — adds sections marked **[v2]**; read Section 0 first

---

# 0. [v2] REVISION NOTES, VERDICT, AND DECISIONS REQUIRING APPROVAL

> This is revision 2 of the master workflow. **Everything in v1 is kept.** New or changed text is marked **[v2]** in its heading so a reviewer can find it.
> Sections 1–17 are the v1 contract plus v2 additions. Appendices A–D at the end are new.

## 0.1 [v2] Verdict: is this the right way to build Weftline?

**Yes, with fixes.** A modular monolith on PostgreSQL (`SELECT ... FOR UPDATE SKIP LOCKED` claiming, leases, fencing tokens, outbox) is the right design for this scope. It keeps all authoritative state in one transactional store, which is exactly what claiming, fencing and atomic workflow transitions need. Kafka, tenant fairness and sagas are correctly delayed.

What v1 did well: strict phase gating, persist-before-execute, never claiming exactly-once, real-database concurrency tests, honest reporting rules.

What v1 left open (and v2 fixes):

| # | Gap in v1 | Risk if left open | v2 fix |
|---|---|---|---|
| G1 | Module boundaries are described but not **enforced**, and the dependency arrows in the diagram do not match real dependencies (e.g. `job → workflow`) | Boundaries erode; later extraction becomes impossible | Section 4.2–4.6: public-API-vs-internal rule, allowed-dependency table, ArchUnit test |
| G2 | Who owns the `jobs` table when `execution` claims it and `job` owns its status? | Two modules write the same table | Section 4.3: `job` owns all SQL on `jobs`; `execution` uses `JobExecutionPort` |
| G3 | Idempotency "policy" is never defined | Duplicate jobs or silent payload mismatches | Section 7.9: key scope, request hash, 201/200/409 behaviour |
| G4 | Fencing is introduced only in Phase 2 | Phase 1 completion can overwrite newer results after a restart | Section 10.6: fence from the first claim |
| G5 | Lease expiry uses an unspecified clock | Clock skew between app nodes causes premature or late recovery | Section 10.7: database time (`now()`) only |
| G6 | How a finished job advances its workflow is unspecified | Workflow stalls if the process dies between job commit and workflow update | Phase 4 guide: after-commit trigger + periodic reconciler, idempotent `advance()` |
| G7 | No `result` column on jobs, yet conditions depend on step output | Conditional steps cannot be built | Section 7.9 |
| G8 | Conditions: "explicitly supported rules" undefined | Pressure to use SpEL/scripts (remote code execution) | Phase 4 guide: structured JSON predicates only |
| G9 | Compensation order for parallel branches undefined | Wrong or unsafe compensation | Phase 5 guide: children-first algorithm |
| G10 | Fairness algorithm undefined; naive SQL scans all pending jobs | Slow claims or starvation | Phase 6 guide: tenant virtual-time table with per-tenant caps |
| G11 | Outbox ordering and multi-instance relay undefined | Reordered or duplicated Kafka events | Phase 7 guide |
| G12 | No per-file guide, no SQL/Java skeletons | Agent improvises | Per-phase "Implementation guide" sections |
| G13 | You asked for "modular monolith, then microservices"; v1 forbids microservices entirely and has no extraction path | No plan for the second half | Phase 9 (gated): deployment roles first, service extraction only with a measured reason |
| G14 | README links `docs/architecture.md`, `docs/schema.md`, `docs/testing.md`; none exist and no phase creates them. README was uploaded as `README_1.md` | Broken links, no schema reference | Phase 0 creates them; rename to `README.md` in the repo |
| G15 | No CI, Maven wrapper, `.gitignore`, `.env.example` | Unreproducible builds | Phase 0 guide |

Alternatives considered (so the README can state them honestly): Quartz, JobRunr, db-scheduler, Spring Batch and Temporal already solve parts of this. Weftline is justified as a project whose goal is to **implement and verify** those guarantees, not because those tools are inadequate. State this in the README.

## 0.2 [v2] Proposed changes to v1 (human must approve; record the answer in `status.md`)

v1 says state machines and architecture must not change silently. These are therefore **proposals**. Until the human answers, agents implement v1 behaviour and note the open decision. **Default if the human says "adopt all": adopt every row.**

| ID | Proposal | Reason |
|---|---|---|
| P1 | Fence from day one: the Phase 1 claim already sets `lease_owner`, `lease_expires_at`, increments `fencing_token`; Phase 1 completion is a fenced conditional update. Heartbeats, recovery and retries still wait for Phase 2. | Phase 2 becomes additive; no unsafe window |
| P2 | All lease, backoff and `available_at` times are computed by PostgreSQL `now()`, never by the JVM clock | Clock skew |
| P3 | `retry` owns **policy only** (no tables); the `dead_letters` table and its transitions are owned by `job` | One module owns each table |
| P4 | Workers claim only job types they have handlers for (`job_type IN (...)`) | Mixed-version or specialised worker fleets |
| P5 | Add `jobs.result jsonb`, `jobs.request_hash`, `jobs.cancel_requested_at`; cancellation of a running job is a flag, not a new state | Conditions need results; keeps the state machine small |
| P6 | Workflow advancement runs **after commit** of the job transition, with an idempotent `advance()` and a periodic reconciler | Avoids lock-order deadlocks and coupling job completion to workflow bugs |
| P7 | Split workflow terminal states: `FAILED` (forward failure, no compensation needed/configured) vs `COMPENSATION_FAILED` (needs manual intervention). v1 reuses `FAILED` for both. | Operators must distinguish them (v1 itself demands this in Phase 5) |
| P8 | Add attempt status `RELEASED` for jobs handed back during graceful shutdown | Shutdown is neither failure nor lease expiry |
| P9 | Add ArchUnit (test scope) to enforce module boundaries | G1 |
| P10 | Fairness via `tenant_scheduling` table (weighted virtual time) plus optional per-tenant concurrency cap | G10 |
| P11 | Outbox relay: one active relay per cluster, chosen by a PostgreSQL advisory lock | Per-workflow ordering |
| P12 | Add Phase 9 (optional, gated). It conflicts with README non-goals ("distributed microservices platform"), so README must be updated if it is ever opened. | G13 |
| P13 | Conditions are structured JSON predicates; add `joinPolicy` (`ALL_SUCCEEDED` default, `AT_LEAST_ONE_SUCCEEDED`) | Branch-and-join workflows |
| P14 | Dead-letter reprocess creates a **new** job linked to the original; the original stays `FAILED` | Preserves history |

---

# 1. PURPOSE OF THIS DOCUMENT

This document defines the complete engineering scope, architecture, implementation sequence, development rules and acceptance criteria for Weftline.

It is intended for:

- Human developers.
- AI coding agents.
- Code reviewers.
- Future contributors.

Any coding agent working on this repository MUST read this document before implementing or modifying project functionality.

This document is the primary implementation contract.

The objective is to build a reliable, persistent and concurrency-safe job execution and workflow orchestration engine.

The objective is NOT to create a simple background task executor or a CRUD application.

Every implementation decision should contribute to one or more of these engineering goals:

1. Durability.
2. Concurrency safety.
3. Failure recovery.
4. Execution reliability.
5. Workflow orchestration.
6. Scheduling fairness.
7. Observability.
8. Testability.

---

# 2. PROJECT DEFINITION

Weftline is a backend infrastructure system that allows applications to submit background jobs and multi-step workflows through REST APIs.

The system persists execution requests in PostgreSQL and executes them through managed worker processes.

It provides:

- Persistent job submission.
- Atomic job claiming.
- Concurrent worker execution.
- Job lifecycle management.
- Execution-attempt tracking.
- Automatic retries.
- Dead-letter handling.
- Worker leases and heartbeats.
- Expired-lease recovery.
- Fencing tokens.
- DAG-based workflow execution.
- Conditional workflow steps.
- Saga compensation.
- Tenant-fair scheduling.
- Append-only workflow execution history.
- Transactional outbox publishing.
- Operational monitoring.

Weftline should remain independently useful as a job execution engine even before workflow orchestration is implemented.

---

# 3. CORE ARCHITECTURAL DECISIONS

These decisions are established and must not be changed casually.

| Decision | Required approach |
|---|---|
| Architecture | Modular monolith |
| Language | Java 21 |
| Framework | Spring Boot |
| Build | Maven |
| Database | PostgreSQL |
| Persistence | Spring Data JPA and Spring JDBC where necessary |
| Schema management | Flyway |
| Job queue | PostgreSQL |
| Atomic claiming | SELECT FOR UPDATE SKIP LOCKED |
| Worker execution | Managed ExecutorService or Spring-managed executors |
| Reliability | At-least-once execution |
| Ownership | Leases, heartbeats and fencing tokens |
| Workflow model | Directed acyclic graph |
| Compensation | Saga-style compensation |
| Scheduling | Tenant-aware fair scheduling |
| Event history | Append-only workflow events |
| Event publishing | Transactional outbox |
| Message broker | Kafka, introduced in a later phase |
| Metrics | Micrometer |
| Health | Spring Boot Actuator |
| Integration tests | Testcontainers |
| Local infrastructure | Docker Compose (compose.yaml) |

## 3.1 PostgreSQL is the source of truth

PostgreSQL must own all authoritative execution state.

This includes:

- Jobs.
- Workflows.
- Workflow steps.
- Job attempts.
- Worker leases.
- Workflow events.
- Dead-letter records.
- Outbox messages.

The system must not rely on an in-memory queue as the authoritative source of pending jobs.

In-memory data structures may be used for local worker coordination, but losing them must not lose submitted work.

## 3.2 No Redis or RabbitMQ

Do not introduce Redis or RabbitMQ into Weftline.

PostgreSQL is the primary job coordination mechanism.

PostgreSQL `LISTEN/NOTIFY` may be introduced to wake idle workers in a later optimization, but it must never become the source of truth or the only mechanism for discovering pending jobs.

## 3.3 Kafka is a later-stage dependency

Kafka must not be introduced during the initial job engine implementation.

It is introduced only after:

- Job execution works.
- Job recovery works.
- Workflow execution works.
- Outbox records are persisted transactionally.
- Outbox publishing behavior is tested.

---

# 4. HIGH-LEVEL ARCHITECTURE

```text
                   CLIENT / API GATEWAY
                            |
                            | REST
                            v
                 +-----------------------+
                 |     Spring Boot       |
                 |                       |
                 |          api          |
                 |           |           |
                 |           v           |
                 |          job          |
                 |           |           |
                 |           v           |
                 |        workflow       |
                 |       /        \      |
                 |    graph       saga   |
                 |           |           |
                 |           v           |
                 |       execution      |
                 |    /       |      \   |
                 | scheduler worker recovery
                 |    leasing / fencing  |
                 |           |           |
                 |           v           |
                 |         retry         |
                 |           |           |
                 |           v           |
                 |         outbox        |
                 +-----------|-----------+
                             |
                             v
                        PostgreSQL
                             |
                             v
                       Outbox Relay
                             |
                             v
                           Kafka
```

## 4.1 Module responsibilities

### `api`

Responsible for:

- REST controllers.
- Request DTOs.
- Response DTOs.
- Input validation.
- HTTP exception mapping.
- API-level orchestration.
- API documentation.

Must not contain:

- SQL queries.
- Worker execution logic.
- Scheduling algorithms.
- Direct database entity manipulation from controllers.

### `job`

Responsible for:

- Job domain model.
- Job creation.
- Job submission.
- Job persistence.
- Job status transitions.
- Job idempotency.
- Job cancellation rules.
- Job retrieval.
- Job execution metadata.

### `workflow`

Responsible for:

- Workflow definitions.
- Workflow executions.
- Workflow steps.
- DAG representation.
- DAG validation.
- Dependency resolution.
- Conditional branches.
- Workflow state transitions.
- Saga compensation.
- Workflow event generation.

Sub-responsibilities:

- `workflow.graph`
- `workflow.saga`

### `execution`

Responsible for:

- Job scheduler.
- Job claiming.
- Worker pool.
- Worker lifecycle.
- Lease management.
- Heartbeats.
- Fencing tokens.
- Expired-lease recovery.
- Execution coordination.
- Graceful worker shutdown.
- Tenant-fair claiming.

Sub-responsibilities:

- `execution.scheduler`
- `execution.worker`
- `execution.leasing`
- `execution.recovery`

### `retry`

Responsible for:

- Retry policies.
- Maximum attempt configuration.
- Exponential backoff.
- Jitter.
- Next execution time.
- Permanent failure handling.
- Dead-letter processing.

### `outbox`

Responsible for:

- Outbox persistence.
- Event serialization.
- Event publication.
- Publication status.
- Retry of failed publication.
- Duplicate-safe event identification.

Do not create unnecessary modules for logging, metrics, configuration or analytics.

## 4.2 [v2] Public API versus internals (the rule that makes the monolith modular)

Each logical module is one Java package: `com.weftline.<module>`.

- **Classes directly in the module's root package are its public API** (facade/port interfaces, view records, command records, events, exceptions). Other modules may use only these.
- **Every sub-package (`internal`, `graph`, `saga`, `scheduler`, `worker`, `leasing`, `recovery`, `persistence`, ...) is private to the module.** No other module may reference a class in a sub-package.
- Public API types must be immutable records/enums/interfaces. **Never expose JPA entities, JDBC row mappers or Spring `@Repository` beans** across a module boundary.
- This convention matches v1's sub-module names (`workflow.graph`, `workflow.saga`, `execution.scheduler`, ...) and is enforced by a test (4.6).

## 4.3 [v2] Allowed dependencies (arrows mean "may import the public API of")

The v1 diagram is a conceptual flow, not a dependency graph. Real dependencies:

```text
api ───────► job, workflow            (controllers call facades only)
workflow ──► job, outbox              (creates jobs for steps; writes outbox rows)
execution ─► job, retry               (claims/finishes jobs through JobExecutionPort)
job ───────► retry                    (asks RetryPolicy what to do after a failure)
outbox ────► (nothing)                (Kafka + JDBC only)
retry ─────► (nothing)                (pure logic)
```

- **No cycles.** `job` never imports `workflow` or `execution`.
- `job` owns **all SQL against `jobs`, `job_attempts`, `dead_letters`.** `execution` owns threads, loops and timers, not SQL on those tables.
- `workflow` owns `workflows`, `workflow_steps`, `workflow_dependencies`, `workflow_events`. `outbox` owns `outbox_events` (and writes them only through `OutboxWriter.append(...)`, called inside the caller's transaction).
- `workflow` learns about finished jobs through a published `JobTerminatedEvent` (defined in `job`'s root package) — `workflow` imports `job`, never the reverse.
- Shared code lives in `com.weftline.shared` (ids, tenant context, small exceptions) and `com.weftline.config` (`@ConfigurationProperties`). Keep both tiny; no business logic.

## 4.4 [v2] Public contracts between modules (write these exact shapes first)

| Module | Public types (root package) | Purpose |
|---|---|---|
| `job` | `JobFacade`, `SubmitJobCommand`, `JobView`, `JobStatus`, `JobPage` | Submit/get/list/cancel (used by `api`, `workflow`) |
| `job` | `JobExecutionPort`, `ClaimedJob`, `HeartbeatResult`, `FailureInfo`, `StaleOwnershipException` | Claim/heartbeat/finish (used only by `execution`) |
| `job` | `JobTerminatedEvent` (jobId, tenantId, finalStatus) | Spring application event, published after commit |
| `retry` | `RetryPolicy`, `RetryDecision`, `PermanentFailureException`, `RetryableFailureException` | Pure decisions + exception types handlers throw |
| `workflow` | `WorkflowFacade`, `CreateWorkflowCommand`, `WorkflowView`, `WorkflowStatus`, `StepView` | Used by `api` |
| `outbox` | `OutboxWriter`, `OutboxMessage` | Append a message in the caller's transaction |
| `execution` | none required | Self-contained runtime |

## 4.5 [v2] Package layout (single Maven module)

```text
src/main/java/com/weftline/
├── WeftlineApplication.java
├── config/              WeftlineProperties.java (record, @ConfigurationProperties)
├── shared/              TenantId.java, TenantContext.java, JsonSupport.java
├── api/                 controller/, dto/, error/ApiExceptionHandler.java, security/ApiKeyFilter.java
├── job/                 (public API) + domain/, application/, persistence/
├── workflow/            (public API) + graph/, saga/, domain/, application/, persistence/
├── execution/           scheduler/, worker/, leasing/, recovery/
├── retry/               (public API only; pure logic)
└── outbox/              (public API) + persistence/, relay/, kafka/
```

## 4.6 [v2] Enforcement: architecture test (Phase 0, runs in every build)

`src/test/java/com/weftline/architecture/ModuleBoundariesTest.java` — verify the ArchUnit API against the installed version before use.

```java
package com.weftline.architecture;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import java.util.List;
import org.junit.jupiter.api.Test;

class ModuleBoundariesTest {

    private static final List<String> MODULES = List.of("job", "workflow", "execution", "retry", "outbox");
    private static final JavaClasses CLASSES = new ClassFileImporter()
            .withImportOption(new ImportOption.DoNotIncludeTests())
            .importPackages("com.weftline");

    @Test
    void subPackagesAreInternalToTheirModule() {
        for (String m : MODULES) {
            DescribedPredicate<JavaClass> internal = resideInAPackage("com.weftline." + m + "..")
                    .and(DescribedPredicate.not(resideInAPackage("com.weftline." + m)));
            noClasses().that().resideOutsideOfPackage("com.weftline." + m + "..")
                    .should().dependOnClassesThat(internal)
                    .because("only the root package of '" + m + "' is its public API")
                    .check(CLASSES);
        }
    }

    @Test
    void jobDoesNotDependOnWorkflowOrExecution() {
        noClasses().that().resideInAPackage("com.weftline.job..")
                .should().dependOnClassesThat().resideInAnyPackage("com.weftline.workflow..", "com.weftline.execution..")
                .check(CLASSES);
    }

    @Test
    void modulesAreFreeOfCycles() {
        slices().matching("com.weftline.(*)..").should().beFreeOfCycles().check(CLASSES);
    }

    @Test
    void apiDoesNotTouchPersistence() {
        noClasses().that().resideInAPackage("com.weftline.api..")
                .should().dependOnClassesThat().resideInAnyPackage("..persistence..", "org.springframework.jdbc..")
                .check(CLASSES);
    }
}
```
Add more rules from 4.3 as modules appear (for example `outbox` and `retry` import no other Weftline module).

## 4.7 [v2] Transaction and lock-order rules (prevent deadlocks)

1. **Claim, heartbeat, complete, fail, recover are each one short transaction** touching only `jobs`/`job_attempts`/`dead_letters`.
2. Workflow transactions lock the **workflow row first** (`SELECT ... FOR UPDATE`), then steps, then call `JobFacade`. Job-module transactions **never** lock workflow rows.
3. Because of (2), a job finishing never calls into `workflow` inside its own transaction (see P6).
4. Never call Kafka, HTTP, or a job handler inside a database transaction.
5. Spring `@Transactional` goes on application services only (never controllers, never repositories used for claiming).
6. Set `spring.jpa.open-in-view=false`.

## 4.8 [v2] Deployment roles (monolith, still one codebase)

A single property `weftline.role` (`all` default, `api`, `worker`, `relay`) switches which beans start. This lets API nodes, worker nodes and the outbox relay scale independently **before any microservice exists** (Phase 9a). Default `all`; the monolith still runs unchanged in development.

---

---

# 5. DEVELOPMENT RULES — STRICT

These rules apply to every implementation task.

## Rule 1: Follow the development phases

Implementation must follow the phases in Section 8.

Do not begin a later phase until the previous phase meets its acceptance criteria.

For example:

- Do not implement DAG workflows before the job engine works.
- Do not implement saga compensation before workflow execution works.
- Do not introduce Kafka before the transactional outbox is ready.
- Do not implement tenant fairness before basic job claiming is correct.

## Rule 2: Inspect before modifying

Before changing any code:

1. Inspect the existing project structure.
2. Read the relevant source files.
3. Read `README.md`.
4. Read this `workflow.md`.
5. Read `status.md` if it exists.
6. Identify the existing implementation and its tests.
7. Determine the smallest correct change.

Never assume that a feature is missing without inspecting the repository.

Never replace existing working code simply because a different implementation is preferred.

## Rule 3: Do not generate the entire project at once

Implement one coherent feature at a time.

Each implementation task must include:

- Purpose.
- Design decision.
- Files affected.
- Implementation.
- Tests.
- Verification.
- Documentation updates when necessary.

Do not generate hundreds of lines of unrelated code in one step.

## Rule 4: Preserve modular boundaries

Business logic must not be coupled to REST controllers, database implementation details or thread management.

Use clear separation between:

- Domain.
- Application services.
- Infrastructure.
- API.

Avoid circular dependencies between modules.

The `job` module must not directly control worker thread execution.

The `execution` module must coordinate execution using defined application-level interfaces.

The `workflow` module must own workflow dependency and transition rules.

## Rule 5: Do not overengineer

Do not introduce:

- Unnecessary design patterns.
- Generic frameworks for hypothetical future requirements.
- Premature microservices.
- Unnecessary interfaces for every class.
- Multiple message brokers.
- Unnecessary caching.
- Unnecessary abstractions around simple operations.

Use interfaces when they provide meaningful separation, testability or replaceable infrastructure boundaries.

## Rule 6: Database correctness is mandatory

Every database operation involving execution state must be designed with concurrency and transaction boundaries in mind.

Do not assume that Java-level synchronization protects a shared PostgreSQL database across multiple application instances.

Use database-level concurrency control where required.

## Rule 7: Never claim exactly-once execution

The engine provides at-least-once execution.

A job can execute again if a worker completes an external side effect but crashes before recording successful completion.

Job handlers should be idempotent where possible.

Document this behavior clearly.

## Rule 8: Test failure scenarios

A successful execution test is insufficient.

Test:

- Concurrent workers.
- Application restart.
- Worker crash.
- Lease expiration.
- Stale worker updates.
- Retry exhaustion.
- Database transaction failures.
- Duplicate submissions.
- Duplicate event delivery.

## Rule 9: Keep documentation synchronized

When architecture, APIs, database schemas or implementation decisions change:

- Update the relevant documentation.
- Update `status.md`.
- Update this workflow only when the approved project specification itself changes.

Do not silently change the architecture.

## Rule 10: Report honestly

Never claim that a test passed unless it was actually executed.

Never claim that a feature is complete when it is only partially implemented.

Clearly distinguish:

- Implemented.
- Tested.
- Partially implemented.
- Planned.
- Blocked.

---

# 6. REQUIRED ENGINEERING STANDARDS

## 6.1 Java standards

- Use Java 21.
- Prefer clear, readable code.
- Use records for suitable immutable DTOs.
- Use enums for controlled state values.
- Use meaningful class and method names.
- Avoid excessively large service classes.
- Use constructor injection.
- Avoid field injection.
- Handle exceptions explicitly.
- Use appropriate logging levels.
- Avoid logging credentials or sensitive data.
- Avoid unmanaged thread creation.
- Manage executors through Spring lifecycle mechanisms.
- Ensure worker threads shut down gracefully.

## 6.2 Spring Boot standards

- Use Spring Boot dependency injection.
- Use configuration properties for configurable values.
- Avoid hardcoded environment-specific settings.
- Separate controllers from application services.
- Use Jakarta Validation for request validation.
- Use centralized exception handling.
- Use Spring transactions at appropriate application boundaries.
- Use Actuator for health endpoints.
- Avoid exposing internal implementation details through API responses.

## 6.3 Maven standards

- Keep dependencies minimal.
- Use Spring Boot dependency management.
- Avoid unnecessary version overrides.
- Use Maven profiles only when useful.
- Configure test execution properly.
- Keep builds reproducible.
- Do not add a dependency merely because it is popular.

## 6.4 Database standards

- Use Flyway for schema migrations.
- Never rely on Hibernate schema auto-update in production-oriented configuration.
- Use explicit database constraints.
- Add indexes based on query patterns.
- Use transactions intentionally.
- Keep transactions short.
- Avoid holding row locks while executing long-running jobs.
- Use UTC for persisted timestamps.
- Use appropriate timestamp types.
- Avoid storing authoritative job state only in memory.

## 6.5 API standards

- Use consistent REST resource naming.
- Use request and response DTOs.
- Validate all incoming data.
- Use meaningful HTTP status codes.
- Return consistent error responses.
- Support pagination for potentially large result sets.
- Never expose database entities directly.
- Document API contracts.
- Implement idempotent submission semantics.

---

# 7. CORE DOMAIN MODEL

The following entities describe the intended domain. Their exact fields and relationships must be finalized during the relevant implementation phase.

## 7.1 Job

Represents a durable unit of background work.

Conceptual fields:

- `id`
- `tenant_id`
- `job_type`
- `payload`
- `status`
- `priority`
- `created_at`
- `updated_at`
- `scheduled_at`
- `available_at`
- `attempt_count`
- `max_attempts`
- `idempotency_key`
- `lease_owner`
- `lease_expires_at`
- `heartbeat_at`
- `fencing_token`
- `last_error`

## 7.2 Job Attempt

Represents an individual execution attempt for a job.

Conceptual fields:

- `id`
- `job_id`
- `attempt_number`
- `worker_id`
- `status`
- `started_at`
- `finished_at`
- `error_details`
- `fencing_token`

A job may have multiple attempts.

Never overwrite previous attempt history.

## 7.3 Workflow

Represents an execution containing multiple dependent steps.

Conceptual fields:

- `id`
- `tenant_id`
- `workflow_type`
- `status`
- `definition`
- `created_at`
- `started_at`
- `completed_at`
- `updated_at`

## 7.4 Workflow Step

Represents one executable node inside a workflow.

Conceptual fields:

- `id`
- `workflow_id`
- `step_key`
- `job_id`
- `status`
- `step_type`
- `configuration`
- `created_at`
- `started_at`
- `completed_at`

## 7.5 Workflow Dependency

Represents a dependency relationship between workflow steps.

Conceptual fields:

- `id`
- `workflow_id`
- `parent_step_id`
- `child_step_id`
- `dependency_type`

The workflow graph must be acyclic.

## 7.6 Workflow Event

Represents an immutable record of an important workflow transition or execution event.

Conceptual fields:

- `id`
- `workflow_id`
- `step_id`
- `event_type`
- `event_data`
- `occurred_at`
- `sequence_number`

Events must not be modified to rewrite execution history.

## 7.7 Dead Letter

Represents a job that has permanently exhausted its allowed execution attempts or cannot proceed under the configured failure policy.

Conceptual fields:

- `id`
- `job_id`
- `failure_reason`
- `attempt_count`
- `created_at`
- `resolved_at`
- `resolution_status`

## 7.8 Outbox Event

Represents an event that has been committed to PostgreSQL but has not necessarily been published to Kafka.

Conceptual fields:

- `id`
- `aggregate_type`
- `aggregate_id`
- `event_type`
- `payload`
- `created_at`
- `published_at`
- `status`
- `attempt_count`

The actual schema must use appropriate constraints, indexes and foreign keys.

Do not blindly implement these conceptual fields without considering query patterns, state transitions and transaction boundaries.

## 7.9 [v2] Schema decisions and additions to the conceptual model

**General:** primary keys are `uuid` (`gen_random_uuid()`, built into PostgreSQL 13+; verify the chosen version). All timestamps are `timestamptz` in UTC. `tenant_id` is `text` (≤128 chars), supplied by the trusted gateway. Use `CHECK` constraints for status values and counters. JSON columns are `jsonb`.

**Added `jobs` columns beyond v1's list:** `request_hash text`, `result jsonb`, `cancel_requested_at timestamptz`, `started_at`, `finished_at`.

**Job states (final set):** `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`. A dead-lettered job is `FAILED` plus a `dead_letters` row. Retry waiting is `PENDING` with a future `available_at` (no separate retry state).

| From | To | Trigger |
|---|---|---|
| PENDING | RUNNING | claim (fencing token +1, attempt_count +1) |
| PENDING | CANCELLED | cancel before claim |
| RUNNING | SUCCEEDED | fenced completion |
| RUNNING | PENDING | retry scheduled, lease recovered, or released at shutdown |
| RUNNING | FAILED | permanent failure or attempts exhausted (+ dead letter) |
| RUNNING | CANCELLED | cooperative cancel acknowledged by the owner |
| SUCCEEDED, FAILED, CANCELLED | — | terminal; no transitions out |

Any other transition is rejected. The transition table lives in one class (`JobStateMachine`) and is unit-tested exhaustively (every pair).

**Attempt counting:** `attempt_count` increments **at claim time**, so attempts lost to lease expiry count against `max_attempts`. This stops a poison job that kills the JVM from retrying forever.

**Idempotency policy (decided here; document in the API docs):**

| Situation | Behaviour |
|---|---|
| No idempotency key | No de-duplication |
| Key supplied (header `Idempotency-Key`), scope `(tenant_id, key)` | Unique index enforces one logical job |
| Same key, same `request_hash` | Return the existing job, HTTP **200**, header `Idempotent-Replayed: true` |
| Same key, different `request_hash` | HTTP **409**, error code `IDEMPOTENCY_KEY_REUSED` |
| First submission | HTTP **201** with `Location` |
| Concurrent identical submissions | `INSERT ... ON CONFLICT DO NOTHING`; the loser reads the committed row |

`request_hash` = SHA-256 of canonical JSON of `{jobType, payload, priority, scheduledAt, maxAttempts}`. Keys live as long as the job row (no TTL in v1; document it).

**Workflow additions:** `workflows.failure_reason text`, `workflows.next_event_seq bigint`, `workflows.cancel_requested_at`, `workflows.idempotency_key/request_hash`; steps get `job_type`, `join_policy`, `compensation_config jsonb`, `compensation_status`, `compensation_job_id`, `output jsonb` (copied from the job result).

---

---

# 8. IMPLEMENTATION ROADMAP

The project must be implemented in the following order.

---

# PHASE 0 — PROJECT FOUNDATION

**Goal:** Establish a clean, reproducible Spring Boot project.

### Scope

- [ ] Inspect existing repository.
- [ ] Confirm Java 21 configuration.
- [ ] Confirm Spring Boot configuration.
- [ ] Confirm Maven build.
- [ ] Establish package structure.
- [ ] Configure application properties.
- [ ] Configure environment variables.
- [ ] Configure PostgreSQL connectivity.
- [ ] Integrate Flyway.
- [ ] Configure basic logging.
- [ ] Add initial database migration.
- [ ] Create Docker configuration (`compose.yaml` and `Dockerfile`).
- [ ] Create basic health endpoint.
- [ ] Configure basic unit testing.

### Expected structure

```text
weftline/
|
├── src/
│   ├── main/
│   │   ├── java/com/weftline/
│   │   │   ├── WeftlineApplication.java
│   │   │   ├── api/
│   │   │   ├── job/
│   │   │   ├── workflow/
│   │   │   ├── execution/
│   │   │   ├── retry/
│   │   │   └── outbox/
│   │   |
│   │   └── resources/
│   │       ├── application.yml
│   │       └── db/migration/
│   |
│   └── test/
|
├── compose.yaml
├── Dockerfile
├── pom.xml
├── README.md
├── workflow.md
└── status.md
```

This is a suggested initial structure. Adjust it only when there is a clear reason.

### Acceptance criteria

- [ ] Maven build succeeds.
- [ ] Spring Boot application starts.
- [ ] PostgreSQL connection succeeds.
- [ ] Flyway migration executes.
- [ ] Application health endpoint responds.
- [ ] Configuration does not depend on hardcoded credentials.
- [ ] Basic automated test passes.

**Do not implement job execution yet.**

## [v2] Phase 0 — Implementation guide (file by file)

Paths are relative to the repository root. Do tasks in this order; each is one small commit.

| # | File | What to write | Verify |
|---|---|---|---|
| 0.1 | `pom.xml` + Maven wrapper (`mvnw`, `mvnw.cmd`, `.mvn/`) | Spring Boot parent (latest stable line that supports Java 21; **record the exact version in `status.md`, do not copy versions from memory**); `<java.version>21</java.version>`; dependencies: `web`, `validation`, `data-jpa`, `jdbc`, `actuator`, PostgreSQL driver, Flyway core **plus the Flyway PostgreSQL module** (separate artifact in recent Flyway majors); test: `spring-boot-starter-test`, Testcontainers (PostgreSQL) and Spring Boot Testcontainers support, ArchUnit (P9). Add `maven-enforcer` rule requiring Java 21. | `./mvnw -B clean verify` |
| 0.2 | `.gitignore`, `.env.example`, `.editorconfig` | Ignore `target/`, IDE files, `.env`. `.env.example` lists variable **names only**: `WEFTLINE_DB_URL`, `WEFTLINE_DB_USER`, `WEFTLINE_DB_PASSWORD`, `WEFTLINE_API_KEY`. | `git status` shows no secrets |
| 0.3 | `src/main/java/com/weftline/WeftlineApplication.java` | `@SpringBootApplication` + `@ConfigurationPropertiesScan`. Nothing else. | app starts |
| 0.4 | `src/main/resources/application.yml` | Datasource from the env vars above; `spring.jpa.hibernate.ddl-auto: validate`; `spring.jpa.open-in-view: false`; `spring.flyway.enabled: true`; `server.shutdown: graceful`; `spring.lifecycle.timeout-per-shutdown-phase: 30s`; `management.endpoints.web.exposure.include: health,info`; `management.endpoint.health.probes.enabled: true`; `weftline.*` defaults (below). No credentials in the file. | start with env vars set |
| 0.5 | `config/WeftlineProperties.java` | Typed, validated configuration (snippet below). | unit test binds sample yaml |
| 0.6 | Package skeleton | Create the packages from 4.5. Add `package-info.java` with a one-line purpose per module. No classes yet. | build passes |
| 0.7 | `src/main/resources/db/migration/V1__baseline.sql` | Comment-only baseline. If Flyway rejects an empty migration, use `SELECT 1;`. **Do not create business tables here.** | `flyway_schema_history` has 1 row |
| 0.8 | `compose.yaml` | Service `postgres` (pin an explicit tag, e.g. major version 16 — verify availability), env from `.env`, named volume, `healthcheck` using `pg_isready`, published port 5432. No Kafka yet. | `docker compose config -q` and `docker compose up -d` |
| 0.9 | `Dockerfile` | Multi-stage: Maven build stage, JRE 21 runtime stage, non-root user, `ENTRYPOINT ["java","-jar","app.jar"]`. | `docker build .` |
| 0.10 | `src/test/java/.../WeftlineApplicationTests.java` | Context loads against a Testcontainers PostgreSQL and Flyway runs. | `./mvnw verify` |
| 0.11 | `.../architecture/ModuleBoundariesTest.java` | Section 4.6. | passes (trivially, no classes yet) |
| 0.12 | `.github/workflows/ci.yml` | JDK 21, `./mvnw -B verify` (the runner provides Docker for Testcontainers). | CI green |
| 0.13 | `docs/architecture.md`, `docs/schema.md`, `docs/testing.md` | README links to these. Copy the relevant sections of this file (modules 4.x, schema 7.9, testing Section 12) and keep them in sync. Rename `README_1.md` → `README.md` in the repo. | links resolve |
| 0.14 | `status.md` | Update with versions used, decisions P1–P14, and next task. | — |

```java
// config/WeftlineProperties.java
package com.weftline.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "weftline")
public record WeftlineProperties(
        @NotNull String role,                 // all | api | worker | relay
        @Valid @NotNull Worker worker,
        @Valid @NotNull Lease lease,
        @Valid @NotNull Retry retry) {

    public record Worker(@Min(1) int poolSize, @NotNull Duration pollInterval, @Min(1) int claimBatchSize) {}
    public record Lease(@NotNull Duration duration, @NotNull Duration heartbeatInterval) {}   // heartbeat < duration / 3
    public record Retry(@Min(1) int defaultMaxAttempts, @NotNull Duration baseDelay, @NotNull Duration maxDelay) {}
}
```

**Acceptance (v1 criteria plus):** `ModuleBoundariesTest` and the context test pass in CI; no secret in git history; `docker compose up` gives a healthy database; `GET /actuator/health` returns `UP`.

---

---

# PHASE 1 — DURABLE JOB ENGINE

**Goal:** Build the first functioning version of Weftline.

This is the most important foundational phase.

### 1. Job persistence

- [ ] Define the Job domain model.
- [ ] Create the initial jobs database table.
- [ ] Configure Flyway migration.
- [ ] Add required indexes and constraints.
- [ ] Implement job persistence.
- [ ] Implement job retrieval.
- [ ] Implement job submission service.
- [ ] Implement request and response DTOs.
- [ ] Add input validation.

### 2. Job submission API

Initial endpoint:

`POST /api/v1/jobs`

Responsibilities:

- Validate incoming requests.
- Generate or accept a supported idempotency key.
- Persist the job.
- Return a job identifier.
- Return the initial job state.

The API must never report successful submission before the required database transaction commits.

### 3. Basic job state machine

Initial states:

```text
PENDING
   |
   v
RUNNING
   |
   +----> SUCCEEDED
   |
   +----> FAILED
```

Additional states can be introduced in later phases.

All state transitions must be validated.

Invalid transitions must be rejected.

### 4. Atomic job claiming

Implement PostgreSQL-based concurrent claiming.

Required technique:

`SELECT ... FOR UPDATE SKIP LOCKED`

The claiming process must:

1. Start a short database transaction.
2. Select eligible pending jobs.
3. Lock selected rows.
4. Skip rows already locked by other claimers.
5. Update selected jobs to their claimed/running ownership state.
6. Commit the transaction.
7. Return the claimed jobs to the worker execution layer.

Important:

- Do not execute business logic while holding database row locks.
- Do not hold a transaction open for the duration of a job.
- Do not assume one application instance.
- Do not use Java `synchronized` as the only concurrency mechanism.

### 5. Worker pool

- [ ] Create a managed worker pool.
- [ ] Configure worker count.
- [ ] Implement job dispatching.
- [ ] Implement a job handler abstraction.
- [ ] Implement handler registration.
- [ ] Execute jobs outside the claim transaction.
- [ ] Record execution results.
- [ ] Handle execution exceptions.
- [ ] Implement graceful shutdown.

Workers must execute supported job types through an explicit handler mechanism.

Do not use arbitrary Java reflection to execute untrusted class names or payloads.

### 6. Initial job status API

`GET /api/v1/jobs/{jobId}`

Must return:

- Job identifier.
- Job type.
- Current status.
- Creation timestamp.
- Execution timestamps where applicable.
- Attempt count.
- Last error summary where appropriate.

### Phase 1 acceptance criteria

- [ ] A job can be submitted through REST.
- [ ] The job is persisted in PostgreSQL.
- [ ] A worker can claim and execute it.
- [ ] Successful execution changes the job state.
- [ ] Failed execution is recorded.
- [ ] Multiple workers can claim jobs concurrently.
- [ ] Two valid workers cannot claim the same job simultaneously.
- [ ] Restarting the application does not erase pending jobs.
- [ ] Tests run against PostgreSQL.
- [ ] API documentation is available.

**Phase 1 is the first usable version of Weftline. Do not proceed until these conditions pass.**

## [v2] Phase 1 — Implementation guide (file by file)

**Rules for this phase:** all state transitions on `jobs` use **JDBC** (`NamedParameterJdbcTemplate`), because claiming needs `SKIP LOCKED` and conditional updates. JPA may be used for read models only. Claiming and completing are each a **single SQL statement in a short transaction**. Never call a handler inside a transaction.

### 1A. Database — `src/main/resources/db/migration/V2__create_jobs.sql`

```sql
CREATE TABLE jobs (
    id                  uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           text        NOT NULL,
    job_type            text        NOT NULL,
    payload             jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status              text        NOT NULL,
    priority            integer     NOT NULL DEFAULT 0,
    attempt_count       integer     NOT NULL DEFAULT 0,
    max_attempts        integer     NOT NULL DEFAULT 3,
    idempotency_key     text,
    request_hash        text,
    scheduled_at        timestamptz,
    available_at        timestamptz NOT NULL DEFAULT now(),
    lease_owner         text,
    lease_expires_at    timestamptz,
    heartbeat_at        timestamptz,
    fencing_token       bigint      NOT NULL DEFAULT 0,
    cancel_requested_at timestamptz,
    result              jsonb,
    last_error          text,
    started_at          timestamptz,
    finished_at         timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT jobs_status_chk   CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','CANCELLED')),
    CONSTRAINT jobs_counts_chk   CHECK (attempt_count >= 0 AND max_attempts >= 1 AND fencing_token >= 0),
    CONSTRAINT jobs_running_chk  CHECK (status <> 'RUNNING' OR (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)),
    CONSTRAINT jobs_payload_chk  CHECK (octet_length(payload::text) <= 262144)
);
CREATE UNIQUE INDEX uq_jobs_tenant_idempotency ON jobs (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX idx_jobs_claimable      ON jobs (priority DESC, available_at, created_at) WHERE status = 'PENDING';
CREATE INDEX idx_jobs_tenant_created ON jobs (tenant_id, created_at DESC, id DESC);
```
(The recovery index on `lease_expires_at WHERE status='RUNNING'` is added in Phase 2 with the query that needs it.)

### 1B. File list (in build order)

| # | File (under `src/main/java/com/weftline/`) | What to write |
|---|---|---|
| 1.1 | `job/JobStatus.java` | Enum of the five states. |
| 1.2 | `job/application/JobStateMachine.java` (package-private) | `static boolean canTransition(JobStatus from, JobStatus to)` from the table in 7.9; `assertTransition(...)` throws `IllegalStateTransitionException`. Test every (from,to) pair. |
| 1.3 | `job/SubmitJobCommand.java`, `JobView.java`, `JobPage.java` | Immutable records. `SubmitJobCommand(tenantId, jobType, JsonNode payload, int priority, Integer maxAttempts, Instant scheduledAt, String idempotencyKey)`. |
| 1.4 | `job/JobFacade.java` | `SubmitResult submit(SubmitJobCommand)` (carries `JobView` + `created` boolean), `Optional<JobView> get(tenantId, jobId)`, `JobPage list(tenantId, cursor, limit)`. **Every method takes `tenantId`**; a job of another tenant is "not found". |
| 1.5 | `job/persistence/JobJdbcRepository.java` | `insertIfAbsent(...)` using `INSERT ... ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING id`; `findByTenantAndKey(...)`; `findByIdAndTenant(...)`; `list(...)` with keyset pagination on `(created_at, id)`; the claim and completion statements in 1C. Named constants for SQL; **no string concatenation of values; identifiers are constants**. |
| 1.6 | `job/application/JobSubmissionService.java` | Implements `JobFacade`, `@Transactional`. Compute `request_hash`; insert; on conflict load existing and compare hashes (see 7.9). Validate `maxAttempts` bounds and `jobType` pattern (`^[a-z0-9._-]{1,100}$`). Do **not** validate against handler registry (P4). |
| 1.7 | `job/JobExecutionPort.java` + `ClaimedJob.java` + `StaleOwnershipException.java` | See the interface below. |
| 1.8 | `job/application/JobExecutionService.java` | Implements the port: `claimBatch`, `markSucceeded`, `markFailed` (Phase 1: no retry; sets `FAILED` with `last_error`). Each call is its own `@Transactional` method. Throws `StaleOwnershipException` when 0 rows updated. |
| 1.9 | `execution/worker/JobHandler.java`, `JobContext.java`, `JobHandlerRegistry.java` | Handler contract and registry (below). Registry fails startup on duplicate `jobType`. Unknown types are **never** executed (no reflection, no class names from payloads). |
| 1.10 | `execution/worker/WorkerPool.java` | `SmartLifecycle` bean: bounded executor, a capacity `Semaphore`, the dispatch loop (below). Active only when `weftline.role` is `all` or `worker`. |
| 1.11 | `execution/WorkerIdentity.java` | Stable id per process: `hostname-pid-random8`. Logged on startup. |
| 1.12 | `execution/worker/` built-in demo handlers (`noop`, `sleep`, `fail`) | Only behind a `demo`/`test` profile; used by tests. |
| 1.13 | `api/dto/SubmitJobRequest.java`, `JobResponse.java` | Records with Jakarta Validation (`@NotBlank`, `@Size`, `@Min/@Max`). |
| 1.14 | `api/controller/JobController.java` | `POST /api/v1/jobs` (201/200/409), `GET /api/v1/jobs/{id}`. Maps DTO → command; tenant from `TenantContext`; reads `Idempotency-Key` header. No SQL, no entities. |
| 1.15 | `api/error/ApiExceptionHandler.java` | `@RestControllerAdvice` returning RFC 7807 `ProblemDetail` with a stable `code` property (`VALIDATION_ERROR`, `NOT_FOUND`, `IDEMPOTENCY_KEY_REUSED`, `INTERNAL_ERROR`). No stack traces to clients. |
| 1.16 | `api/security/ApiKeyFilter.java`, `shared/TenantContext.java` | Development auth strategy (Section 11): shared API key header; tenant from `X-Tenant-Id`, trusted **only** after the key is valid. Document limitations in `docs/architecture.md`. |
| 1.17 | API documentation | OpenAPI via springdoc (**needs dependency approval**) or a hand-written `docs/api.md`. |

### 1C. Key SQL (put in `JobJdbcRepository` as constants)

**Claim (one statement; picks, locks, skips locked rows, and takes ownership atomically):**
```sql
WITH picked AS (
    SELECT id
      FROM jobs
     WHERE status = 'PENDING'
       AND available_at <= now()
       AND job_type IN (:jobTypes)
     ORDER BY priority DESC, available_at, created_at
     LIMIT :limit
       FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
   SET status           = 'RUNNING',
       lease_owner      = :workerId,
       lease_expires_at = now() + make_interval(secs => :leaseSeconds),
       heartbeat_at     = now(),
       fencing_token    = j.fencing_token + 1,
       attempt_count    = j.attempt_count + 1,
       started_at       = COALESCE(j.started_at, now()),
       updated_at       = now()
  FROM picked
 WHERE j.id = picked.id
RETURNING j.id, j.tenant_id, j.job_type, j.payload, j.fencing_token, j.attempt_count, j.max_attempts
```
`:jobTypes` must be a non-empty collection (Spring expands collections for `IN`). `:limit` = `min(free worker slots, claimBatchSize)` — **claim only what you can start** (backpressure).

**Fenced completion (Phase 1 already uses this):**
```sql
UPDATE jobs
   SET status = 'SUCCEEDED', result = CAST(:result AS jsonb), finished_at = now(),
       lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
 WHERE id = :id AND status = 'RUNNING' AND fencing_token = :token AND lease_owner = :workerId
```
`0 rows updated` ⇒ throw `StaleOwnershipException`; the worker logs it at WARN and discards its result. An owner whose lease has expired but whose token is still current **may** complete (no newer owner exists, so it is safe).

### 1D. Java skeletons (illustrative; verify against installed library versions)

```java
// job/JobExecutionPort.java  (public API used only by execution)
public interface JobExecutionPort {
    List<ClaimedJob> claimBatch(String workerId, Set<String> jobTypes, int limit, Duration lease);
    void markSucceeded(UUID jobId, long fencingToken, String workerId, JsonNode result);   // throws StaleOwnershipException
    void markFailed(UUID jobId, long fencingToken, String workerId, FailureInfo failure);  // throws StaleOwnershipException
}
public record ClaimedJob(UUID id, String tenantId, String jobType, JsonNode payload,
                         long fencingToken, int attemptNumber, int maxAttempts) {}
```
```java
// execution/worker/JobHandler.java
public interface JobHandler {
    String jobType();                              // unique, e.g. "report.generate"
    JsonNode handle(JobContext context) throws Exception;   // return result (may be null)
}
public record JobContext(UUID jobId, String tenantId, JsonNode payload, int attemptNumber,
                         long fencingToken, BooleanSupplier cancellationRequested) {}
```
Handlers should use `jobId` (and step key for workflows) as the idempotency key for external side effects, because execution is at-least-once.

```java
// execution/worker/WorkerPool.java  (dispatch loop, simplified)
// while (running):
//   int free = permits.availablePermits();
//   if (free == 0) { sleep(pollInterval + jitter); continue; }
//   List<ClaimedJob> jobs = port.claimBatch(workerId, registry.jobTypes(), Math.min(free, batchSize), lease);
//   if (jobs.isEmpty()) { sleep(pollInterval + jitter); continue; }
//   for (ClaimedJob j : jobs) { permits.acquire(); executor.submit(() -> runOne(j)); }
// runOne(j): try { result = handler.handle(ctx); port.markSucceeded(...) }
//            catch (StaleOwnershipException e) { log.warn(...); }
//            catch (Exception e) { port.markFailed(..., FailureInfo.from(e)) }
//            finally { permits.release(); }
```
The loop thread, the executor and all timers are created and stopped through Spring lifecycle (`SmartLifecycle`), never with raw `new Thread`. Stop order on shutdown: stop claiming → let in-flight work finish for the configured grace period → stop executor.

### 1E. Tests (all use Testcontainers PostgreSQL; no mocking of the database)

- `JobStateMachineTest` (all pairs).
- `JobJdbcRepositoryIT`: insert, duplicate key same hash, duplicate key different hash, tenant isolation, keyset pagination.
- `JobClaimIT`: N threads call `claimBatch` simultaneously with a `CyclicBarrier`; assert the union of claimed ids has no duplicates and equals the pending set; assert fencing tokens are 1.
- `FencedCompletionIT`: wrong token / wrong worker / not RUNNING ⇒ `StaleOwnershipException`, row unchanged.
- `JobApiIT` (MockMvc or `TestRestTemplate`): 201, 200 replay, 409 mismatch, 404 other tenant, 422 validation, `Location` header.
- `RestartIT`: pending jobs survive a context restart.
- `WorkerPoolIT`: submit → executed → `SUCCEEDED`; failing handler → `FAILED` with `last_error`; graceful stop does not lose claimed-but-unstarted work (documented behaviour: they stay `RUNNING` until Phase 2 recovery — **known Phase 1 limitation, record it in `status.md`**).

**Phase 1 gate:** all v1 criteria above + every test in 1E green with real output.

---

---

# PHASE 2 — EXECUTION RELIABILITY

**Goal:** Make job execution resilient to failures.

### 1. Execution attempts

- [ ] Create the job attempts table.
- [ ] Record every attempt.
- [ ] Track attempt number.
- [ ] Record worker identity.
- [ ] Record start and finish timestamps.
- [ ] Preserve failure information.
- [ ] Separate job state from attempt state.

### 2. Retry mechanism

- [ ] Define retry policy.
- [ ] Configure maximum attempts.
- [ ] Implement exponential backoff.
- [ ] Implement jitter.
- [ ] Calculate next eligible execution time.
- [ ] Prevent retries before the configured time.
- [ ] Handle permanent failures.
- [ ] Record retry decisions.

Example:

```text
Attempt 1 -> Failed
       |
       v
Wait for backoff
       |
       v
Attempt 2 -> Failed
       |
       v
Wait for backoff
       |
       v
Attempt 3 -> Succeeded
```

Retry delays must be configurable.

Avoid retry storms.

### 3. Dead-letter handling

- [ ] Create dead-letter table.
- [ ] Move permanently failed jobs into dead-letter handling.
- [ ] Preserve failure details.
- [ ] Preserve attempt history.
- [ ] Implement dead-letter retrieval.
- [ ] Define controlled reprocessing behavior.

### 4. Leases and heartbeats

Each executing job must have an identifiable owner and an expiring lease.

Implement:

- [ ] Worker identity.
- [ ] Lease ownership.
- [ ] Lease expiration.
- [ ] Heartbeat timestamps.
- [ ] Periodic heartbeat updates.
- [ ] Lease renewal.
- [ ] Lease expiration detection.

### 5. Expired-lease recovery

- [ ] Find jobs whose leases have expired.
- [ ] Prevent stale owners from continuing to commit results.
- [ ] Recover eligible jobs.
- [ ] Record lease expiration in attempt history.
- [ ] Make recovered jobs eligible for another attempt according to the failure policy.

### 6. Fencing tokens

Implement monotonically increasing fencing tokens.

Every new execution ownership generation must receive a newer token.

All state-changing worker operations must verify the token against the currently valid ownership generation.

Example:

```text
Worker A claims job
Fencing token = 1

Worker A stops heartbeating

Lease expires

Worker B recovers job
Fencing token = 2

Worker A attempts to save its old result
       |
       v
Database rejects stale token 1

Worker B saves its valid result
       |
       v
Database accepts token 2
```

A fencing token must be enforced, not merely stored.

### 7. Job cancellation

- [ ] Define cancellation rules.
- [ ] Support cancellation of pending jobs.
- [ ] Define behavior for running jobs.
- [ ] Support cooperative cancellation where possible.
- [ ] Prevent cancellation from silently overwriting completed jobs.
- [ ] Record cancellation history.

### Phase 2 acceptance criteria

- [ ] Failed jobs retry according to policy.
- [ ] Retry delays are respected.
- [ ] Exhausted jobs enter dead-letter handling.
- [ ] Workers renew leases.
- [ ] Expired leases are detected.
- [ ] Expired jobs can be recovered.
- [ ] Stale workers cannot overwrite newer execution results.
- [ ] Attempt history is preserved.
- [ ] Cancellation follows documented state transitions.

## [v2] Phase 2 — Implementation guide (file by file)

### 2A. Migrations
- `V3__create_job_attempts.sql`:
```sql
CREATE TABLE job_attempts (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id         uuid        NOT NULL REFERENCES jobs(id),
    attempt_number integer     NOT NULL,
    worker_id      text        NOT NULL,
    fencing_token  bigint      NOT NULL,
    status         text        NOT NULL,
    started_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    error_details  text,
    CONSTRAINT job_attempts_status_chk CHECK (status IN ('CLAIMED','EXECUTING','SUCCEEDED','FAILED','LEASE_EXPIRED','RELEASED')),
    CONSTRAINT uq_attempt_number UNIQUE (job_id, attempt_number),
    CONSTRAINT uq_attempt_token  UNIQUE (job_id, fencing_token)
);
CREATE INDEX idx_job_attempts_job ON job_attempts (job_id, attempt_number);
```
  The claim statement now also inserts the attempt row **in the same transaction** (use a data-modifying CTE or a second statement in the same `@Transactional` method). Attempt rows are never updated except to set `status`, `finished_at`, `error_details`.
- `V4__create_dead_letters.sql`: `dead_letters(id, job_id UNIQUE REFERENCES jobs, failure_reason, attempt_count, created_at, resolved_at, resolution_status CHECK IN ('OPEN','REPROCESSED','DISMISSED'), reprocessed_job_id)`; index on `(resolution_status, created_at DESC)`.
- `V5__job_recovery_index.sql`: `CREATE INDEX idx_jobs_running_lease ON jobs (lease_expires_at) WHERE status = 'RUNNING';`

### 2B. File list

| # | File | What to write |
|---|---|---|
| 2.1 | `retry/RetryPolicy.java`, `RetryDecision.java` | Pure logic. `RetryDecision` is `RetryAfter(Duration delay)` or `DeadLetter(reason)`. `decide(int attemptsMade, FailureKind kind)`: `PERMANENT` ⇒ dead letter; `RETRYABLE` and `attemptsMade < maxAttempts` ⇒ delay; else dead letter. |
| 2.2 | `retry/BackoffCalculator.java` | **Full jitter**: `delay = random(0, min(maxDelay, baseDelay × 2^(attempt−1)))`. Takes a `java.util.random.RandomGenerator` so tests are deterministic. Guard against overflow (cap the exponent). |
| 2.3 | `retry/PermanentFailureException.java`, `RetryableFailureException.java` | Handlers throw these. Classification rule: `PermanentFailureException` ⇒ permanent; any other exception ⇒ retryable (document this); `InterruptedException` while shutting down ⇒ `RELEASED`, not failure. |
| 2.4 | `job/FailureInfo.java` | `(FailureKind kind, String summary, String details)`; summaries are truncated and never contain payload values. |
| 2.5 | `job/application/JobExecutionService.java` (extend) | `markFailed`: in one transaction — verify ownership (fenced), set attempt `FAILED`, ask `RetryPolicy`; on `RetryAfter` set job `PENDING`, `available_at = now() + make_interval(secs => :delay)`, clear lease; on `DeadLetter` set job `FAILED` and insert `dead_letters`. |
| 2.6 | `job/JobExecutionPort.java` (extend) | Add `HeartbeatResult heartbeat(jobId, token, workerId, lease)` and `int recoverExpiredLeases(int batchSize)` and `void release(jobId, token, workerId)`. |
| 2.7 | `execution/leasing/LeaseHeartbeater.java` | One scheduled task per node (managed scheduler). Every `heartbeatInterval` (≤ lease/3) renew all locally running jobs with a fenced update. **If a heartbeat reports ownership lost, interrupt that handler's thread and stop touching the job.** If `cancelRequested` is true, set the context's cancellation flag. |
| 2.8 | `execution/recovery/ExpiredLeaseRecoverer.java` | Scheduled with jittered interval. Calls `recoverExpiredLeases(batch)`. The service method selects `status='RUNNING' AND lease_expires_at < now() ... FOR UPDATE SKIP LOCKED`, marks the current attempt `LEASE_EXPIRED`, applies the retry decision exactly as in 2.5. Safe to run on many nodes. |
| 2.9 | `execution/worker/WorkerPool.java` (extend) | Per-job execution timeout (cancel the future ⇒ interrupt; Java cannot force-kill a thread, so the lease + fencing are the real protection). Release unfinished work during graceful shutdown with `release(...)` (attempt `RELEASED`, job back to `PENDING`, `attempt_count` decremented by one so a shutdown does not consume an attempt — decision P8; if P8 is rejected let leases expire). |
| 2.10 | `job/JobFacade.java` (extend) + `JobController` | `POST /api/v1/jobs/{id}/cancel`: `PENDING` ⇒ `CANCELLED` immediately (conditional update `WHERE status='PENDING'`); `RUNNING` ⇒ set `cancel_requested_at` and return 202; terminal ⇒ 409 (never overwrite a finished job). |
| 2.11 | Dead letters | `GET /api/v1/dead-letters`, `GET /{id}`, `POST /{id}/reprocess` **only now**: reprocess clones the job as a new `PENDING` job (new idempotency key derived from the dead letter id, so a double click cannot create two) and marks the dead letter `REPROCESSED` (P14). |

### 2C. Rules specific to this phase
- A worker that loses ownership **must stop and must not write**. All writes are fenced; additionally the heartbeater interrupts the handler.
- Size the connection pool using the formula in Section 10.8 so heartbeats and recovery are never starved by other work.
- The recovery query and the claim query must both be covered by `EXPLAIN` output saved in `docs/schema.md` showing the partial indexes are used.

### 2D. Tests
`RetryPolicyTest`/`BackoffCalculatorTest` (seeded random, bounds, overflow), `RetryFlowIT` (attempts 1→3 with the delay respected using a short configured delay and DB time, no sleeps beyond awaiting a condition), `DeadLetterIT`, `HeartbeatIT` (lease extended; lost ownership detected), `RecoveryIT` (set `lease_expires_at` into the past ⇒ recovered, attempt `LEASE_EXPIRED`), `FencingIT` (the Worker A/Worker B scenario from the v1 example), `CancelIT` (pending, running, already finished, completion racing cancellation: completion wins), `PoisonJobIT` (a job that always loses its lease ends in a dead letter at `max_attempts`).

---

---

# PHASE 3 — CONCURRENCY AND FAILURE TESTING

**Goal:** Prove that the job engine behaves correctly under realistic failure conditions.

This phase must not be treated as optional.

### Required tools

- JUnit 5.
- Testcontainers.
- PostgreSQL container.
- Mockito where appropriate.
- Spring Boot integration testing.

### Required tests

#### Test 1: Concurrent job claiming

Run multiple independent claimers against PostgreSQL.

Verify:

- No two valid claimers receive the same job ownership.
- Claimed jobs are not lost.
- Claim transactions do not remain open during execution.

#### Test 2: Worker crash

1. Submit a job.
2. Let a worker claim it.
3. Simulate the worker stopping unexpectedly.
4. Wait for lease expiration.
5. Allow recovery.
6. Verify the job can be executed again.

#### Test 3: Stale worker

1. Worker A claims a job.
2. Worker A loses its lease.
3. Worker B recovers the job.
4. Worker B obtains a newer fencing token.
5. Worker A attempts a state update.
6. Verify the stale update is rejected.

#### Test 4: Retry exhaustion

Verify that a job exceeding its maximum attempts reaches the dead-letter state.

#### Test 5: Duplicate submission

Submit multiple requests with the same tenant-scoped idempotency key.

Verify that the system follows its documented idempotency policy and does not create duplicate logical jobs.

#### Test 6: Application restart

- Submit pending jobs.
- Restart the application.
- Verify pending jobs remain available.
- Verify execution can resume.

### Load and stress scenarios

- [ ] 100 concurrent claimers or clients.
- [ ] Large batches of pending jobs.
- [ ] Multiple worker threads.
- [ ] Simulated database connection interruptions.
- [ ] Worker termination during execution.
- [ ] Repeated lease expiration.
- [ ] Concurrent cancellation and execution attempts.

The number 100 is an initial test scenario, not a claim that the system supports a particular production scale.

### Phase 3 acceptance criteria

- [ ] Integration tests use real PostgreSQL.
- [ ] Concurrent claiming is verified.
- [ ] Worker crash recovery is verified.
- [ ] Stale fencing-token updates are rejected.
- [ ] Duplicate submission behavior is verified.
- [ ] Restart recovery is verified.
- [ ] Test results are documented.

Do not move to workflow orchestration while foundational execution correctness remains unverified.

## [v2] Phase 3 — Implementation guide (test infrastructure and scenarios)

No new production features. Allowed production changes: bug fixes, testability seams, metrics hooks.

### 3A. Test infrastructure (files under `src/test/java/com/weftline/`)

| File | Purpose |
|---|---|
| `support/PostgresIntegrationTest.java` | Base class: one shared PostgreSQL Testcontainer for the suite (static/singleton container), Spring Boot Testcontainers connection support, Flyway runs at startup. Verify the exact annotations/artifact names for the installed versions. |
| `support/DatabaseCleaner.java` | Truncates all business tables between tests (`TRUNCATE ... RESTART IDENTITY CASCADE`); never touches `flyway_schema_history`. |
| `support/TestJobs.java` | Fluent builders to insert jobs directly with chosen status/lease/attempts for arranging scenarios. |
| `support/ControllableHandler.java` | A handler with `CountDownLatch`/`Phaser` hooks: "started", "may finish", "should fail". Removes the need for sleeps. |
| `support/Eventually.java` (or Awaitility, **needs approval**) | Poll a condition with timeout instead of `Thread.sleep`. |
| `support/Concurrency.java` | Run N tasks released together by a `CyclicBarrier`; collect results/exceptions. |

**Time control:** lease and backoff times are DB time (P2). Tests use short configured durations or directly `UPDATE jobs SET lease_expires_at = now() - interval '1 second'`. Do not mock the clock for database logic.

**Crash simulation:** (a) in-process — claim a job through the port and then simply never call heartbeat/complete (what a dead worker looks like to the database); (b) process-level — run the app in a separate JVM/container for one test and kill it (optional, document if skipped). Do not fake a crash by throwing exceptions inside the same worker; that exercises the failure path, not the crash path.

### 3B. Scenario files

| Scenario (v1 test #) | File | Assertions that must be real |
|---|---|---|
| 1 Concurrent claiming | `ConcurrentClaimingIT` | 100 claimers × M jobs: union has no duplicates; no job lost; every claimed row has `status=RUNNING`, token 1; open-transaction check: `pg_stat_activity` shows no `idle in transaction` sessions older than a threshold while handlers run |
| 2 Worker crash | `WorkerCrashRecoveryIT` | After lease expiry and recovery the job is `PENDING`/claimable, attempt 1 is `LEASE_EXPIRED`, attempt 2 exists |
| 3 Stale worker | `StaleWorkerFencingIT` | A's token 1 completion rejected after B holds token 2; the row contains B's result |
| 4 Retry exhaustion | `RetryExhaustionIT` | `max_attempts` reached ⇒ `FAILED` + exactly one dead letter, attempts preserved |
| 5 Duplicate submission | `DuplicateSubmissionIT` | 50 parallel identical submissions ⇒ exactly one row; mismatched hash ⇒ 409 |
| 6 Restart | `ApplicationRestartIT` | Pending jobs persist; running job recovered after lease expiry; execution resumes |
| Stress | `StressIT` (tagged `slow`, excluded from default build, run in CI nightly) | Large batches, repeated expiry, cancel-vs-complete races, a Toxiproxy-style connection interruption if approved |

### 3C. Deliverables
- Results written to `docs/testing.md`: how to run, what each test proves, and any flakiness found (record, do not hide).
- Maven: surefire for `*Test`, failsafe for `*IT`; `./mvnw verify` runs both; tag `slow` tests via a profile.
- **Phase 3 gate:** all v1 criteria with real output, zero skipped tests.

---

---

# PHASE 4 — WORKFLOW ENGINE

**Goal:** Extend individual jobs into dependency-based workflow execution.

A workflow is a collection of steps connected through a directed acyclic graph.

Each executable workflow step is backed by a job execution or an equivalent execution record with the same reliability guarantees.

### 1. Workflow definitions

- [ ] Define workflow model.
- [ ] Define workflow step model.
- [ ] Define dependency model.
- [ ] Define workflow creation API.
- [ ] Persist workflow definitions.
- [ ] Persist workflow executions.
- [ ] Validate incoming definitions.

### 2. DAG validation

- [ ] Represent steps as graph nodes.
- [ ] Represent dependencies as directed edges.
- [ ] Detect cycles.
- [ ] Reject invalid dependencies.
- [ ] Reject duplicate step identifiers.
- [ ] Reject references to missing steps.
- [ ] Implement topological ordering.

A valid workflow must be a directed acyclic graph.

### 3. Dependency-based execution

A step becomes READY only when all required parent steps have reached the required successful state.

Implement:

- [ ] WAITING state.
- [ ] READY state.
- [ ] Dependency evaluation.
- [ ] Parent-step completion tracking.
- [ ] Child-step activation.
- [ ] Workflow completion detection.
- [ ] Workflow failure detection.
- [ ] Recovery after restart.

Do not run a dependent step simply because it appears later in a submitted JSON array.

### 4. Conditional execution

- [ ] Support conditional transitions.
- [ ] Evaluate conditions using explicitly supported rules.
- [ ] Define behavior when conditions are false.
- [ ] Record skipped steps.
- [ ] Prevent arbitrary code execution through workflow definitions.

### 5. Workflow APIs

Initial endpoints:

```text
POST   /api/v1/workflows
GET    /api/v1/workflows/{workflowId}
GET    /api/v1/workflows/{workflowId}/steps
GET    /api/v1/workflows/{workflowId}/events
POST   /api/v1/workflows/{workflowId}/cancel
```

Request and response structures must be documented.

### 6. Workflow state machine

```text
PENDING
   |
   v
RUNNING
   |
   +----> COMPLETED
   |
   +----> FAILED
   |
   +----> COMPENSATING
              |
              +----> COMPENSATED
              |
              +----> FAILED

RUNNING or eligible PENDING
   |
   v
CANCELLED
```

Define precise transition rules.

A workflow must not be marked COMPLETED until all required steps have completed successfully or have been explicitly skipped according to valid workflow rules.

### 7. Workflow recovery

- [ ] Persist workflow execution progress.
- [ ] Recover interrupted workflow evaluation.
- [ ] Identify completed steps.
- [ ] Identify waiting steps.
- [ ] Re-evaluate dependencies safely.
- [ ] Avoid duplicate step scheduling.
- [ ] Maintain consistency between workflow and job states.

### Phase 4 acceptance criteria

- [ ] A workflow can be submitted.
- [ ] DAG validation rejects cycles.
- [ ] Dependencies are respected.
- [ ] Independent steps can execute concurrently.
- [ ] Failed steps produce the documented workflow behavior.
- [ ] Conditional execution works.
- [ ] Workflow state is persisted.
- [ ] Workflow execution resumes after restart.

## [v2] Phase 4 — Implementation guide (file by file)

### 4A. Migrations — `V6__create_workflows.sql`
```sql
CREATE TABLE workflows (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           text        NOT NULL,
    workflow_type       text        NOT NULL,
    status              text        NOT NULL,
    definition          jsonb       NOT NULL,
    failure_reason      text,
    idempotency_key     text,
    request_hash        text,
    next_event_seq      bigint      NOT NULL DEFAULT 1,
    cancel_requested_at timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    started_at          timestamptz,
    completed_at        timestamptz,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT workflows_status_chk CHECK (status IN
      ('PENDING','RUNNING','COMPLETED','FAILED','COMPENSATING','COMPENSATED','COMPENSATION_FAILED','CANCELLED'))
);
CREATE UNIQUE INDEX uq_workflows_tenant_idem ON workflows (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX idx_workflows_tenant_status ON workflows (tenant_id, status, created_at DESC);

CREATE TABLE workflow_steps (
    id                   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id          uuid        NOT NULL REFERENCES workflows(id),
    step_key             text        NOT NULL,
    step_type            text        NOT NULL DEFAULT 'JOB',
    job_type             text        NOT NULL,
    configuration        jsonb       NOT NULL DEFAULT '{}'::jsonb,
    join_policy          text        NOT NULL DEFAULT 'ALL_SUCCEEDED',
    status               text        NOT NULL,
    job_id               uuid        REFERENCES jobs(id),
    output               jsonb,
    compensation_config  jsonb,
    compensation_status  text        NOT NULL DEFAULT 'NOT_REQUIRED',
    compensation_job_id  uuid        REFERENCES jobs(id),
    created_at           timestamptz NOT NULL DEFAULT now(),
    started_at           timestamptz,
    completed_at         timestamptz,
    CONSTRAINT uq_step_key UNIQUE (workflow_id, step_key),
    CONSTRAINT steps_status_chk CHECK (status IN ('WAITING','READY','RUNNING','SUCCEEDED','FAILED','SKIPPED')),
    CONSTRAINT steps_join_chk   CHECK (join_policy IN ('ALL_SUCCEEDED','AT_LEAST_ONE_SUCCEEDED')),
    CONSTRAINT steps_comp_chk   CHECK (compensation_status IN
      ('NOT_REQUIRED','PENDING','RUNNING','COMPENSATED','FAILED'))
);
CREATE INDEX idx_steps_workflow_status ON workflow_steps (workflow_id, status);
CREATE INDEX idx_steps_job ON workflow_steps (job_id) WHERE job_id IS NOT NULL;

CREATE TABLE workflow_dependencies (
    workflow_id    uuid  NOT NULL REFERENCES workflows(id),
    parent_step_id uuid  NOT NULL REFERENCES workflow_steps(id),
    child_step_id  uuid  NOT NULL REFERENCES workflow_steps(id),
    condition      jsonb,
    PRIMARY KEY (parent_step_id, child_step_id),
    CONSTRAINT deps_no_self CHECK (parent_step_id <> child_step_id)
);
CREATE INDEX idx_deps_child ON workflow_dependencies (child_step_id);
```
(`COMPENSATING/COMPENSATED/COMPENSATION_FAILED` exist in the constraint now so Phase 5 needs no constraint rewrite; they are unused until Phase 5. The `workflow_events` table arrives in Phase 7 per v1, but if `GET .../events` is exposed earlier it must read from a table created in a migration at that time.)

### 4B. Workflow definition request (API contract; document in `docs/api.md`)
```json
{
  "workflowType": "user-onboarding",
  "idempotencyKey": "optional-client-key",
  "steps": [
    { "key": "create-account", "jobType": "account.create", "payload": {"plan": "pro"},
      "dependsOn": [] },
    { "key": "allocate", "jobType": "resources.allocate", "payload": {},
      "dependsOn": [ { "step": "create-account" } ] },
    { "key": "send-welcome", "jobType": "email.send", "payload": {},
      "joinPolicy": "ALL_SUCCEEDED",
      "dependsOn": [ { "step": "allocate",
                       "condition": { "type": "RESULT", "path": "/tier", "op": "EQ", "value": "gold" } } ] }
  ]
}
```
**Condition language (P13): structured JSON only.** `type` ∈ {`ALWAYS` (default), `RESULT`}; `op` ∈ {`EQ`,`NE`,`GT`,`GTE`,`LT`,`LTE`,`IN`,`EXISTS`}; `path` is a JSON Pointer into the parent step's `output`. **No SpEL, scripting, reflection or user-supplied expressions, ever.** Validate `op`/`type` against enums at creation time.

### 4C. File list

| # | File (under `com/weftline/workflow/`) | What to write |
|---|---|---|
| 4.1 | `graph/DagValidator.java` | Pure Java, no Spring. Input: step keys + edges. Rejects duplicate keys, missing references, self-edges, cycles (Kahn's algorithm: repeatedly remove zero-in-degree nodes; leftover nodes ⇒ cycle, report their keys). Also enforces limits (max steps, e.g. 200; max edges). Returns a topological order. Exhaustive unit tests incl. diamond, disconnected graph, 1000-node chain (no recursion ⇒ no stack overflow). |
| 4.2 | `graph/ConditionEvaluator.java` | Evaluates the structured predicates against a parent `JsonNode` output. Unknown/missing path ⇒ `false` (or `true` for `EXISTS` when present). Pure and unit-tested per operator and type mismatch. |
| 4.3 | `domain/WorkflowStateMachine.java`, `StepStateMachine.java` | Transition tables from the diagrams in Section 6 and this phase; reject invalid transitions. Include `PENDING→RUNNING`, `RUNNING→COMPLETED|FAILED|COMPENSATING|CANCELLED`, `PENDING→CANCELLED`. Step: `WAITING→READY|SKIPPED`, `READY→RUNNING|SUCCEEDED|FAILED` (a quick job can finish before the informational RUNNING sync), `RUNNING→SUCCEEDED|FAILED`. |
| 4.4 | `persistence/WorkflowRepository.java` and step/dependency repositories | JPA entities for definitions and reads; **JDBC or a locked JPA query for `SELECT ... FOR UPDATE` on the workflow row** (use `@Lock(PESSIMISTIC_WRITE)` or native SQL; verify behaviour on PostgreSQL). |
| 4.5 | `application/WorkflowCreationService.java` | `@Transactional`: validate DAG, hash request, idempotency as in 7.9, insert workflow `PENDING`, steps `WAITING`, dependencies; then set `RUNNING` and call `advance()` in the same transaction so root steps get jobs immediately. |
| 4.6 | `application/WorkflowAdvancer.java` | **The core algorithm** (below). Public method `advance(UUID workflowId)` is idempotent and safe to call any number of times, from anywhere. |
| 4.7 | `application/JobTerminationListener.java` | `@TransactionalEventListener(phase = AFTER_COMMIT)` on `JobTerminatedEvent`: find the step by `job_id`; if none, ignore; else call `advance(workflowId)` in a **new** transaction (`REQUIRES_NEW`). Failures are logged, never rethrown (the reconciler repairs). |
| 4.8 | `application/WorkflowReconciler.java` | Scheduled (jittered). Finds active workflows (`RUNNING`, later `COMPENSATING`) whose `updated_at` is older than a threshold, or with steps whose job is terminal while the step is not, and calls `advance()`. Uses `FOR UPDATE SKIP LOCKED` on candidate workflow rows. This is also the restart-recovery mechanism. |
| 4.9 | `WorkflowFacade.java`, `CreateWorkflowCommand.java`, `WorkflowView.java`, `StepView.java`, `WorkflowStatus.java` | Public API. |
| 4.10 | `api/controller/WorkflowController.java` + DTOs | `POST /api/v1/workflows` (201/200/409/422), `GET /{id}`, `GET /{id}/steps`, `POST /{id}/cancel`. `GET /{id}/events` is added in Phase 7 when the table exists. |
| 4.11 | `job/JobTerminatedEvent.java` + publisher in `JobExecutionService` | Publish **after** the transition commits (use `ApplicationEventPublisher` inside the transaction with the listener bound to `AFTER_COMMIT`). Carries ids and final status only. |

### 4D. `advance(workflowId)` algorithm

```text
advance(workflowId):                                  # one transaction, workflow row locked first
  wf = SELECT ... FROM workflows WHERE id=? FOR UPDATE
  if wf.status is terminal: return
  steps, deps = load                                  # in-memory graph
  1. SYNC: for each step in {READY, RUNNING}:
       job = JobFacade.get(step.job_id)
       SUCCEEDED -> step SUCCEEDED, output = job.result
       FAILED or CANCELLED -> step FAILED
       RUNNING (job) -> step RUNNING        # informational
  2. FAILURE POLICY (Phase 4 = fail fast):
       if any step FAILED and wf RUNNING:
          wf -> FAILED, failure_reason = first failed step key + summary
          cancel not-yet-started jobs of READY steps (JobFacade.cancel); mark WAITING steps SKIPPED
          (Phase 5 replaces this branch with: if any compensable step SUCCEEDED -> COMPENSATING)
  3. ACTIVATION: for each WAITING step whose parents are ALL terminal (SUCCEEDED or SKIPPED):
       satisfied = conditions of all incoming edges true on the parents' outputs
       ALL_SUCCEEDED: ready iff every parent SUCCEEDED and satisfied; otherwise SKIPPED
       AT_LEAST_ONE_SUCCEEDED: ready iff >=1 parent SUCCEEDED and its edge conditions true; else SKIPPED
       ready -> JobFacade.submit(tenantId = wf.tenant, jobType, payload,
                   idempotencyKey = "wf:{workflowId}:step:{stepKey}:fwd")   # duplicate-proof
              step -> READY, step.job_id = returned id
       (loop until no change so SKIPPED propagates to descendants in one pass)
  4. COMPLETION: if every step in {SUCCEEDED, SKIPPED}: wf -> COMPLETED
  5. touch wf.updated_at; (Phase 7: append events + outbox rows in this same transaction)
```
Properties that must hold: calling `advance` twice changes nothing the second time; a crash at any point leaves a state the reconciler can continue; a step's job is created **at most once** (idempotency key) and in the **same transaction** that marks the step `READY`.

### 4E. Tests
`DagValidatorTest`, `ConditionEvaluatorTest`, `WorkflowStateMachineTest` (unit); `WorkflowCreationIT` (invalid graphs ⇒ 422, idempotent create); `WorkflowExecutionIT` (linear, diamond with concurrent branches — assert the two branch jobs run overlapping using latches, join waits), `ConditionalWorkflowIT` (skipped branch, skip propagation, `AT_LEAST_ONE_SUCCEEDED` join), `WorkflowFailureIT` (fail-fast), `WorkflowRestartIT` (stop the app mid-workflow, restart, completes; no duplicate step jobs), `AdvanceIdempotencyIT` (call `advance` 20× concurrently on one workflow ⇒ one job per step), `WorkflowCancelIT`, `TenantIsolationIT`.

---

---

# PHASE 5 — SAGA COMPENSATION

**Goal:** Support corrective operations for workflows that partially complete.

Saga compensation is not a database rollback.

It executes explicitly defined business operations to compensate for previously completed steps.

### Scope

- [ ] Define compensation configuration for steps.
- [ ] Define compensation state transitions.
- [ ] Track completed forward steps.
- [ ] Trigger compensation when required.
- [ ] Execute compensations in reverse completion/dependency order.
- [ ] Track individual compensation attempts.
- [ ] Retry failed compensation operations.
- [ ] Recover interrupted compensation.
- [ ] Record compensation events.
- [ ] Handle compensation exhaustion.
- [ ] Define manual intervention behavior.

Example:

```text
Forward execution:

Step 1: Create Account
          |
Step 2: Allocate Resources
          |
Step 3: Configure Service
          |
Step 4: Activate Service
          |
          X Permanent failure


Compensation:

Compensate Step 3
          |
Compensate Step 2
          |
Compensate Step 1
```

Compensation order must respect workflow dependency semantics.

For parallel branches, define a deterministic and safe compensation policy.

Do not assume that reversing an arbitrary list of submitted steps is correct.

### Important requirements

- Compensation operations may fail.
- Compensation operations may be retried.
- Compensation operations must be idempotent where possible.
- The workflow must preserve its original failure information.
- A workflow must distinguish forward execution failure from compensation failure.

### Phase 5 acceptance criteria

- [ ] Compensation is triggered under configured conditions.
- [ ] Compensation order is correct.
- [ ] Compensation failures are recorded.
- [ ] Compensation retries work.
- [ ] Interrupted compensation can resume.
- [ ] Final workflow state accurately reflects compensation outcome.

## [v2] Phase 5 — Implementation guide (file by file)

### 5A. Rules fixed by this guide
- A compensation is a **normal job** (job type from `compensation_config`), so it inherits retries, leases, fencing and dead-letter handling. Its idempotency key is `wf:{workflowId}:step:{stepKey}:comp`.
- Compensation tracks its own state in `workflow_steps.compensation_status` (`NOT_REQUIRED` → `PENDING` → `RUNNING` → `COMPENSATED | FAILED`); forward step status is never rewritten.
- The original failure (`workflows.failure_reason`, and the `STEP_FAILED` event) is **preserved** through compensation.
- Terminal outcomes: `COMPENSATED` (all required compensations succeeded), `COMPENSATION_FAILED` (P7; needs manual intervention). If P7 is rejected, use `FAILED` and a `failure_phase` column (`FORWARD`/`COMPENSATION`).

### 5B. Compensation order (deterministic and safe for parallel branches)

1. **Quiesce:** on a permanent step failure, stop activating new steps, cancel jobs that have not started, request cooperative cancellation of running ones, and **wait until every forward job is terminal.** A step that was running may still finish `SUCCEEDED`; it then needs compensation.
2. Let `C` = steps with status `SUCCEEDED` **and** a configured compensation. Mark them `compensation_status = PENDING`.
3. A step `X ∈ C` becomes eligible for compensation only when **every child of `X` that is also in `C` is `COMPENSATED`** (children before parents = reverse dependency order). Steps outside `C` never block.
4. Eligible compensations run concurrently; when several become eligible together they are submitted ordered by `completed_at` descending (latest completed first), then `step_key`, so runs are reproducible.
5. If one compensation exhausts its retries: mark it `FAILED`; compensations of its **ancestors** stay blocked; independent branches continue; when nothing more can progress, workflow → `COMPENSATION_FAILED` with an event naming the blocked steps.
6. All `C` compensated ⇒ workflow → `COMPENSATED`. If `C` is empty at failure time, workflow → `FAILED`.

### 5C. File list

| # | File | What to write |
|---|---|---|
| 5.1 | `V7__compensation_indexes.sql` (only if needed) | Index on `workflow_steps (workflow_id, compensation_status)`. |
| 5.2 | `saga/CompensationPlanner.java` | Pure logic: input graph + step states ⇒ set `C` and, given current compensation states, the list of **eligible** steps (rule 3). Heavily unit-tested: linear, diamond, two parallel branches with one failing compensation, step without compensation in the middle (it must not block its ancestors). |
| 5.3 | `saga/CompensationTransitions.java` | Allowed `compensation_status` transitions; reject others. |
| 5.4 | `application/WorkflowAdvancer.java` (extend) | Replace the Phase 4 fail-fast branch: failure ⇒ quiesce ⇒ if `C` non-empty then `COMPENSATING`. In `COMPENSATING`: sync compensation jobs (like step 1 of `advance`), ask the planner for eligible steps, submit their jobs with the idempotency key above, finish with `COMPENSATED`/`COMPENSATION_FAILED`. Still idempotent, still locks the workflow row first. |
| 5.5 | `application/WorkflowReconciler.java` (extend) | Also repairs `COMPENSATING` workflows (this is "recover interrupted compensation"). |
| 5.6 | Manual intervention API | `POST /api/v1/workflows/{id}/steps/{stepKey}/compensation/retry` — allowed only for a `FAILED` compensation: resets it to `PENDING` with a new retry generation (new idempotency suffix `:comp:r{n}`) and returns the workflow to `COMPENSATING`. Audited with an event. |
| 5.7 | Workflow definition | Accept `compensation: { jobType, payload }` per step; validate it is only allowed for `JOB` steps; payload size limits. |
| 5.8 | `docs/architecture.md` | Document the algorithm above and the manual-intervention behaviour. |

### 5D. Tests
`CompensationPlannerTest` (unit, many shapes), `CompensationOrderIT` (assert actual execution order from timestamps/events: children before parents), `CompensationRetryIT` (compensation job fails twice then succeeds), `CompensationExhaustionIT` (⇒ `COMPENSATION_FAILED`, ancestors blocked, siblings completed, original failure reason intact), `CompensationRestartIT` (restart mid-compensation, finishes, no duplicate compensation job), `RunningStepFinishesAfterFailureIT` (parallel step succeeds after the failure ⇒ it is compensated).

Compensation handlers must be idempotent; document in `docs/architecture.md` that compensation is a corrective business operation, not a rollback.

---

---

# PHASE 6 — TENANT-FAIR SCHEDULING

**Goal:** Prevent a single tenant from monopolizing worker capacity.

Basic FIFO scheduling is insufficient for this requirement.

Implement tenant-aware job selection.

### Scope

- [ ] Add tenant identity to jobs.
- [ ] Define tenant scheduling policy.
- [ ] Implement round-robin scheduling.
- [ ] Introduce optional tenant weights.
- [ ] Prevent starvation.
- [ ] Maintain concurrency safety.
- [ ] Ensure fairness across multiple scheduler instances.
- [ ] Add scheduling metrics.

Example:

```text
Tenant A: 100,000 pending jobs
Tenant B: 100 pending jobs
Tenant C: 50 pending jobs

Worker capacity is shared.

Expected:
B and C should continue receiving execution
opportunities while A has a large backlog.
```

The scheduling policy must define what fairness means.

Do not promise strict equal throughput when tenant weights or job durations differ.

### Acceptance criteria

- [ ] One tenant cannot indefinitely starve other eligible tenants.
- [ ] Tenant weights influence scheduling as documented.
- [ ] Concurrent schedulers preserve ownership correctness.
- [ ] Fairness tests cover highly uneven workloads.

## [v2] Phase 6 — Implementation guide (file by file)

### 6A. Define fairness first (write this in `docs/architecture.md` before coding)
- **Goal:** while a tenant has eligible work, it receives a share of worker start-opportunities proportional to its weight, regardless of other tenants' backlogs. It does **not** promise equal throughput, because job durations differ.
- **Unit of cost:** one job start (v1 of the policy). Duration-aware cost is a documented future extension.
- **Starvation freedom:** any tenant with an eligible job is selected within a bounded number of claim rounds.

### 6B. Recommended design (P10): weighted virtual time + optional concurrency cap

`V8__tenant_scheduling.sql`:
```sql
CREATE TABLE tenant_scheduling (
    tenant_id      text PRIMARY KEY,
    weight         integer          NOT NULL DEFAULT 1 CHECK (weight >= 1),
    virtual_time   double precision NOT NULL DEFAULT 0,
    max_running    integer          CHECK (max_running IS NULL OR max_running >= 1),
    updated_at     timestamptz      NOT NULL DEFAULT now()
);
CREATE INDEX idx_tenant_sched_vt ON tenant_scheduling (virtual_time);
-- helper index so "oldest eligible job of one tenant" is index-only friendly:
CREATE INDEX idx_jobs_tenant_claimable ON jobs (tenant_id, priority DESC, available_at, created_at) WHERE status = 'PENDING';
```
**Claim round (one short transaction):**
1. Pick up to `k` tenants with eligible work and room under `max_running`, lowest `virtual_time` first, locked with `FOR UPDATE SKIP LOCKED` on their `tenant_scheduling` rows (so concurrent schedulers choose different tenants).
2. For each tenant, take its best eligible job with `FOR UPDATE SKIP LOCKED LIMIT 1` and claim it exactly as in Phase 1/2 (same fencing, same attempt insert).
3. Increase that tenant's `virtual_time` by `1.0 / weight`.
4. A tenant row is created on first job submission with `virtual_time` = the current minimum (so a new or long-idle tenant cannot burst past everyone).

**Why not a window function over all pending jobs:** `ROW_NUMBER() OVER (PARTITION BY tenant_id ...)` scans every pending row for each claim and cannot be combined with `FOR UPDATE SKIP LOCKED`. With one tenant holding 100,000 pending jobs that is a performance failure. Prove the choice with `EXPLAIN` output in `docs/schema.md`.

### 6C. File list

| # | File | What to write |
|---|---|---|
| 6.1 | `V8__tenant_scheduling.sql` | Above. Backfill existing tenants from `jobs` in a separate idempotent statement. |
| 6.2 | `job/persistence/TenantFairClaimRepository.java` | The claim round in SQL/JDBC. Keep the Phase 1 plain claim behind a config flag `weftline.scheduling.mode=fifo|fair` so the earlier behaviour stays testable and rollback is a config change. |
| 6.3 | `job/application/TenantSchedulingService.java` | Upsert tenant row on submit; admin operations to set weight/cap (internal API, protected). |
| 6.4 | `api/controller/TenantAdminController.java` (internal) | `PUT /api/v1/admin/tenants/{tenantId}/scheduling` guarded by the trusted-service auth from Section 11. |
| 6.5 | `execution/scheduler/` | Keep the dispatch loop unchanged; only the port's claim implementation changes. |
| 6.6 | Metrics | Per-tenant counters are **unbounded labels**: expose aggregated values, plus a bounded "top N tenants by backlog" gauge or debug endpoint. |

### 6D. Tests (Testcontainers; deterministic)
`FairnessUnevenWorkloadIT` (A: 10,000 pending, B: 100, C: 50, fixed handler duration: B and C get their first starts within the first few rounds; measured share over a window within a tolerance stated in the test), `WeightedFairnessIT` (weight 3 vs 1 ⇒ ≈3:1 starts, tolerance documented), `ConcurrentSchedulersIT` (several claimers, no duplicate ownership — reuse Phase 3 assertions), `NewTenantNoBurstIT`, `ConcurrencyCapIT`, `FairnessRollbackIT` (`fifo` mode still passes Phase 1–3 suites).

---

---

# PHASE 7 — WORKFLOW EVENT HISTORY AND OUTBOX

**Goal:** Maintain durable workflow history and publish workflow events reliably.

## 7.1 Append-only workflow event history

- [ ] Define workflow event types.
- [ ] Persist state transition events.
- [ ] Preserve chronological ordering per workflow.
- [ ] Assign stable event identifiers.
- [ ] Prevent modification of historical events.
- [ ] Expose workflow history API.
- [ ] Support execution debugging using recorded events.

Workflow events should capture meaningful transitions, not every internal log statement.

The event history is a durable record of what happened.

It is not automatically a complete event-sourced architecture.

PostgreSQL domain tables remain authoritative for current state.

## 7.2 Transactional outbox

- [ ] Create outbox table.
- [ ] Persist an outbox record in the same transaction as the corresponding domain state change.
- [ ] Implement outbox polling.
- [ ] Implement Kafka publisher.
- [ ] Track publication attempts.
- [ ] Track publication success.
- [ ] Retry publication failures.
- [ ] Handle duplicate delivery.
- [ ] Configure stable event identifiers.
- [ ] Test application failure between database commit and event publication.

## 7.3 Kafka event contract

Initial topic:

`workflow.events`

Example event:

```json
{
  "eventId": "unique-event-id",
  "eventType": "WORKFLOW_COMPLETED",
  "workflowId": "workflow-id",
  "tenantId": "tenant-id",
  "occurredAt": "2026-11-15T12:00:00Z",
  "data": {}
}
```

The example is illustrative. Final event schemas must be versioned and documented.

Consumers must be able to handle duplicate delivery.

Do not claim that Kafka publishing is exactly once simply because an outbox is used.

### Acceptance criteria

- [ ] Workflow history is persisted.
- [ ] Domain state and outbox records commit atomically.
- [ ] Outbox records survive application restarts.
- [ ] Kafka events are eventually published.
- [ ] Failed publication is retried.
- [ ] Duplicate delivery is safely handled.
- [ ] Event contracts are documented.

## [v2] Phase 7 — Implementation guide (file by file)

### 7A. Migrations
`V9__workflow_events.sql`:
```sql
CREATE TABLE workflow_events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id     uuid        NOT NULL REFERENCES workflows(id),
    step_id         uuid        REFERENCES workflow_steps(id),
    event_type      text        NOT NULL,
    event_data      jsonb       NOT NULL DEFAULT '{}'::jsonb,
    occurred_at     timestamptz NOT NULL DEFAULT now(),
    sequence_number bigint      NOT NULL,
    CONSTRAINT uq_event_seq UNIQUE (workflow_id, sequence_number)
);
CREATE FUNCTION workflow_events_immutable() RETURNS trigger AS $$
BEGIN RAISE EXCEPTION 'workflow_events is append-only'; END; $$ LANGUAGE plpgsql;
CREATE TRIGGER trg_workflow_events_no_update BEFORE UPDATE OR DELETE ON workflow_events
    FOR EACH ROW EXECUTE FUNCTION workflow_events_immutable();
```
`V10__outbox.sql`:
```sql
CREATE TABLE outbox_events (
    seq            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,   -- relay ordering
    event_id       uuid        NOT NULL UNIQUE,                       -- stable id for consumers
    aggregate_type text        NOT NULL,
    aggregate_id   text        NOT NULL,
    event_type     text        NOT NULL,
    payload        jsonb       NOT NULL,
    status         text        NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','PUBLISHED','FAILED')),
    attempt_count  integer     NOT NULL DEFAULT 0,
    last_error     text,
    created_at     timestamptz NOT NULL DEFAULT now(),
    published_at   timestamptz
);
CREATE INDEX idx_outbox_unpublished ON outbox_events (seq) WHERE status <> 'PUBLISHED';
```
(`event_id` is the same UUID as the `workflow_events.id` it mirrors, so history, outbox and Kafka share one identifier.)

### 7B. File list

| # | File | What to write |
|---|---|---|
| 7.1 | `workflow/domain/WorkflowEventType.java` | Enum: `WORKFLOW_CREATED, WORKFLOW_STARTED, STEP_READY, STEP_STARTED, STEP_SUCCEEDED, STEP_FAILED, STEP_SKIPPED, WORKFLOW_COMPLETED, WORKFLOW_FAILED, WORKFLOW_CANCELLED, COMPENSATION_STARTED, COMPENSATION_STEP_SUCCEEDED, COMPENSATION_STEP_FAILED, WORKFLOW_COMPENSATED, WORKFLOW_COMPENSATION_FAILED`. Add types only with a documented schema. |
| 7.2 | `workflow/application/WorkflowEventRecorder.java` | `record(workflow, step, type, data)`: gets the sequence from `workflows.next_event_seq` (the workflow row is already locked by `advance`, so no gaps and no races), inserts the event, and appends an outbox message **in the same transaction**. Called from `WorkflowAdvancer` and cancellation code; **every state transition records exactly one event.** |
| 7.3 | `outbox/OutboxWriter.java` (public) + `outbox/persistence/OutboxJdbcRepository.java` | `append(OutboxMessage)` — must be called inside an existing transaction (`@Transactional(propagation = MANDATORY)` so misuse fails loudly). |
| 7.4 | `api/controller/WorkflowController.java` (extend) | `GET /api/v1/workflows/{id}/events` with keyset pagination on `sequence_number`. Event data never includes secrets or raw payloads (payload fields are opt-in per event type). |
| 7.5 | `outbox/relay/OutboxRelay.java` | Active only for roles `all`/`relay`. **One active relay per cluster (P11):** hold a PostgreSQL session advisory lock (`pg_try_advisory_lock`) on a dedicated connection; if not acquired, stay idle and retry. Loop: read batch `ORDER BY seq` where status ≠ PUBLISHED and `attempt_count` below the cap, publish, wait for broker ack, then mark `PUBLISHED`. On failure increment `attempt_count`, store `last_error`, back off; after the cap set `FAILED` and raise a metric/alert. Never hold a DB transaction open during the Kafka call. |
| 7.6 | `outbox/kafka/KafkaEventPublisher.java` | Topic `workflow.events`, **key = workflowId** (per-workflow ordering), headers `eventId`, `eventType`, `schemaVersion`. Producer idempotence and `acks=all` enabled. Verify all producer property names against the installed Kafka client. |
| 7.7 | `outbox/` event schema | `docs/events.md`: versioned JSON schema (`schemaVersion: 1`) for each event type, with example payloads (see v1 example), compatibility rules (add optional fields only), and the statement "delivery is **at least once**; consumers dedupe by `eventId`". |
| 7.8 | `compose.yaml` (extend) | Add Kafka (single-node KRaft, pinned tag — verify) **only now**, plus a topic init step. |
| 7.9 | Health | Kafka health indicator (Phase 8 lists it; add the check when the dependency lands). |

### 7C. Ordering and duplicates (why this is correct, and its limits)
- Events of one workflow are written under that workflow's row lock, so their `seq` order equals commit order for that workflow. A single relay publishing in `seq` order with key = `workflowId` preserves per-workflow order.
- A crash after Kafka ack but before `PUBLISHED` re-sends the event ⇒ duplicate delivery is expected; consumers dedupe on `eventId`. Provide a reference consumer in tests that proves this.
- Global ordering across workflows is **not** promised.

### 7D. Tests
`WorkflowEventHistoryIT` (every transition recorded once, sequence gap-free, immutability trigger rejects UPDATE/DELETE), `OutboxAtomicityIT` (force a failure after the domain change inside the transaction ⇒ neither domain row nor outbox row exists), `OutboxSurvivesRestartIT`, `OutboxRelayIT` (Kafka Testcontainer: eventually published, key = workflowId), `RelayCrashBetweenAckAndMarkIT` (duplicate delivered; consumer dedupes), `RelayRetryIT` (broker down ⇒ retries then success), `RelayLeaderIT` (two relays ⇒ only one publishes), `EventsApiIT`.

---

---

# PHASE 8 — OBSERVABILITY AND PRODUCTION READINESS

**Goal:** Make the system understandable and diagnosable under real operating conditions.

### Logging

- [ ] Structured logging where appropriate.
- [ ] Job identifiers in execution logs.
- [ ] Workflow identifiers in workflow logs.
- [ ] Attempt identifiers in worker logs.
- [ ] Worker identifiers in execution logs.
- [ ] Correlation identifiers.
- [ ] Appropriate log levels.
- [ ] No sensitive payload or credential leakage.

### Metrics

Use Micrometer.

Expose metrics such as:

- Jobs submitted.
- Jobs completed.
- Jobs failed.
- Jobs currently running.
- Pending job count.
- Retry count.
- Dead-letter count.
- Execution duration.
- Queue waiting duration.
- Expired lease count.
- Worker utilization.
- Workflow completion count.
- Workflow failure count.
- Compensation failure count.
- Outbox publication failures.

Avoid unbounded metric labels such as arbitrary job IDs or user-provided values.

### Health

Use Spring Boot Actuator.

Implement meaningful health indicators for:

- Application availability.
- PostgreSQL connectivity.
- Kafka connectivity after Kafka integration.

### Graceful shutdown

- [ ] Stop accepting new work during shutdown.
- [ ] Stop new job claiming.
- [ ] Allow in-flight work a configured shutdown period.
- [ ] Handle unfinished work safely.
- [ ] Release or expire ownership safely.
- [ ] Ensure jobs can recover after restart.

### Performance testing

- [ ] Measure job submission throughput.
- [ ] Measure job claiming throughput.
- [ ] Measure execution latency.
- [ ] Measure queue waiting time.
- [ ] Measure database contention.
- [ ] Measure worker utilization.
- [ ] Document benchmark environment.
- [ ] Record limitations.

Never publish benchmark results without describing the machine, configuration, workload and test method.

## [v2] Phase 8 — Implementation guide (file by file)

| # | File | What to write |
|---|---|---|
| 8.1 | `src/main/resources/logback-spring.xml` (or Boot structured-logging properties if the installed version supports them — verify) | JSON logs outside `local`/`test` profiles. MDC keys: `correlationId`, `tenantId`, `jobId`, `workflowId`, `attemptNumber`, `workerId`. |
| 8.2 | `api/security/CorrelationIdFilter.java` | Accept or generate `X-Correlation-Id`, put it in MDC, echo it in the response, store it in `jobs`/`workflows` (add a `correlation_id` column in a new migration) so worker logs can be tied to the originating request. |
| 8.3 | `execution/worker/WorkerPool.java` | Set/clear MDC around every job execution (always in `finally`). |
| 8.4 | `shared/metrics/WeftlineMetrics.java` | Micrometer counters/timers: `weftline.jobs.submitted`, `.completed`, `.failed`, `.retried`, `.dead_lettered`, `weftline.job.execution` (timer), `weftline.job.queue_wait` (timer, claim time − available time), `weftline.leases.expired`, `weftline.workflows.completed/failed`, `weftline.compensation.failed`, `weftline.outbox.publish_failures`. Allowed tags: `job_type` (bounded by the registry), `outcome`. **Never** tag by tenant id, job id or user input. |
| 8.5 | `shared/metrics/QueueGauges.java` | Gauges for pending count, running count, oldest-pending age, outbox backlog. Refresh from the database on a schedule into cached values; **a scrape must never run a heavy query**. |
| 8.6 | Health indicators | PostgreSQL (Boot default), Kafka (custom, only when the relay is enabled), plus a readiness indicator that is `OUT_OF_SERVICE` while shutting down. Expose liveness/readiness probes. |
| 8.7 | Graceful shutdown | Order using `SmartLifecycle` phases (higher phase stops first): (1) stop claiming and stop the reconciler/relay schedulers, (2) wait up to the configured grace period for in-flight jobs, (3) `release(...)` unfinished jobs (P8) or leave them to lease expiry, (4) stop heartbeater, (5) close executor. Test with a job longer than the grace period. |
| 8.8 | Roles | Implement `weftline.role` (4.8) with `@ConditionalOnProperty` on `WorkerPool`, `LeaseHeartbeater`, `ExpiredLeaseRecoverer`, `WorkflowReconciler`, `OutboxRelay`, and the controllers. Test that `api`-only nodes start no worker beans. |
| 8.9 | `src/test/.../perf/` | Benchmarks (JMH or scripted load with a separate tool — **needs approval**): submission throughput, claim throughput, end-to-end latency, queue wait, lock contention (`pg_stat_activity`, `pg_locks`), worker utilisation. |
| 8.10 | `docs/performance.md` | Hardware, JVM flags, PostgreSQL version and settings, pool sizes, workload, method, raw numbers, limitations. **No number without its environment.** |
| 8.11 | `docs/runbook.md` | How to read dead letters, reprocess, handle `COMPENSATION_FAILED`, check stuck `RUNNING` jobs, drain a node, and recover after a database failover. |

**Acceptance:** v1 criteria plus: shutdown test passes; metrics endpoint exposes the listed meters with bounded tags (test asserts no tag value comes from user input); runbook steps were executed once against a local stack.

---

## [v2] Phase 9 — OPTIONAL: splitting the monolith (gated; needs explicit human approval)

> **Read this before opening Phase 9.** v1 and the README list a "general-purpose distributed microservices platform" as a non-goal. Weftline's coordination model (claim/lease/fence on one PostgreSQL) works *because* jobs, attempts and leases share a transactional store. Splitting those apart across separate databases would destroy the guarantees the project exists to demonstrate. Therefore Phase 9 separates **deployables** first and extracts **services** only where a measured need exists.

Open Phase 9 only when: Phases 0–8 are complete; a human writes the decision in `status.md`; the README non-goal text is updated; and at least one measured trigger exists (numbers in `docs/performance.md`).

### 9a. Split by deployment role (recommended, low risk, no code split)

Run the same artifact with different `weftline.role` values (4.8):

| Role | Runs | Scales by |
|---|---|---|
| `api` | REST, health | request rate |
| `worker` | WorkerPool, heartbeater, lease recovery, reconciler | job throughput / CPU |
| `relay` | Outbox relay (single active via advisory lock) | usually 1–2 replicas |

Deliverables: one image, three Compose services (or Kubernetes Deployments, only if approved), per-role resource limits, per-role readiness probes, a test that starts all three against one PostgreSQL and runs a workflow end to end. **Acceptance:** an end-to-end workflow passes with roles on separate processes and no code changes in modules.

### 9b. Candidates for true service extraction (each needs its own ADR and measured trigger)

| Candidate | Why it is a reasonable seam | What stays the same | Real cost |
|---|---|---|---|
| **Outbox relay** | Already independent: reads `outbox_events`, writes Kafka | The monolith still writes outbox rows in its transactions | Needs its own deployment only; shares the database read access (acceptable: it is part of the same "event infrastructure" bounded context) |
| **Workflow orchestrator** | Needs only job submission/status and its own tables | Job engine remains the single owner of `jobs` | Step ↔ job coordination becomes network calls; needs service auth, idempotent calls, and consuming `job.events` (a new Kafka topic published by the job engine's outbox). The "after-commit + reconciler" design (P6) already tolerates this. |
| **Job engine core** (job + execution + retry) | Remains the reliable core | n/a | This is the data-owning service; do **not** split it further |
| Workers as separate service with own handlers | Handlers are application code that tenants may extend | Workers keep using the same claim protocol | Workers must reach PostgreSQL directly (or through a claim API, which adds a hop on the hottest path — avoid) |

### 9c. Extraction playbook (for the workflow orchestrator, the only substantial one)

Preconditions: `ModuleBoundariesTest` green; `workflow` imports only `job`'s and `outbox`'s public API; all cross-module calls are through `JobFacade`; contract tests exist for `JobFacade`.

1. **Freeze `JobFacade`** (version DTOs). Write contract tests that run against any implementation.
2. **Add `JobEvents` outbox topic** (`job.events`) published by the job module through its own outbox rows (same transaction as the job transition). Document the schema in `docs/events.md`.
3. **Create `JobFacadeHttpClient`** implementing `JobFacade`: timeouts, bounded retries **only for idempotent calls** (submit is idempotent via key), circuit breaker, correlation-id propagation, service-to-service auth.
4. **Expose a job API for the orchestrator** (`/internal/v1/jobs`), authenticated service-to-service, tenant explicit and verified.
5. **Run the contract tests against both** the in-process and HTTP implementations; they must pass identically.
6. **Switch the orchestrator's trigger** from the in-process `JobTerminatedEvent` to consuming `job.events` (duplicates tolerated; `advance()` is idempotent by design), keeping the reconciler.
7. **Give the orchestrator its own database/schema** only after (1)–6 are stable: migrate `workflows*`/`workflow_events` tables with a dual-write/verify period; the `workflow_steps.job_id` foreign keys to `jobs` become plain ids validated through the API (drop the FK in a migration).
8. **Feature flag** (`weftline.orchestrator.mode=embedded|remote`) with a tested rollback.
9. **Delete the embedded copy** after one stable release; update `docs/architecture.md`, `status.md`, README.

Hard rules: never share one database between two services after the split; never add a synchronous call chain longer than two hops; every remote call has a timeout and a defined failure behaviour; never extract two modules in the same release; no distributed transactions or sagas across services without an ADR.

---

---

# 9. API DESIGN CONTRACT

Initial API resources should be designed consistently.

## Jobs

```text
POST   /api/v1/jobs
GET    /api/v1/jobs/{jobId}
GET    /api/v1/jobs
POST   /api/v1/jobs/{jobId}/cancel
```

## Workflows

```text
POST   /api/v1/workflows
GET    /api/v1/workflows/{workflowId}
GET    /api/v1/workflows/{workflowId}/steps
GET    /api/v1/workflows/{workflowId}/events
POST   /api/v1/workflows/{workflowId}/cancel
```

## Dead letters

```text
GET    /api/v1/dead-letters
GET    /api/v1/dead-letters/{deadLetterId}
POST   /api/v1/dead-letters/{deadLetterId}/reprocess
```

These endpoints are the intended API surface, not permission to implement all endpoints in Phase 1.

Only introduce endpoints when their underlying functionality exists.

### API requirements

- Use versioned endpoints.
- Use DTOs.
- Validate requests.
- Return consistent error structures.
- Use appropriate HTTP status codes.
- Support pagination for list endpoints.
- Document idempotency behavior.
- Avoid exposing internal database details.

## 9.1 [v2] API details v1 left open

- **Errors:** RFC 7807 `application/problem+json` (Spring `ProblemDetail`) with extra properties `code` (stable, documented), `correlationId`, and `errors[]` for field validation. Codes: `VALIDATION_ERROR`, `NOT_FOUND`, `IDEMPOTENCY_KEY_REUSED`, `INVALID_STATE_TRANSITION`, `INVALID_WORKFLOW_DEFINITION`, `PAYLOAD_TOO_LARGE`, `UNAUTHORIZED`, `FORBIDDEN`, `INTERNAL_ERROR`.
- **Status codes:** 201 created, 200 idempotent replay, 202 accepted (cancel request on a running job), 400/422 validation, 404 not found **or belongs to another tenant** (never reveal existence), 409 conflict/invalid transition.
- **Pagination:** keyset (`cursor`, `limit` max 100) ordered by `(created_at DESC, id DESC)`; response `{items, nextCursor}`. No unbounded list endpoint.
- **Filters on `GET /api/v1/jobs`:** `status`, `jobType`, `createdAfter/Before`.
- **Headers:** `Idempotency-Key` (request), `Idempotent-Replayed` (response), `X-Correlation-Id`, `X-Tenant-Id` (from the trusted gateway only).
- **Never return** `payload` of other tenants, internal lease fields (`lease_owner`, `fencing_token`) or stack traces.
- Each endpoint is documented (OpenAPI or `docs/api.md`) at the time it is added, not later.


---

# 10. DATABASE AND TRANSACTION RULES

These requirements are mandatory.

## 10.1 Transaction boundaries

Database transactions should protect state transitions and related writes.

Examples:

- Job submission and idempotency record creation.
- Job claiming and ownership assignment.
- Attempt creation and job transition.
- Workflow state transition and workflow event insertion.
- Domain state update and outbox record insertion.

Do not keep transactions open while performing long-running job handlers or remote network calls.

## 10.2 Concurrent claiming

Claiming must be implemented using database-level concurrency control.

Use a short transaction that locks and updates eligible rows.

`SKIP LOCKED` allows multiple claimers to skip jobs already locked by another transaction.

Do not confuse atomic claiming with exactly-once execution.

## 10.3 Fencing

Every execution ownership generation must have a monotonically increasing fencing token.

State-changing operations must verify that the supplied token matches the current valid token.

Use conditional updates or equivalent transactionally safe mechanisms.

## 10.4 Indexing

Create indexes based on actual access patterns.

Potential access patterns include:

- Pending jobs ordered by eligibility.
- Jobs belonging to a tenant.
- Jobs by status.
- Jobs by scheduled execution time.
- Attempts by job.
- Workflows by tenant and status.
- Workflow steps by workflow and status.
- Unpublished outbox records.
- Dead-letter records by creation time.

Do not create indexes without considering write overhead and query requirements.

## 10.5 Migrations

Every schema change must be represented through Flyway migrations.

Never edit an already-applied migration as a routine way to change an existing database schema.

Create a new migration.

Do not use Hibernate automatic schema updates as the migration strategy.

## 10.6 [v2] Reference SQL patterns (authoritative; implement exactly, then test)

| Operation | Pattern | Why |
|---|---|---|
| Claim | One CTE statement: `SELECT ... FOR UPDATE SKIP LOCKED LIMIT n` feeding `UPDATE ... RETURNING` (full text in the Phase 1 guide) | Atomic, one round trip, locks released at commit, handler runs afterwards |
| Heartbeat | `UPDATE jobs SET lease_expires_at = now() + ..., heartbeat_at = now() WHERE id=? AND status='RUNNING' AND fencing_token=? AND lease_owner=? RETURNING cancel_requested_at IS NOT NULL` | `0 rows` ⇒ ownership lost ⇒ stop |
| Complete / fail / release | Same `WHERE` guard (`status='RUNNING' AND fencing_token=? AND lease_owner=?`) | Stale owners cannot write |
| Recover expired | `SELECT ... WHERE status='RUNNING' AND lease_expires_at < now() ORDER BY lease_expires_at LIMIT n FOR UPDATE SKIP LOCKED`, then per row in the same transaction: attempt → `LEASE_EXPIRED`, apply retry decision | Multiple recoverers never touch the same row |
| Cancel | `UPDATE ... SET status='CANCELLED' WHERE id=? AND tenant_id=? AND status='PENDING'`; for running: `SET cancel_requested_at = now() WHERE ... AND status='RUNNING'` | Cannot overwrite a terminal job |
| Idempotent insert | `INSERT ... ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING id` | Race-free de-duplication |
| Workflow evaluation | `SELECT ... FROM workflows WHERE id=? FOR UPDATE` before any step change | Serialises `advance()` per workflow |

A fencing token identifies an **ownership generation**: it increases on every claim and is never reused. Stale writes are rejected because either the status is no longer `RUNNING` or the token no longer matches.

## 10.7 [v2] Time source

Use PostgreSQL `now()` (transaction start time) inside SQL for `lease_expires_at`, `available_at` (retry delays) and recovery comparisons. Do not compute these in Java with `Instant.now()`. Java time is used only for logging, metrics durations and API timestamps returned to clients. Document that all application nodes still need reasonable NTP for log correlation, but correctness does not depend on it.

## 10.8 [v2] Connection pool sizing

Each in-flight job holds **no** connection while the handler runs (claim and finish are short transactions). Required connections ≈ worker claimers + heartbeater + recovery + reconciler + relay (1 dedicated) + API concurrency headroom. Set `spring.datasource.hikari.maximum-pool-size` from that formula, record it in `docs/architecture.md`, and add a test or load check that no thread waits for a connection under the Phase 3 stress scenario.


---

# 11. SECURITY REQUIREMENTS

The engine is initially expected to receive requests from a trusted API gateway or controlled client environment.

It does not implement the full API-key and JWT management system belonging to the separate gateway project.

However, the engine must not expose unauthenticated public administration or execution endpoints.

Requirements:

- [ ] Define trusted service authentication.
- [ ] Protect internal operational endpoints.
- [ ] Validate incoming payloads.
- [ ] Limit payload size.
- [ ] Avoid arbitrary code execution from job definitions.
- [ ] Avoid unsafe Java deserialization.
- [ ] Protect database credentials.
- [ ] Avoid logging secrets.
- [ ] Define tenant isolation boundaries.
- [ ] Prevent one tenant from reading another tenant's jobs or workflows.

Gateway-signed requests may be introduced during integration with Project B. Until then, use an explicit development authentication strategy and document its limitations.

## 11.1 [v2] Development authentication strategy (decision required in Phase 1)

Until the gateway exists, use this explicit, documented scheme:
- Every non-actuator request must carry `X-Weftline-Api-Key`, compared in constant time with `WEFTLINE_API_KEY` (from the environment). Missing/invalid ⇒ 401.
- Only after the key is valid is `X-Tenant-Id` trusted and placed into `TenantContext`. Every facade method requires `tenantId`; repositories filter by it; cross-tenant access returns 404 (test it).
- Internal/admin endpoints (`/api/v1/admin/**`, dead-letter reprocess, tenant scheduling) require a second, different key (`WEFTLINE_ADMIN_KEY`).
- Actuator: `health` and `info` only, on the same port in development; production exposes the management port separately or protects it.
- Limitations to document: shared secret, no per-user identity, no rotation. Replace with gateway-signed requests in the integration phase.
- Payload limits: reject bodies above a configured maximum before parsing (server-level limit + `PAYLOAD_TOO_LARGE`); the database also has a size check (Phase 1 migration).
- Job/workflow definitions are **data**, never code: no class names, no expressions, no deserialisation of Java objects. Use Jackson with default typing disabled.


---

# 12. TESTING REQUIREMENTS

Testing must exist at multiple levels.

| Test type | Purpose |
|---|---|
| Unit tests | Validate domain logic and state transitions |
| Repository tests | Validate persistence and query behavior |
| Integration tests | Validate Spring and PostgreSQL interactions |
| Concurrency tests | Validate atomic claiming and ownership |
| Failure tests | Validate recovery and retries |
| API tests | Validate HTTP contracts |
| Workflow tests | Validate DAG and compensation behavior |
| Performance tests | Measure throughput and latency |

### Testing rules

- Do not mock PostgreSQL when testing PostgreSQL locking behavior.
- Use Testcontainers for database integration tests.
- Use deterministic test data.
- Avoid flaky tests based on arbitrary sleeps where synchronization mechanisms can be used.
- Test transaction rollback behavior.
- Test concurrent operations using independent transactions.
- Ensure tests clean up their data.
- Never claim that a test passed without running it.

## 12.1 [v2] Test pyramid, tooling and naming

- **Naming:** unit tests `*Test` (surefire, no Spring, no Docker); integration tests `*IT` (failsafe, Testcontainers). `./mvnw verify` runs both. Slow/stress tests carry a `@Tag("slow")` and run in a nightly CI job.
- **Database:** one shared PostgreSQL container per test run (verify the container reuse approach for the installed Testcontainers version), data cleaned between tests, Flyway migrations applied exactly as in production.
- **Concurrency tests:** release threads together with a barrier, assert on database state afterwards, repeat the critical ones many times (a test that passes once proves little).
- **No sleeps for synchronisation:** use latches/phasers or a polling helper with a timeout.
- **Each migration** is tested by starting from the previous schema version with representative data, applying it, and running a smoke query.
- **Mutation of history:** a test proves `workflow_events` cannot be updated or deleted.
- **Coverage is not a goal;** every guarantee in Section 7 of the README must map to at least one named test. Maintain that mapping table in `docs/testing.md`.


---

# 13. DEFINITION OF DONE

A feature is complete only when all applicable conditions are satisfied.

- [ ] Requirements are implemented.
- [ ] Architecture boundaries are respected.
- [ ] Input validation exists.
- [ ] Error handling exists.
- [ ] Database changes have Flyway migrations.
- [ ] Relevant unit tests exist.
- [ ] Relevant integration tests exist.
- [ ] Concurrency or failure tests exist where applicable.
- [ ] Maven build succeeds.
- [ ] Existing tests still pass.
- [ ] API documentation is updated.
- [ ] README or technical documentation is updated when needed.
- [ ] `status.md` is updated.
- [ ] No temporary debugging code remains.
- [ ] No credentials or secrets are committed.

A feature must not be marked complete just because the application compiles.

---

# 14. CODING AGENT EXECUTION PROTOCOL

Every coding agent working on Weftline must follow this protocol.

## Before implementation

1. Read `README.md`.
2. Read `workflow.md`.
3. Read `status.md`.
4. Inspect the repository.
5. Identify the active development phase.
6. Inspect existing implementation and tests.
7. Identify dependencies and architectural constraints.
8. Present a concise implementation plan when the task is substantial.

## During implementation

1. Work only within the active phase unless explicitly instructed otherwise.
2. Implement small, logically complete changes.
3. Preserve existing working behavior.
4. Avoid unrelated refactoring.
5. Add tests alongside implementation.
6. Run relevant tests.
7. Inspect generated database migrations.
8. Check transaction boundaries.
9. Check concurrency implications.
10. Document important decisions.

## After implementation

The agent must report:

### 1. Work completed

List the actual features implemented.

### 2. Files changed

List created, modified and deleted files.

### 3. Architectural decisions

Explain important implementation decisions.

### 4. Tests executed

List the commands executed and their actual results.

### 5. Remaining issues

Identify incomplete functionality, known limitations and technical debt.

### 6. Next recommended task

Identify the smallest logical next task within the current phase.

### 7. Status update

Update `status.md` with the actual project state.

## Strict prohibitions

The coding agent MUST NOT:

- Implement all phases in a single operation.
- Skip acceptance criteria.
- Replace PostgreSQL with an in-memory queue.
- Introduce Redis or RabbitMQ.
- Introduce Kafka before Phase 7.
- Introduce DAG execution before Phase 4.
- Introduce saga compensation before Phase 5.
- Introduce tenant fairness before Phase 6.
- Start Phase 9 (splitting the monolith) without explicit human approval recorded in `status.md`.
- Implement a [v2] proposal (P1–P14) as if it were approved before the human has answered; implement v1 behaviour and note the open decision.
- Claim exactly-once execution.
- Hold database locks during long-running jobs.
- Trust expired worker ownership.
- Bypass fencing checks.
- Silently change state machines.
- Silently modify API contracts.
- Delete database volumes or existing data to fix migration problems.
- Rewrite Flyway migration history without an explicit recovery plan.
- Add dependencies without explaining their purpose.
- Mark untested functionality as complete.
- Create unnecessary files or modules.
- Modify unrelated parts of the repository.

If a requirement is ambiguous or conflicts with the existing architecture, explain the conflict and ask for clarification rather than silently inventing a new design.

---

# 15. STATUS TRACKING

`status.md` is the current implementation progress record.

It must contain:

- Current development phase.
- Overall completion status.
- Completed features.
- In-progress features.
- Pending features.
- Tests passed.
- Tests failing.
- Known issues.
- Last completed milestone.
- Next recommended task.

Update it after every meaningful implementation milestone.

Do not use it as a replacement for this document.

`workflow.md` defines what should be built.

`status.md` records what has actually been built.

`README.md` explains the project to users and contributors.

---

# 16. FINAL PROJECT COMPLETION CRITERIA

Weftline's initial full scope is complete when:

### Job engine

- [ ] Persistent job submission.
- [ ] Concurrent PostgreSQL job claiming.
- [ ] Managed worker execution.
- [ ] Job state transitions.
- [ ] Execution attempt history.
- [ ] Idempotent submission.
- [ ] Retries and backoff.
- [ ] Dead-letter handling.
- [ ] Leases and heartbeats.
- [ ] Expired-lease recovery.
- [ ] Fencing token enforcement.
- [ ] Cancellation behavior.

### Workflow engine

- [ ] Workflow definitions.
- [ ] DAG validation.
- [ ] Dependency-based execution.
- [ ] Conditional steps.
- [ ] Workflow state management.
- [ ] Restart recovery.
- [ ] Saga compensation.
- [ ] Compensation failure recovery.

### Scheduling

- [ ] Tenant-aware job scheduling.
- [ ] Round-robin or equivalent fair selection.
- [ ] Weighted tenant scheduling.
- [ ] Fairness tests.

### Event infrastructure

- [ ] Append-only workflow history.
- [ ] Transactional outbox.
- [ ] Kafka event publishing.
- [ ] Duplicate-safe event handling.

### Production engineering

- [ ] Unit testing.
- [ ] PostgreSQL integration testing.
- [ ] Concurrency testing.
- [ ] Failure injection testing.
- [ ] Testcontainers.
- [ ] Docker Compose (`compose.yaml`).
- [ ] Actuator health endpoints.
- [ ] Micrometer metrics.
- [ ] Structured logging.
- [ ] Graceful shutdown.
- [ ] Performance benchmarks.
- [ ] Complete technical documentation.

---

# 17. FINAL ENGINEERING PRINCIPLE

Weftline should be developed as a serious backend infrastructure system.

The quality of the project will be measured by the correctness of its behavior under concurrency, failures, restarts and partial execution.

A simple feature implemented correctly is more valuable than an advanced feature implemented unreliably.

**Development priority:**

```text
CORRECTNESS
     |
     v
DURABILITY
     |
     v
CONCURRENCY SAFETY
     |
     v
FAILURE RECOVERY
     |
     v
WORKFLOW ORCHESTRATION
     |
     v
FAIR SCHEDULING
     |
     v
EVENT INFRASTRUCTURE
     |
     v
OBSERVABILITY AND PERFORMANCE
```

Do not optimize prematurely.

Do not expand scope unnecessarily.

Do not sacrifice correctness to finish features faster.

**Build Weftline incrementally. Verify every guarantee. Document every important engineering decision.**

---

# APPENDIX A [v2] — VERIFICATION COMMANDS

Run from the repository root. On Windows use `mvnw.cmd` and `;` (older PowerShell) instead of `&&`.

| Check | Command |
|---|---|
| Build + unit + integration tests | `./mvnw -B clean verify` |
| Unit tests only | `./mvnw -B test` |
| One integration test | `./mvnw -B -Dit.test=JobClaimIT verify` (verify the flag for the installed failsafe version) |
| Architecture boundaries | `./mvnw -B -Dtest=ModuleBoundariesTest test` |
| Start local database | `docker compose up -d postgres` and `docker compose ps` |
| Compose valid | `docker compose config -q` |
| Run the app | `./mvnw spring-boot:run` (env vars from `.env`) |
| Health | `curl http://localhost:8080/actuator/health` |
| Migration state | query `flyway_schema_history` or run the Flyway info goal if configured |
| Container image | `docker build -t weftline:dev .` |

If a command does not exist yet, say so and propose adding it. Never claim a result without running it.

# APPENDIX B [v2] — DEPENDENCIES BY PHASE (each needs human approval when first added)

| Phase | Dependencies | Purpose |
|---|---|---|
| 0 | Spring Boot starters: web, validation, data-jpa, jdbc, actuator; PostgreSQL driver; Flyway core + Flyway PostgreSQL module; Testcontainers (PostgreSQL) + Boot Testcontainers support; `spring-boot-starter-test`; ArchUnit (test) | Foundation + boundary enforcement |
| 1 | springdoc-openapi (optional; or hand-written docs) | API documentation |
| 3 | Awaitility (optional, test); Toxiproxy via Testcontainers (optional) | Condition waiting; connection-fault injection |
| 7 | Spring for Apache Kafka (or the Kafka client); Kafka Testcontainers | Outbox relay |
| 8 | Micrometer registry for the chosen backend (e.g. Prometheus); JMH or an external load tool (optional) | Metrics, benchmarks |
| any | Anything else | Ask first: purpose, standard-library/existing alternative, licence, maintenance health |

Do not pin versions from this document or from memory: use the Boot-managed versions and record exact versions in `status.md`.

# APPENDIX C [v2] — HALLUCINATION HOTSPOTS (verify against the installed version before use)

- **Spring Boot major-version changes:** starter names, auto-configuration packages and property names. Check the migration guide for the version you chose.
- **Flyway:** PostgreSQL support lives in a separate artifact in recent majors; behaviour for empty/comment-only migrations.
- **Hibernate/JPA:** JSON column mapping annotations differ by Hibernate version; `@Lock(PESSIMISTIC_WRITE)` behaviour; open-in-view default is `true`, turn it off.
- **Spring JDBC named parameters:** collections expand for `IN (:list)`; PostgreSQL `::` casts versus `CAST(... AS ...)`.
- **Spring transactions:** `@TransactionalEventListener` phases and the need for `REQUIRES_NEW` when writing after commit; self-invocation bypasses proxies.
- **Testcontainers:** module/artifact names and the container-connection annotation changed across major versions; container reuse.
- **ArchUnit:** predicate and package-pattern syntax.
- **Kafka client/Spring Kafka:** idempotent producer and ordering-related properties; KRaft image tags.
- **Micrometer/Actuator:** meter naming conventions, exposure properties.
- **PostgreSQL:** advisory-lock semantics with connection pools (the lock belongs to the *session*), `make_interval`, `FOR UPDATE SKIP LOCKED` restrictions (not allowed together with window functions or `DISTINCT` in the same query level).
- **Windows/PowerShell:** line endings, `&&`, path separators, Docker Desktop requirements.

# APPENDIX D [v2] — STARTER PROMPTS FOR THE HUMAN

**Any task**
```text
Read README.md, workflow.md (Sections 0-5 and the guide for the current phase) and status.md.
Task: <one small task from the current phase's file list>
Acceptance criteria: <how we will know it is done>
Follow Section 14: inspect, plan (wait for approval if it changes a schema, API, dependency or state machine),
implement test-first in small steps, run the real commands, and report with actual output.
```

**Recommended first five tasks (Phase 0)**
1. "Do tasks 0.1–0.3: `pom.xml`, Maven wrapper, `.gitignore`, `.env.example`, `WeftlineApplication`. Show me the chosen versions."
2. "Do tasks 0.4–0.7: `application.yml`, properties record, package skeleton, `V1__baseline.sql`."
3. "Do tasks 0.8–0.10: `compose.yaml`, `Dockerfile`, context test with Testcontainers."
4. "Do tasks 0.11–0.12: `ModuleBoundariesTest` and CI."
5. "Do tasks 0.13–0.14: docs skeletons and update `status.md`."

**`status.md` additions (v2):** add sections *Decisions (P1–P14)*, *Versions in use*, *Known limitations (for example: Phase 1 jobs left `RUNNING` after a crash stay stuck until Phase 2 recovery)*, and *Open questions for the human*.

---

**End of workflow.md (v2). Build Weftline incrementally. Verify every guarantee. Document every important engineering decision.**