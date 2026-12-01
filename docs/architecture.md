# Architecture

ArcRun coordinates work performed by external HTTP services. PostgreSQL stores task state, dependencies, scheduling reservations, and pending notifications. An Actix Web server exposes the API; background workers schedule tasks and deliver webhooks.

For API contracts, see the [API reference](api.md). For implementation details of scheduling and delivery, see [Workers](workers.md) and [Webhooks](webhooks.md).

## Request and execution flow

```text
Client ── POST /task ──> API ── transaction ──> PostgreSQL
                                                 │
                                            Start worker
                                                 │
                                            on_start HTTP
                                                 ▼
                                         External service
                                                 │
                                        PATCH /task/{id}
                                                 ▼
                           Status + propagation + notification queue
                                                 │
                                          Delivery worker
                                                 │
                                      End / cancel / batch webhook
```

Task creation validates the complete request before inserting tasks, dependency links, and actions in a transaction. Tasks receive server-generated UUIDs; local IDs resolve dependencies within the request. Dependencies must reference earlier tasks, so input order prevents cycles.

Tasks without deduplication checks are inserted in groups. Inserts are split to stay within PostgreSQL's bind-parameter limit while sharing the same transaction. Deduplication checks can see tasks inserted earlier in that transaction.

Before inserting tasks, the transaction collects the applicable dedupe advisory keys for the entire request, sorts/deduplicates them and acquires them in one ordered statement. Missing-field matchers contribute no lock. Dedupe checks and task inserts retain input order; only lock acquisition moves earlier. Keys stay held until commit/rollback, so requests with overlapping keys wait consistently even when their task orders differ. A batch without applicable keys issues no advisory-lock query.

## Transaction boundaries

| Operation | Committed together |
|-----------|--------------------|
| Task creation | Tasks, actions, dependency links, optional batch identity and completion actions |
| Scheduling claim | Pending → Claimed transition and all rule reservations |
| Successful start | Claimed → Running or AwaitingStartAck transition, start execution result, and a valid cancel action returned by the receiver |
| Explicit start ACK | Move a dispatched Claimed or AwaitingStartAck task to Running and set its start time once |
| Terminal transition | Final status, dependency propagation, rule release, batch progress, and queued notifications |
| Counter flush | Counter increments, activity timestamp, and reduced capacity reservations |
| Notification completion | Removal from the queue and insertion into delivery history |
| Archiving | Task move to the archive and removal of associated actions, links, and webhook records |

A successful completion API response means the state change and its notifications are durable. It does not mean webhook receivers have acknowledged those notifications.

Counter updates accepted by `PUT /task/{id}` are an exception: they enter an in-memory queue and become durable at flush time. See [counter updates](api.md#update-progress-counters).

## Dependency propagation

Each task stores counts of outstanding dependencies. A parent reaching a terminal state satisfies completion-only dependencies. A failed or canceled parent causes children requiring success to fail; that failure can propagate through further required-success edges.

Failure propagation processes the graph one level at a time. Guarded updates ensure that a child reached through several paths is terminalized once. All resulting state changes and notifications belong to the originating transaction.

Before a terminal transition writes anything, `prepare_transition` reads the root's eligibility and direct links. A leaf completion needs only its guarded root UPDATE. Otherwise, one SQL statement locks the whole possible downward write set in UUID order: root plus direct children for success; the nonterminal closure through required-success edges plus one hop of all children for failure/cancellation/timeout. The original direct-link read is reused by propagation, whose per-frontier lock queries are removed.

This set is conservative: terminal states cannot be reopened and edges cannot be added to a committed graph. Eligibility is checked again after locking. Already-terminal PATCH requests avoid traversing or locking descendants. An aggregate consumes the complete locking CTE and returns only the root status; the closure stays in PostgreSQL, where its traversal, materialization and sort still cost CPU and memory. The Rust frontier walk and its accumulated failed IDs remain unchanged.

All blocking task locks precede batch and reservation locks. Dead-end ancestor acquisition remains nonblocking (`SKIP LOCKED`), before batch/slot writes. Flushes, batch stop, rule edits and rule-free batch claims follow the same global task order; retention only processes its nonblocking locked subset. No batch-wide mutex or generic transaction retry is added. Insertion orders all dedupe advisory keys before its task writes, as described above.

Paused tasks still receive dependency-counter updates and can fail because a required parent failed. A paused task whose dependencies are satisfied stays Paused until explicitly resumed.

When enabled, dead-end cancellation also walks upward: a non-terminal ancestor whose children are all terminal can be canceled. `dead_end_barrier` stops further traversal above that task. See [task lifecycle](concepts.md#task-lifecycle).

## Domain constraints

`TerminalStatus` wraps a task status only after verifying that it is Success, Failure, or Canceled. Its private field prevents callers from constructing an end notification for Pending, Waiting, Claimed, Running, or Paused tasks.

The outbox accepts a `TaskNotification` (End or Cancel) and derives its trigger, condition, and idempotency key. Callers cannot supply inconsistent combinations or route Start/BatchComplete through this task-notification interface. Batch completion has a separate enqueue function that derives the batch key.

These types constrain in-process operations. Database transactions and guarded updates still enforce concurrent state changes; the types do not prove that a database row has remained in the same state since it was read.

## Persistent data

The authoritative column definitions are in `src/schema.rs`; schema changes are under `migrations/`.

| Table | Responsibility |
|-------|----------------|
| `task` | Active and recent terminal tasks, metadata, progress counters, dependency counters, and scheduling reservations |
| `link` | Parent/child edges with their `requires_success` flag |
| `action` | Task webhook definitions and their lifecycle triggers |
| `batch` | Optional batch identity, completion actions, and the number of non-terminal tasks |
| `batch_catalog` | One row per nonempty hot batch, with minimum/maximum task creation timestamps |
| `rule_slot` | Shared concurrency counts and capacity charges used during admission |
| `webhook_outbox` | Pending end, cancel, and batch-complete deliveries, including retry time and lease token |
| `webhook_execution` | Start-execution idempotency records and completed delivery history |
| `task_archive` | Archived task records plus `archived_at` |

Every task has a `batch_id`. A separate `batch` row is created only when completion actions, scope, or metadata are supplied. Every nonempty hot batch has a separate `batch_catalog` entry; this never creates a completion record or a `remaining` counter.

The outbox contains only pending deliveries and has no status column. A terminal delivery is removed from that table and recorded in `webhook_execution` as `success` or `exhausted`. A unique event key and a history check prevent a completed event from being enqueued again.

## Scheduling and multiple replicas

Each server runs its own workers. A PostgreSQL advisory lock on a dedicated connection elects one active scheduler. Other replicas retry leadership acquisition; a dropped connection releases the lock.

Rule admission uses database rows, so concurrency and capacity reservations are atomic. Delivery workers claim notifications with `FOR UPDATE SKIP LOCKED`, a timed lease, and a fencing token. A worker with an expired token cannot overwrite the result of a newer claim, though duplicate HTTP delivery remains possible.

In-process notifications wake the scheduler and delivery worker after relevant commits. Polling remains necessary for missed wakeups, retry deadlines, and work committed by other replicas.

## Retention and reads

Retention moves eligible terminal tasks into `task_archive`. `GET /task/{id}` falls back to this archive and returns the usual task shape with an empty `actions` array. Listings, DAGs, batch statistics, and lifecycle writes operate on the main task table.

Archiving waits for pending task notifications and batch-completion requirements. This preserves the records needed to compute the final batch payload. An optional archive-retention period eventually deletes archived records; its default of zero keeps them indefinitely.

`GET /batches` selects pages without task filters from `batch_catalog`, indexed by `(first_created_at DESC, batch_id DESC)`. Optional batch scope/metadata/search filters still apply. Matching kinds and all-task status counts/dates are aggregated only for the selected page using the task batch index. All reads share one SQL statement and snapshot; no status counters are added.

Task filters (`kind`, `status`, `name`, creation bounds) retain the grouped selection query: a batch ranks by its earliest **matching** task, which can differ from its earliest hot task. This also preserves heterogeneous legacy timestamps. Task indexes remain available to selective searches; their selection cost still depends on matching task history. Deep `page` offsets still visit skipped candidates; the HTTP pagination contract is unchanged.

The catalog is maintained by **statement-level INSERT/DELETE triggers**, including writes from older replicas during an upgrade. Creation groups only the inserted rows; additional dedupe runs with the same timestamp do not rewrite the catalog tuple. Empty/all-deduped requests have no entry. Retention locks the affected catalog rows in UUID order after its task locks, then reads survivors in separate statements with fresh READ COMMITTED snapshots. Uniform batches need only an existence probe; heterogeneous batches recompute their extrema. The final hot task's archival removes the entry in the same transaction. Claims, heartbeats, terminal transitions and archive purges do not touch the catalog.

`task.batch_id` and `task.created_at` are immutable through the API. Direct SQL that changes those columns, disables triggers or truncates tasks must rebuild the catalog in the same maintenance transaction (lock `task`, clear `batch_catalog`, group hot tasks by batch to insert their min/max creation dates). There is intentionally no UPDATE trigger or per-transition catalog lock.

Migration `2026-10-12-000001_batch_catalog` takes a SHARE ROW EXCLUSIVE lock on `task`, backfills current hot batches and installs the triggers atomically. **Task writes wait during this one-time backfill/index build**; ordinary reads continue. Old replicas remain compatible after commit because maintenance lives in the database. The catalog has no foreign key to the optional `batch` or the archive. Rollback removes its triggers, functions and table without modifying tasks or completion records.

## Connections and failure handling

API handlers acquire connections through retry and circuit-breaker logic. The breaker rejects acquisition while open, probes recovery after a delay, and closes after enough successful probes. Health and readiness endpoints use a separate two-second acquisition bound.

Start and delivery webhooks release their pool connections during HTTP execution. Both admit work only into free execution slots and refill without waiting for slower requests. Delivery coalesces ready results and borrows one connection for their fenced marks and the next claim/preparation. Pool errors retain delivery results within the concurrency bound. Size the pool with handlers and other workers in mind.

## Code map

| Location | Responsibility |
|----------|----------------|
| `src/main.rs` | Configuration, migrations, middleware, HTTP server, and worker startup |
| `src/handlers/` | Routes, HTTP handlers, and OpenAPI annotations |
| `src/dtos/` | Request, response, and query types |
| `src/models.rs`, `src/schema.rs` | Persistent models and Diesel schema |
| `src/db/` | Queries, transactions, lifecycle changes, reservations, and outbox operations |
| `src/workers/` | Scheduling, propagation, timeout, delivery, counter flushing, retention, and sampling |
| `src/action.rs` | Outbound HTTP, event headers, callback URLs, and payload enrichment |
| `src/notification.rs` | Terminal-state validation and typed task notifications |
| `src/rule.rs` | Rule types and reservation keys |
| `src/validation/` | Payload validation and webhook URL checks |
| `src/auth.rs` | Optional bearer authentication |
| `src/config.rs` | Environment configuration and defaults |
| `src/metrics.rs`, `src/tracing.rs` | Prometheus and OpenTelemetry instrumentation |
| `sdk/` | Rust client library |
| `tests/integration/` | PostgreSQL-backed integration tests |
| `static/dag.html` | Built-in DAG viewer |
| `website/` | Documentation site built from `docs/` |
