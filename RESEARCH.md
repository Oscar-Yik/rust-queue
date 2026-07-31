# rust-queue: Design Research

A distributed message queue built in Rust, purpose-built to sit between the React monitor UI
and the scheduler cluster in [Paxos-Serverless-Platform](../Other_Work/Paxos-Serverless-Platform).

---

## The Existing System

Before designing the queue, understanding what it integrates with is essential.

### Paxos-Serverless-Platform Architecture

```
React UI (port 5173)
    │  WebSocket ← ClusterState (pushed every 1s)
    │  POST /tasks/predefined { script_name, ram_mb }
    ▼
Monitor Gateway (port 8080)
    │  Discovers leader by polling all 3 schedulers
    │  Forwards POST to leader
    ▼
Scheduler Leader (port 8000)  ←──── Followers (ports 8001, 8002)
    │  1. Validate (script exists, pending < 10)        │
    │  2. Paxos commit → PENDING (quorum write)         │  Paxos: UDP 5000 (prepare/promise/accept/commit)
    │  3. Return { task_id, status: PENDING }           │  Log sync: TCP 6000
    │  [every 2s: task_orchestrator_loop]               │
    │  4. Paxos commit → ASSIGNED                       │
    │  5. TCP connect to worker, push TaskAssignmentMsg ◄──── Worker heartbeats (UDP 5000)
    ▼
Worker Containers (docker, 1–5 instances)
    │  6. Execute python subprocess (20s timeout)
    │  7. Write result to ./tasks/results/task_{id}_{token}
    │  8. Send TaskFinishedMessage to scheduler (TCP, infinite retry)
    ▼
Scheduler: fencing check, Paxos commit → COMPLETED
```

The "queue" today is the Paxos log itself plus the in-memory `TaskRegistry.tasks` dict on
the leader. Tasks in `status=PENDING` are the queue. There is no separate queue service.

### Submission Payload

The only job submission format in the system:
```json
POST /tasks/predefined
{ "script_name": "hello_world.py", "ram_mb": 512 }
```

Scripts must exist as files on the shared Docker volume at `./tasks/{script_name}`. Clients
cannot upload code — they name a pre-existing script. The monitor's `GET /scripts/predefined`
lists available scripts.

---

## Problems the Queue Solves

### Problem 1: Hard backpressure limit of 10 tasks (HTTP 429)

The scheduler enforces `MAX_PENDING_TASKS = 10`. If the client submits an 11th task before
any have been dispatched to workers, the API returns 429. The client (React UI or any caller)
must retry manually. There is no buffering — surplus requests are simply dropped.

With rust-queue between the monitor and the scheduler, the queue absorbs any number of
submitted jobs and delivers them to the scheduler only when it has capacity. React never sees
a 429 from job submission.

### Problem 2: Leader dependency during submission (HTTP 503)

The scheduler enforces leader-only writes. During a Paxos leader election (which takes up to
5 seconds), all task submission attempts to the monitor return 503. The monitor does route to
the leader, but if the leader just changed, there's a race.

With rust-queue, React submits to the queue and gets 202 immediately, regardless of leader
state. The queue is always available (single broker — no Paxos needed because durability
comes from SQLite, not consensus).

### Problem 3: Tight coupling between ingestion and execution capacity

Currently, submission and execution are the same operation — submitting a task IS committing
it to the Paxos log. If the Paxos commit fails (3 retries, then 500), the job is lost.

With rust-queue, submission is decoupled from execution. The job is durable in the queue as
soon as the producer gets 202. It stays there until the scheduler successfully commits it to
Paxos and acks it.

### Problem 4: The phantom task bug (partial mitigation)

Documented in the platform: if the scheduler crashes after committing ASSIGNED to Paxos but
before the TCP handshake with the worker completes, the task is stuck in ASSIGNED state
forever (the worker never got the message, but the task is not PENDING so it won't be
re-dispatched).

rust-queue does not fix this bug — it lives inside the scheduler's internal state machine.
But it prevents the analogous bug at the submission layer: if the scheduler crashes after
pulling a job from rust-queue but before committing PENDING to Paxos, the ack_timeout on
the queue message causes the job to be requeued and retried.

---

## Architecture With rust-queue

```
React UI (port 5173)
    │  POST /topics/scheduler.jobs/messages
    │      payload: { "script_name": "hello_world.py", "ram_mb": 512 }
    ▼
rust-queue broker (port 7400)
    │  stores message durably (SQLite)
    │  notifies waiting consumers
    ▼                                     ▲ ack (after Paxos PENDING commit)
Scheduler Leader — queue_pull_loop
    │  GET /topics/scheduler.jobs/messages/next?timeout=5s
    │  (only pulls when pending count < MAX_PENDING_TASKS)
    │  enqueues internally (TaskRegistry.add_task)
    │  Paxos commit → PENDING
    │  POST /topics/scheduler.jobs/messages/{id}/ack
    │  [continues as before]
    ▼
Workers → Paxos ASSIGNED/COMPLETED (unchanged)
```

The monitor gateway changes: instead of forwarding `POST /tasks/predefined` to the scheduler,
it posts to rust-queue. Everything else in the monitor (WebSocket push, cluster state
aggregation, chaos injection) is unchanged.

The scheduler gains one new component: `queue_pull_loop` — an async loop that pulls from
rust-queue, submits internally, and acks. The existing orchestrator loop, Paxos machinery,
TCP worker dispatch, and result handling are untouched.

---

## Core Design Decisions

### 1. Storage: SQLite

Three options considered:

**In-memory only** — `VecDeque<Message>` per topic, `Mutex`-protected.
Lost on restart. Unacceptable: if rust-queue restarts, all buffered jobs disappear.

**Write-ahead log (WAL) on disk** — every enqueue is an `fsync`'d append.
Durable and fast but requires implementing segment rotation and compaction. More complexity
than this exercise needs in phase 1.

**SQLite** — each message is a row; state transitions are column updates.
ACID transactions make the "claim exactly one message" operation atomic without hand-rolling
locks. Restart recovery is a query. Schema is self-documenting.

**Decision: SQLite.** Write throughput (~10k–50k ops/sec in WAL mode) is far above what a
scheduler submission interface needs. The atomic claim eliminates an entire class of race
conditions.

Schema:
```sql
CREATE TABLE messages (
    id           TEXT PRIMARY KEY,  -- UUID v4
    topic        TEXT NOT NULL,
    payload      TEXT NOT NULL,     -- JSON blob (opaque to the broker)
    state        TEXT NOT NULL DEFAULT 'pending', -- pending|inflight|acked|dead
    enqueued_at  INTEGER NOT NULL,  -- unix millis
    inflight_at  INTEGER,
    ack_deadline INTEGER,           -- inflight_at + ack_timeout_ms
    attempts     INTEGER NOT NULL DEFAULT 0,
    consumer_id  TEXT               -- which scheduler claimed it
);
CREATE INDEX idx_messages_topic_state ON messages(topic, state, enqueued_at);
```

### 2. Transport: HTTP throughout

**Producer (React/Monitor → broker):** `POST /topics/{topic}/messages` — stateless HTTP.
React's `fetch()` already does this pattern. No persistent connection needed from the UI.

**Consumer (scheduler → broker):** Long-poll HTTP. The scheduler calls
`GET /topics/{topic}/messages/next?timeout=5s`. The broker holds the connection until a
message is available (or the timeout expires), then responds. No custom TCP protocol,
no WebSocket — the scheduler consumer is a simple HTTP client loop.

Long-poll is the right tradeoff here: the scheduler already has an async event loop
(asyncio), adding an `aiohttp` call to it is trivial. The connection-per-consumer overhead
is irrelevant with at most 3 scheduler nodes.

### 3. Concurrency: Tokio + Axum

**Tokio async** handles thousands of concurrent long-poll connections on a small thread pool.
`axum` for HTTP, `sqlx` with the SQLite feature for async DB access, `tokio::time::interval`
for the requeue background task.

Sync threads + channels would require one thread per waiting consumer. With only 3 potential
consumers that is fine, but Tokio is the standard Rust network service choice and costs nothing.

### 4. Delivery Guarantee: At-Least-Once

True exactly-once requires distributed transactions. We aim for **at-least-once with
idempotency hints**:

- The atomic SQL claim (`SELECT ... UPDATE` in a transaction) ensures each message goes to
  exactly one consumer at a time.
- If the scheduler crashes after claiming but before acking, the `ack_deadline` expires and
  the message returns to `pending`.
- The scheduler uses the message's UUID as an idempotency key when calling `add_task()`.
  If the same message is delivered twice (after a requeue), the second attempt either
  finds the task already in the registry (no-op) or Paxos rejects the duplicate commit.

This matches the guarantee of ActiveMQ and SQS: at-least-once, at-most-once in practice
with idempotent consumers.

### 5. Ack Timeout / Requeue Loop

A background Tokio task runs every 5 seconds:

```sql
-- Requeue expired in-flight messages that haven't exceeded retry limit
UPDATE messages
SET state = 'pending', consumer_id = NULL, inflight_at = NULL, ack_deadline = NULL,
    attempts = attempts + 1
WHERE state = 'inflight'
  AND ack_deadline < (unixepoch() * 1000)
  AND attempts < 3;

-- Move exhausted messages to dead state
UPDATE messages
SET state = 'dead'
WHERE state = 'inflight'
  AND ack_deadline < (unixepoch() * 1000)
  AND attempts >= 3;
```

Default `ack_timeout_ms`: 30 000 (30 seconds). This is comfortably above the Paxos commit
latency (typically <100ms) but below the TASK_TIMEOUT (20s) + orchestrator overhead.
If a scheduler crashes mid-commit, the job reappears in the queue within 30 seconds.

### 6. Consumer Pull Rate and Scheduler Backpressure

The scheduler's `queue_pull_loop` must respect `MAX_PENDING_TASKS = 10`:

```python
async def queue_pull_loop(self):
    while True:
        pending = len(self.task_registry.get_pending_tasks())
        if pending >= MAX_PENDING_TASKS:
            await asyncio.sleep(2)
            continue
        msg = await pull_from_queue(timeout=5)
        if msg is None:
            continue
        ok = await self.submit_internally(msg.payload)
        if ok:
            await ack(msg.id)
        else:
            await nack(msg.id)  # requeue immediately
```

This keeps the existing backpressure intact — the scheduler only asks for work it can absorb.
The difference is that "not ready" now means "wait in the queue" instead of "caller gets 429".

### 7. Topics

One topic covers the use case: `scheduler.jobs`. Topics are created implicitly on first
publish — no pre-registration needed.

The multi-topic API costs nothing in implementation and is useful for future extensions
(e.g., a `scheduler.priority.jobs` topic that the pull loop drains first).

### 8. Message Format

The broker stores the payload as an opaque JSON blob. The schema the scheduler cares about:

```json
{
  "id": "018f1b2c-7d3e-7a4f-9b2d-1c3e5a7f9b0d",
  "topic": "scheduler.jobs",
  "payload": {
    "script_name": "hello_world.py",
    "ram_mb": 512
  },
  "enqueued_at": 1722345678901,
  "attempts": 0
}
```

The broker never inspects `payload` contents. The scheduler parses it after claiming.

---

## API Reference

```
POST   /topics/{topic}/messages              → enqueue (202 Accepted)
GET    /topics/{topic}/messages/next         → claim next (200 or 204, long-poll)
POST   /topics/{topic}/messages/{id}/ack     → acknowledge
POST   /topics/{topic}/messages/{id}/nack    → reject, requeue immediately
GET    /topics/{topic}/messages/dead         → inspect dead-letter messages
DELETE /topics/{topic}/messages/{id}         → purge from dead queue
GET    /topics/{topic}/stats                 → { pending, inflight, acked, dead }
```

---

## Component Map

```
rust-queue/
├── src/
│   ├── main.rs              — startup, config, bind
│   ├── config.rs            — Config { port, db_path, ack_timeout_ms, max_attempts }
│   ├── broker/
│   │   ├── mod.rs           — Broker: SqlitePool + notifier map (topic → broadcast sender)
│   │   ├── store.rs         — enqueue, claim, ack, nack, requeue_expired, dead_list
│   │   └── requeue.rs       — background task: poll for expired in-flight messages
│   ├── api/
│   │   ├── mod.rs           — axum Router + CORS layer
│   │   ├── produce.rs       — POST /topics/{topic}/messages
│   │   ├── consume.rs       — GET /topics/{topic}/messages/next (long-poll)
│   │   ├── ack.rs           — POST /{id}/ack  POST /{id}/nack
│   │   └── admin.rs         — GET /stats  GET /dead  DELETE /dead/{id}
│   └── models.rs            — Message, MessageState, ApiError, ClaimResult
├── Cargo.toml
└── RESEARCH.md
```

---

## Dependencies

| Crate | Purpose | Notes |
|---|---|---|
| `tokio` | Async runtime | `features = ["full"]` |
| `axum` | HTTP framework | Pairs well with Tokio |
| `sqlx` | Async DB | `features = ["sqlite", "runtime-tokio", "macros"]` |
| `serde` / `serde_json` | Serialization | Payload stored as JSON text |
| `uuid` | Message IDs | `features = ["v4", "serde"]` |
| `thiserror` | Error types | |
| `tracing` / `tracing-subscriber` | Structured logging | |
| `tower-http` | CORS | React → broker cross-origin requests |

---

## What Changes in Paxos-Serverless-Platform

### monitor/api/routes.py
- `POST /tasks/predefined` handler: instead of forwarding to the scheduler leader, post to
  `rust-queue:7400/topics/scheduler.jobs/messages` and return 202.
- `GET /scripts/predefined` is unchanged — lists available `.py` files.

### scheduler/background.py (new: `queue_pull_loop`)
- New async background service, started only on the leader (same guard as `task_orchestrator_loop`).
- Long-polls rust-queue for the next job.
- Calls `task_registry.add_task()` internally (bypassing the external HTTP API).
- Acks on successful Paxos PENDING commit, nacks on failure.

### scheduler/api.py
- `POST /tasks/predefined` can be retained for direct testing / CLI use.
- The monitor no longer calls it for normal operation.

No changes to: Paxos manager, worker dispatch, result handling, autoscaler, or the React UI
components (they post to the monitor as before — the monitor's job submission URL just routes
to rust-queue instead of forwarding to the scheduler).

---

## What We Are Explicitly Not Building

- **Broker clustering.** One rust-queue instance. Scheduler redundancy comes from Paxos;
  queue redundancy is out of scope for this exercise.
- **Consumer groups / offset replay.** Each job goes to exactly one scheduler pull. Kafka-
  style fan-out is not needed here.
- **Authentication / TLS.** The broker runs inside the same Docker network (`cpsc416_net`)
  as the monitor and schedulers. No external exposure.
- **Arbitrary code submission.** The payload is `{ script_name, ram_mb }`. The scheduler
  still validates that the script file exists before committing.
- **Priority queues.** All jobs are FIFO within `scheduler.jobs`. A priority topic is a
  natural extension but not needed now.

---

## Phase Plan

**Phase 1 — Working broker**
- SQLite store: pending / inflight / acked / dead state machine
- HTTP produce, long-poll consume, ack/nack, stats, dead-letter endpoints
- Background requeue task
- CORS enabled (for React)

**Phase 2 — Integration with Paxos platform**
- Monitor: change `POST /tasks/predefined` to enqueue to rust-queue
- Scheduler: add `queue_pull_loop` that pulls, submits internally, acks
- Docker Compose: add rust-queue service on `cpsc416_net`, port 7400

**Phase 3 — Scheduler simulation (standalone test)**
- A second Rust binary that pulls from the queue in a loop, sleeps to simulate work, acks
- Run 3 instances to verify competing-consumer behavior before touching the Python scheduler

**Phase 4 — Observability**
- `GET /topics/{topic}/stats` — pending / inflight / dead counts
- Prometheus `/metrics` endpoint (`metrics` + `metrics-exporter-prometheus`)
- Structured JSON logs
