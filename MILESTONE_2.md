# Milestone 2: SQLite Store

## Objective

Implement the persistence layer. All queue operations — enqueue, atomic claim, ack, nack, and
dead-letter inspection — are backed by SQLite. No HTTP yet. The store is tested directly with
sqlx's built-in test support.

This milestone introduces the most important invariant of the whole system: **only one consumer
can hold a message at a time**, enforced by an atomic SQL transaction.

---

## Deliverables

### `src/broker/mod.rs`

Define the `Broker` struct and its constructor. The broker is the shared handle passed to every
HTTP handler via axum's `State`. It owns the connection pool and the per-topic notifier map
(the notifier is used in Milestone 3; wire up the field here but leave it as a stub).

```rust
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex};
use sqlx::SqlitePool;

pub struct Broker {
    pub pool: SqlitePool,
    // topic name → broadcast sender; receivers are created in consume handlers
    pub notifiers: Arc<Mutex<HashMap<String, broadcast::Sender<()>>>>,
}

impl Broker {
    pub async fn new(db_path: &str) -> Result<Self, sqlx::Error> { ... }
}
```

`Broker::new` must:
1. Open (or create) the SQLite database at `db_path`.
2. Enable WAL mode: `PRAGMA journal_mode=WAL`.
3. Run the schema migration (see below).
4. Return the initialized broker.

### `src/broker/store.rs`

The schema migration — run this in `Broker::new` using `sqlx::query`:

```sql
CREATE TABLE IF NOT EXISTS messages (
    id           TEXT PRIMARY KEY,
    topic        TEXT NOT NULL,
    payload      TEXT NOT NULL,
    state        TEXT NOT NULL DEFAULT 'pending',
    enqueued_at  INTEGER NOT NULL,
    inflight_at  INTEGER,
    ack_deadline INTEGER,
    attempts     INTEGER NOT NULL DEFAULT 0,
    consumer_id  TEXT
);

CREATE INDEX IF NOT EXISTS idx_messages_topic_state
    ON messages(topic, state, enqueued_at);
```

Implement the following functions, each taking `&SqlitePool` as their first argument so they
are pure data functions (no `self`):

---

#### `enqueue`

```rust
pub async fn enqueue(
    pool: &SqlitePool,
    topic: &str,
    payload: serde_json::Value,
) -> Result<Message, sqlx::Error>
```

- Generate a new `Uuid::new_v4()` for the message ID.
- Set `enqueued_at` to current time in unix milliseconds.
- `state = "pending"`, `attempts = 0`, all optional fields `NULL`.
- Insert and return the full `Message`.

---

#### `claim`

```rust
pub async fn claim(
    pool: &SqlitePool,
    topic: &str,
    consumer_id: &str,
    ack_timeout_ms: u64,
) -> Result<Option<Message>, sqlx::Error>
```

This is the critical function. It must atomically select the oldest pending message for the
given topic and mark it inflight. Use a transaction:

```sql
BEGIN;

SELECT id FROM messages
WHERE topic = ? AND state = 'pending'
ORDER BY enqueued_at ASC
LIMIT 1;

-- If a row was found:
UPDATE messages
SET state       = 'inflight',
    inflight_at = <now_ms>,
    ack_deadline = <now_ms + ack_timeout_ms>,
    consumer_id  = ?,
    attempts     = attempts + 1
WHERE id = ?;

COMMIT;
```

Return `None` if no pending message exists for the topic. Return the updated `Message` on
success.

SQLite's default isolation serializes concurrent writers, so this transaction is safe under
concurrent callers on the same pool. Do not add application-level locks.

---

#### `ack`

```rust
pub async fn ack(pool: &SqlitePool, id: Uuid) -> Result<bool, sqlx::Error>
```

Update `state = 'acked'` where `id = ?` and `state = 'inflight'`. Return `true` if a row was
updated (the message existed and was inflight), `false` otherwise.

---

#### `nack`

```rust
pub async fn nack(pool: &SqlitePool, id: Uuid) -> Result<bool, sqlx::Error>
```

Requeue immediately: update `state = 'pending'`, clear `inflight_at`, `ack_deadline`,
`consumer_id` where `id = ?` and `state = 'inflight'`. Return `true` if a row was updated.

---

#### `requeue_expired`

```rust
pub async fn requeue_expired(
    pool: &SqlitePool,
    max_attempts: i64,
) -> Result<(u64, u64), sqlx::Error>
```

Two UPDATE statements in a transaction — see the SQL in RESEARCH.md §5.
Return `(requeued_count, dead_count)` using `rows_affected()` from each statement.

This function is called by the background requeue task (Milestone 4). Write it here so it
can be tested independently.

---

#### `list_dead`

```rust
pub async fn list_dead(
    pool: &SqlitePool,
    topic: &str,
) -> Result<Vec<Message>, sqlx::Error>
```

Select all messages where `topic = ?` and `state = 'dead'`, ordered by `enqueued_at DESC`.

---

#### `delete_dead`

```rust
pub async fn delete_dead(pool: &SqlitePool, id: Uuid) -> Result<bool, sqlx::Error>
```

Delete where `id = ?` and `state = 'dead'`. Return `true` if a row was deleted.

---

#### `stats`

```rust
pub struct TopicStats {
    pub pending: i64,
    pub inflight: i64,
    pub acked: i64,
    pub dead: i64,
}

pub async fn stats(pool: &SqlitePool, topic: &str) -> Result<TopicStats, sqlx::Error>
```

Single query using conditional aggregation:

```sql
SELECT
    COUNT(*) FILTER (WHERE state = 'pending')  AS pending,
    COUNT(*) FILTER (WHERE state = 'inflight') AS inflight,
    COUNT(*) FILTER (WHERE state = 'acked')    AS acked,
    COUNT(*) FILTER (WHERE state = 'dead')     AS dead
FROM messages
WHERE topic = ?;
```

---

### Row Mapping Helper

You need to map SQLite rows to `Message`. Define a private `MessageRow` struct that mirrors
the SQL columns (all `Option<>` where nullable) and implement `TryFrom<MessageRow> for Message`
to validate the state string. Use `sqlx::FromRow` derive on `MessageRow`.

---

## Acceptance Criteria

- [ ] `cargo build` succeeds with no warnings.
- [ ] Write integration tests using `#[sqlx::test]` (sqlx creates a temp database per test):
  - Enqueue a message and verify it comes back with `state = pending`.
  - Claim a message and verify `state = inflight`, `attempts = 1`, `consumer_id` is set,
    `ack_deadline` is in the future.
  - Claim from an empty topic returns `None`.
  - Ack a claimed message returns `true`; acking it again returns `false`.
  - Nack a claimed message returns it to `pending`.
  - Enqueue two messages, claim one — the second claim returns the older of the two.
  - `requeue_expired`: enqueue, claim, manually set `ack_deadline` to a past timestamp via
    a raw UPDATE, call `requeue_expired` — verify the message is `pending` again with
    `attempts = 1`. Repeat until `attempts >= max_attempts` — verify it moves to `dead`.
  - `stats` returns correct counts after a mix of operations.

---

## Notes

- Use `sqlx::query_as!` macros where possible for compile-time SQL checking. You will need
  `DATABASE_URL` set (or `.env` file) pointing to a test database for the macro to work at
  compile time. Alternatively use `query_as` (runtime) — both are fine for this exercise.
- `enqueued_at` and all timestamp fields are `INTEGER` (unix millis as `i64`). Get the
  current time with `std::time::SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64`.
- Do not expose `MessageRow` outside `store.rs`. It is an implementation detail of the
  SQLite mapping.
