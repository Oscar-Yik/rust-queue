# Milestone 1: Project Scaffolding, Config, and Models

## Objective

Wire up the project skeleton: all dependencies declared, a working binary that starts and
exits cleanly, a strongly-typed `Config` loaded from environment variables, and the core
`Message` data model that every other milestone builds on.

No HTTP, no SQLite logic. Just a compiling, well-structured foundation.

---

## Deliverables

### `Cargo.toml`

Add all dependencies the project will need:

```toml
[package]
name = "rust-queue"
version = "0.1.0"
edition = "2024"

[[bin]]
name = "rust-queue"
path = "src/main.rs"

[dependencies]
tokio        = { version = "1",  features = ["full"] }
axum         = { version = "0.7" }
sqlx         = { version = "0.7", features = ["sqlite", "runtime-tokio", "macros"] }
serde        = { version = "1",  features = ["derive"] }
serde_json   = "1"
uuid         = { version = "1",  features = ["v4", "serde"] }
thiserror    = "1"
tracing      = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
tower-http   = { version = "0.5", features = ["cors"] }
```

### `src/config.rs`

A `Config` struct loaded from environment variables with sensible defaults:

| Field | Env var | Default |
|---|---|---|
| `port` | `QUEUE_PORT` | `7400` |
| `db_path` | `QUEUE_DB_PATH` | `queue.db` |
| `ack_timeout_ms` | `QUEUE_ACK_TIMEOUT_MS` | `30000` |
| `max_attempts` | `QUEUE_MAX_ATTEMPTS` | `3` |

Use `std::env::var` with fallback — no external config crate needed. The struct should
`#[derive(Debug, Clone)]`.

```rust
pub struct Config {
    pub port: u16,
    pub db_path: String,
    pub ack_timeout_ms: u64,
    pub max_attempts: i64,
}

impl Config {
    pub fn from_env() -> Self { ... }
}
```

### `src/models.rs`

Define the core types. These will be serialized to/from JSON in the API layer and stored
in SQLite.

**`MessageState`** — the four valid states:
```rust
pub enum MessageState {
    Pending,
    Inflight,
    Acked,
    Dead,
}
```
Must implement `Display` so it can be stored as a TEXT column, and `TryFrom<&str>` so it can
be read back out.

**`Message`** — the full broker record:
```rust
pub struct Message {
    pub id: Uuid,
    pub topic: String,
    pub payload: serde_json::Value,
    pub state: MessageState,
    pub enqueued_at: i64,        // unix millis
    pub inflight_at: Option<i64>,
    pub ack_deadline: Option<i64>,
    pub attempts: i64,
    pub consumer_id: Option<String>,
}
```

**`PublishRequest`** — what a producer POSTs:
```rust
pub struct PublishRequest {
    pub payload: serde_json::Value,
}
```

**`PublishResponse`** — what the broker returns on enqueue:
```rust
pub struct PublishResponse {
    pub id: Uuid,
    pub topic: String,
    pub enqueued_at: i64,
}
```

**`AppError`** — a unified error type for the API layer:
```rust
pub enum AppError {
    Database(sqlx::Error),
    NotFound,
    InvalidState(String),
}
```
Implement `IntoResponse` for `AppError` so axum handlers can return `Result<T, AppError>`
directly. Map each variant to an appropriate HTTP status code:
- `Database` → 500
- `NotFound` → 404
- `InvalidState` → 400

### `src/main.rs`

A minimal startup that:
1. Initializes `tracing_subscriber` (respects `RUST_LOG` env var).
2. Loads `Config::from_env()`.
3. Logs the config at startup.
4. Returns `Ok(())`.

```rust
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config = Config::from_env();
    tracing::info!(?config, "rust-queue starting");

    Ok(())
}
```

Add `anyhow = "1"` to `Cargo.toml` for the `main` return type.

---

## Acceptance Criteria

- [ ] `cargo build` succeeds with no warnings.
- [ ] `cargo test` passes (write at minimum one test that constructs a `Config` and one
      that round-trips `MessageState` through `Display` + `TryFrom`).
- [ ] `RUST_LOG=info cargo run` prints the startup log line and exits cleanly.
- [ ] All types in `models.rs` compile with `#[derive(Debug, Serialize, Deserialize)]`.

---

## Notes

- Keep `main.rs` thin — it should only orchestrate, never contain logic.
- `MessageState`'s `Display` must match the exact strings stored in SQLite
  (`"pending"`, `"inflight"`, `"acked"`, `"dead"`) so that the index in Milestone 2
  stays consistent.
- `payload` is `serde_json::Value`, not `String`. The broker stores it as serialized JSON
  text in SQLite but always parses it on read so consumers receive a proper JSON object.
