# Milestone 4: Background Requeue Task

## Objective

Run a background Tokio task that periodically scans for in-flight messages whose
`ack_deadline` has passed and either requeues them (if under the retry limit) or moves them
to the dead-letter state. Without this, a scheduler pod that crashes mid-claim would lock a
message inflight forever.

This milestone is small in code but teaches an important pattern: long-running background
work in a Tokio service, graceful shutdown via cancellation tokens, and observability through
structured logs and stats.

---

## Deliverables

### `src/broker/requeue.rs`

A single public async function:

```rust
pub async fn run_requeue_loop(
    pool: SqlitePool,
    notifiers: Arc<Mutex<HashMap<String, broadcast::Sender<()>>>>,
    config: Arc<Config>,
    shutdown: CancellationToken,
)
```

Loop structure:

```rust
let mut interval = tokio::time::interval(Duration::from_secs(5));
interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

loop {
    tokio::select! {
        _ = shutdown.cancelled() => {
            tracing::info!("requeue loop shutting down");
            return;
        }
        _ = interval.tick() => {
            match store::requeue_expired(&pool, config.max_attempts).await {
                Ok((requeued, dead)) => {
                    if requeued > 0 || dead > 0 {
                        tracing::info!(requeued, dead, "requeue sweep");
                        // Notify all topics — we don't know which ones changed.
                        // This is a broadcast to all topic notifiers.
                        notify_all(&notifiers).await;
                    }
                }
                Err(e) => {
                    tracing::error!(error = %e, "requeue sweep failed");
                }
            }
        }
    }
}
```

**`notify_all`** — a private helper that fires the broadcast on every topic that has a
registered notifier:

```rust
async fn notify_all(notifiers: &Arc<Mutex<HashMap<String, broadcast::Sender<()>>>>) {
    let notifiers = notifiers.lock().await;
    for tx in notifiers.values() {
        let _ = tx.send(());
    }
}
```

This wakes any long-polling consumers whose topic just had messages requeued. Because the
consumer calls `claim()` after waking (and re-loops if the claim fails), spurious wakeups
on topics that had no requeue are harmless — they'll call claim, find nothing, and go back
to sleep.

---

### `CancellationToken` — add `tokio-util` dependency

```toml
tokio-util = { version = "0.7", features = ["rt"] }
```

`tokio_util::sync::CancellationToken` is the standard pattern for cooperative shutdown in
Tokio services. Pass the same token to both the HTTP server and the requeue loop.

---

### `src/main.rs` — updated

Spawn the background task and wire up graceful shutdown:

```rust
use tokio_util::sync::CancellationToken;
use tokio::signal;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // ... tracing + config + broker setup from Milestone 3 ...

    let shutdown = CancellationToken::new();

    // Spawn requeue background task
    let requeue_handle = {
        let pool = broker.pool.clone();
        let notifiers = broker.notifiers.clone();
        let config = broker.config.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(requeue::run_requeue_loop(pool, notifiers, config, shutdown))
    };

    let app = api::router(broker.clone());
    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    tracing::info!(%addr, "listening");
    let listener = tokio::net::TcpListener::bind(addr).await?;

    tokio::select! {
        result = axum::serve(listener, app) => {
            if let Err(e) = result { tracing::error!(error = %e, "server error"); }
        }
        _ = signal::ctrl_c() => {
            tracing::info!("received ctrl-c, shutting down");
        }
    }

    shutdown.cancel();
    let _ = requeue_handle.await;
    tracing::info!("shutdown complete");

    Ok(())
}
```

---

## Testing the Requeue Loop

There is no automated test that requires wall-clock time, but you should verify the behavior
manually. Lower the interval in your test run by temporarily making it configurable:

Add `requeue_interval_secs` to `Config` with default `5`, and read it from
`QUEUE_REQUEUE_INTERVAL_SECS`. Then for manual testing:

```bash
RUST_LOG=info QUEUE_REQUEUE_INTERVAL_SECS=3 QUEUE_ACK_TIMEOUT_MS=5000 cargo run
```

Manual test sequence:

```bash
# 1. Enqueue a message
curl -s -X POST http://localhost:7400/topics/test/messages \
  -H 'Content-Type: application/json' \
  -d '{"payload": {"test": true}}' | jq .

# 2. Claim it (note the id)
MSG=$(curl -s "http://localhost:7400/topics/test/messages/next?timeout=2")
echo $MSG | jq .
ID=$(echo $MSG | jq -r .id)

# 3. Check stats — should show 1 inflight
curl -s http://localhost:7400/topics/test/stats | jq .

# 4. Do NOT ack. Wait 5 seconds (ack_timeout) + 3 seconds (requeue interval)

# 5. Check stats — should show 1 pending, attempts = 1
curl -s http://localhost:7400/topics/test/stats | jq .

# 6. Claim again, let it expire twice more

# 7. After 3 failed attempts, check stats — should show 1 dead
curl -s http://localhost:7400/topics/test/stats | jq .

# 8. Inspect the dead queue
curl -s http://localhost:7400/topics/test/messages/dead | jq .

# 9. Delete from dead queue
curl -s -X DELETE http://localhost:7400/topics/test/messages/$ID | jq .
```

---

## Acceptance Criteria

- [ ] `cargo build` succeeds with no warnings.
- [ ] The requeue loop logs "requeue sweep" only when at least one message was requeued or
      killed (not on every tick when the queue is empty).
- [ ] Manual test above: message cycles through pending → inflight → pending (×3) → dead.
- [ ] Ctrl-C shuts down cleanly: both the HTTP listener and the requeue loop exit, the
      process terminates, and no `tokio::JoinError` or panic is logged.
- [ ] A long-polling consumer wakes up when a message is requeued (test: claim without
      acking, start a long-poll in a second terminal, wait for the requeue sweep — the poll
      should return the requeued message).

---

## Notes

- `MissedTickBehavior::Skip` means if the requeue sweep takes longer than 5 seconds (it
  won't, but defensively), the skipped tick is dropped rather than firing a burst of catches.
- The requeue loop runs unconditionally on broker startup. In the Paxos platform, only the
  scheduler leader will run the `queue_pull_loop`, but rust-queue itself has no concept of
  leadership — it is a dumb broker. Any inflight message whose deadline expires gets requeued
  regardless of what the consumer was.
- If the broker crashes and restarts, messages that were inflight before the crash will have
  past `ack_deadline` timestamps. The first requeue sweep after restart will catch them all.
  This is the restart-recovery path — no special startup logic is needed.
