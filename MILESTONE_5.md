# Milestone 5: End-to-End Integration Test and Docker Packaging

## Objective

Prove the broker works as a complete system under concurrent load, then package it as a Docker
image ready to drop into the Paxos platform's `docker-compose.yaml`.

This milestone produces no new feature code. It produces tests that exercise the whole stack
together and a `Dockerfile` that produces a minimal production image.

---

## Deliverables

### Integration Test Suite: `tests/integration.rs`

Create a Rust integration test file (a separate crate in the same workspace, not a unit test).
Each test spins up a real in-process broker on a random port with an in-memory SQLite database
(`":memory:"`), runs HTTP requests against it, and tears it down.

Add a test helper to `tests/integration.rs`:

```rust
async fn start_test_broker() -> (Arc<Broker>, SocketAddr, CancellationToken) {
    let config = Arc::new(Config {
        port: 0,                       // OS picks a free port
        db_path: ":memory:".into(),
        ack_timeout_ms: 2000,          // short for tests
        max_attempts: 2,
        requeue_interval_secs: 1,
    });
    let broker = Arc::new(Broker::new_with_config(config.clone()).await.unwrap());
    let shutdown = CancellationToken::new();
    let app = api::router(broker.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let sd = shutdown.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = axum::serve(listener, app) => {}
            _ = sd.cancelled() => {}
        }
    });

    // Spawn requeue loop
    tokio::spawn(requeue::run_requeue_loop(
        broker.pool.clone(),
        broker.notifiers.clone(),
        config.clone(),
        shutdown.clone(),
    ));

    (broker, addr, shutdown)
}
```

Add a constructor `Broker::new_with_config(config: Arc<Config>)` that accepts an existing
`Arc<Config>` rather than constructing one internally. Use this in tests and in `main.rs`.

Use `reqwest` as the HTTP client in tests:

```toml
[dev-dependencies]
reqwest = { version = "0.12", features = ["json"] }
tokio   = { version = "1", features = ["full"] }
```

---

### Test Cases

Write all tests with `#[tokio::test]`.

---

#### T1 — Produce and consume happy path

```
Enqueue 1 message → claim it → ack it → stats show 0 pending, 1 acked
```

---

#### T2 — No message returns 204

```
Claim on empty topic with timeout=1s → response is 204 within ~1.1 seconds
```

---

#### T3 — Long-poll wakeup

```
Start claim request (timeout=10s) in a spawned task.
100ms later, enqueue a message.
Assert the claim task returns the message within 500ms of the enqueue.
```

Use `tokio::time::timeout` around the join handle to fail the test if it takes too long.

---

#### T4 — Competing consumers, no duplicate delivery

```
Spawn 5 concurrent claim tasks (timeout=10s) on the same topic.
Enqueue 5 messages.
Collect all 5 responses.
Assert all 5 message IDs are distinct.
Assert stats show 0 pending, 5 inflight.
Ack all 5.
Assert stats show 0 pending, 0 inflight, 5 acked.
```

---

#### T5 — Nack requeues immediately

```
Enqueue 1 message.
Claim it (consumer A).
Nack it.
Claim it (consumer B) with timeout=1s.
Assert consumer B receives a message with attempts = 2.
Assert consumer_id in the second claim is different from the first.
```

---

#### T6 — Requeue on ack timeout, then dead-letter

```
Config: ack_timeout_ms=500, max_attempts=2, requeue_interval_secs=1.
Enqueue 1 message.

Iteration 1:
  Claim (do not ack).
  Wait 2 seconds (ack_timeout + requeue sweep fires).
  Stats: pending=1, attempts=1.

Iteration 2:
  Claim (do not ack).
  Wait 2 seconds.
  Stats: dead=1, pending=0, inflight=0.

dead list: contains 1 message.
Delete it.
dead list: empty.
```

---

#### T7 — Multiple topics are independent

```
Enqueue "alpha" to topic "a" and "beta" to topic "b".
Claim from topic "b" — assert payload is "beta".
Claim from topic "a" — assert payload is "alpha".
```

---

#### T8 — Broker restart recovery

```
Enqueue 3 messages to an on-disk database (use a temp file, not :memory:).
Claim 1 (do not ack — it is now inflight).
Drop the broker (shut down).
Re-open the same database file with a new broker.
Wait for one requeue sweep (ack_deadline is in the past).
Stats: pending=3 (2 original + 1 requeued), inflight=0.
```

This verifies that inflight messages with expired deadlines are recovered on restart without
any special startup code.

---

### `Dockerfile`

Use a two-stage build to produce a minimal final image.

```dockerfile
# Stage 1: build
FROM rust:1.82-slim AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
# Cache dependency compilation by building a dummy main first
RUN mkdir src && echo 'fn main(){}' > src/main.rs && cargo build --release && rm -rf src
COPY src ./src
RUN touch src/main.rs && cargo build --release

# Stage 2: runtime
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y libssl3 ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/rust-queue .
EXPOSE 7400
ENV QUEUE_PORT=7400
ENV QUEUE_DB_PATH=/data/queue.db
ENV RUST_LOG=info
VOLUME ["/data"]
ENTRYPOINT ["./rust-queue"]
```

Build and smoke-test locally:

```bash
docker build -t rust-queue:local .
docker run --rm -p 7400:7400 -v $(pwd)/data:/data rust-queue:local
```

---

### `docker-compose.yaml` Snippet for Paxos Platform

Add this service to `Other_Work/Paxos-Serverless-Platform/project/docker-compose.yaml`:

```yaml
rust-queue:
  image: rust-queue:local
  container_name: rust-queue
  environment:
    QUEUE_PORT: "7400"
    QUEUE_DB_PATH: "/data/queue.db"
    RUST_LOG: "info"
  volumes:
    - ./data/rust-queue:/data
  ports:
    - "7400:7400"
  networks:
    - cpsc416_net
  restart: unless-stopped
```

The monitor service needs to know the queue URL. Add to its environment:

```yaml
monitor:
  environment:
    QUEUE_URL: "http://rust-queue:7400"
```

---

## Acceptance Criteria

- [ ] `cargo test` passes all 8 integration tests with no flakiness on 3 consecutive runs.
- [ ] `docker build -t rust-queue:local .` succeeds and the final image is under 100 MB.
- [ ] `docker run --rm -p 7400:7400 rust-queue:local` starts and responds to
      `curl http://localhost:7400/topics/test/stats`.
- [ ] The broker survives `docker stop` (SIGTERM) and exits cleanly with "shutdown complete"
      in the logs — no panics, no data corruption (verify with a subsequent start that the
      SQLite file is readable).
- [ ] All 8 tests run in under 30 seconds total.

---

## Notes

- T6 and T8 use real wall-clock sleeps. Keep `ack_timeout_ms=500` and
  `requeue_interval_secs=1` in those tests so they run fast.
- T4 is the most important test from a correctness standpoint. If it ever fails (two
  consumers get the same message), there is a bug in the SQLite transaction in Milestone 2.
- The `docker-compose.yaml` snippet is a proposed change to the Paxos platform repo, not
  part of the rust-queue repo itself. You do not need to commit it here — just document it.
- The Paxos platform's monitor currently discovers the scheduler leader on startup and caches
  it. You do not need to change that logic — the monitor's `POST /tasks/predefined` handler
  is the only thing that changes (it POSTs to rust-queue instead of the scheduler). That
  change is Phase 2 work; Milestone 5 only needs the broker itself to be integration-tested
  and packaged.
