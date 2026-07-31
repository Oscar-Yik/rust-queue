# Milestone 3: HTTP API (Produce, Consume, Ack/Nack, Admin)

## Objective

Expose the store through an HTTP API using axum. After this milestone you can run the broker,
`curl` messages in, and `curl` them out — the full produce/consume/ack cycle works end to end.

This milestone also wires up the long-poll mechanism: a consumer that calls `/next` when no
messages are available will block until a producer publishes, rather than returning immediately.

---

## Deliverables

### `src/api/mod.rs`

Assemble the axum `Router` and attach CORS middleware. The router receives a `Broker` via
`axum::extract::State`.

```rust
pub fn router(broker: Arc<Broker>) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::POST, Method::DELETE])
        .allow_headers(Any);

    Router::new()
        .route("/topics/:topic/messages",           post(produce::handle))
        .route("/topics/:topic/messages/next",      get(consume::handle))
        .route("/topics/:topic/messages/dead",      get(admin::list_dead))
        .route("/topics/:topic/messages/:id/ack",   post(ack::handle_ack))
        .route("/topics/:topic/messages/:id/nack",  post(ack::handle_nack))
        .route("/topics/:topic/messages/:id",       delete(admin::delete_dead))
        .route("/topics/:topic/stats",              get(admin::stats))
        .with_state(broker)
        .layer(cors)
}
```

---

### `src/api/produce.rs`

Handler for `POST /topics/:topic/messages`.

**Request body:** `PublishRequest { payload: serde_json::Value }`
**Response (202):** `PublishResponse { id, topic, enqueued_at }`

Steps:
1. Parse the JSON body.
2. Call `store::enqueue(&broker.pool, &topic, payload)`.
3. Notify waiting consumers on this topic (see Notifier section below).
4. Return `StatusCode::ACCEPTED` + JSON body.

**Notifier:** After a successful enqueue, look up `broker.notifiers` for the topic and call
`.send(())` on the `broadcast::Sender`. If no sender exists yet (first message to this
topic), create one with `broadcast::channel(1)` and insert it. Consumers subscribe before
calling the blocking DB query so they never miss a notification.

```rust
let mut notifiers = broker.notifiers.lock().await;
let tx = notifiers.entry(topic.clone()).or_insert_with(|| {
    broadcast::channel(1).0
});
let _ = tx.send(());  // ignore "no receivers" error
```

---

### `src/api/consume.rs`

Handler for `GET /topics/:topic/messages/next`.

**Query params:** `timeout` (seconds, optional, default `30`, max `60`)
**Response (200):** `Message` as JSON
**Response (204):** No Content — timeout expired, no message available

This is the long-poll handler. Follow this exact sequence to avoid races:

```
1. Subscribe to the notifier BEFORE the first DB query.
   (If you query first, a message could be enqueued between query and subscribe.)

2. Try claim(). If Some(message) → return 200.

3. Loop until timeout:
   a. tokio::select! {
        _ = rx.recv() => { try claim() again }
        _ = sleep(remaining_time) => { return 204 }
      }
   b. If claim() returns Some → return 200.
   c. If claim() returns None → continue looping (another consumer may have taken it).
```

Implement like this:

```rust
pub async fn handle(
    State(broker): State<Arc<Broker>>,
    Path(topic): Path<String>,
    Query(params): Query<ConsumeParams>,
) -> Result<impl IntoResponse, AppError> {
    let timeout_secs = params.timeout.unwrap_or(30).min(60);
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    let consumer_id = Uuid::new_v4().to_string();

    // Subscribe before first query
    let mut rx = {
        let mut notifiers = broker.notifiers.lock().await;
        notifiers
            .entry(topic.clone())
            .or_insert_with(|| broadcast::channel(1).0)
            .subscribe()
    };

    // First attempt
    if let Some(msg) = store::claim(&broker.pool, &topic, &consumer_id, broker.config.ack_timeout_ms).await? {
        return Ok((StatusCode::OK, Json(msg)).into_response());
    }

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(StatusCode::NO_CONTENT.into_response());
        }
        tokio::select! {
            _ = tokio::time::sleep(remaining) => {
                return Ok(StatusCode::NO_CONTENT.into_response());
            }
            result = rx.recv() => {
                if result.is_err() {
                    // sender dropped; create new subscription next iteration
                    let notifiers = broker.notifiers.lock().await;
                    if let Some(tx) = notifiers.get(&topic) {
                        rx = tx.subscribe();
                    }
                }
                if let Some(msg) = store::claim(&broker.pool, &topic, &consumer_id, broker.config.ack_timeout_ms).await? {
                    return Ok((StatusCode::OK, Json(msg)).into_response());
                }
                // Another consumer claimed it; loop and wait again
            }
        }
    }
}
```

`consumer_id` is a fresh UUID per request — it identifies which HTTP connection holds the
claim, useful for debugging via the `consumer_id` field in SQLite.

---

### `src/api/ack.rs`

Two handlers on the same module.

**`POST /topics/:topic/messages/:id/ack`**
- Call `store::ack(&broker.pool, id)`.
- Return 200 `{ "status": "acked" }` if `true`, 404 if `false`.

**`POST /topics/:topic/messages/:id/nack`**
- Call `store::nack(&broker.pool, id)`.
- Notify waiting consumers on the topic (same broadcast send as produce — a nacked message
  is immediately available again).
- Return 200 `{ "status": "requeued" }` if `true`, 404 if `false`.

---

### `src/api/admin.rs`

**`GET /topics/:topic/messages/dead`**
- Call `store::list_dead(&broker.pool, &topic)`.
- Return 200 + JSON array.

**`DELETE /topics/:topic/messages/:id`**
- Call `store::delete_dead(&broker.pool, id)`.
- Return 200 `{ "status": "deleted" }` if `true`, 404 if `false`.

**`GET /topics/:topic/stats`**
- Call `store::stats(&broker.pool, &topic)`.
- Return 200 + JSON `{ pending, inflight, acked, dead }`.

---

### `src/main.rs` — updated

Wire everything together:

```rust
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let config = Config::from_env();
    tracing::info!(?config, "rust-queue starting");

    let broker = Arc::new(Broker::new(&config.db_path).await?);
    // store config on the broker so handlers can read ack_timeout_ms
    let app = api::router(broker.clone());

    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    tracing::info!(%addr, "listening");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
```

Store `config` on `Broker` so handlers don't need it passed separately:

```rust
pub struct Broker {
    pub pool: SqlitePool,
    pub config: Arc<Config>,
    pub notifiers: Arc<Mutex<HashMap<String, broadcast::Sender<()>>>>,
}
```

---

## Manual Test Sequence

After `RUST_LOG=info cargo run`:

```bash
# Enqueue a job
curl -s -X POST http://localhost:7400/topics/scheduler.jobs/messages \
  -H 'Content-Type: application/json' \
  -d '{"payload": {"script_name": "hello_world.py", "ram_mb": 512}}' | jq .

# Consume it (should return immediately)
curl -s http://localhost:7400/topics/scheduler.jobs/messages/next | jq .

# Ack it (use the id from the previous response)
curl -s -X POST http://localhost:7400/topics/scheduler.jobs/messages/<id>/ack | jq .

# Stats
curl -s http://localhost:7400/topics/scheduler.jobs/stats | jq .

# Long-poll on empty queue (should block 5 seconds then return 204)
curl -v "http://localhost:7400/topics/scheduler.jobs/messages/next?timeout=5"

# In a second terminal while the poll is waiting, enqueue a job.
# The waiting curl should return the message immediately.
```

---

## Acceptance Criteria

- [ ] `cargo build` succeeds with no warnings.
- [ ] All manual test steps above produce correct responses.
- [ ] Long-poll: a consumer waiting on an empty topic wakes and returns a message within
      ~100ms of a producer publishing (test manually with two terminal windows).
- [ ] Concurrent consumers: start 3 long-poll requests simultaneously on the same topic,
      then publish 3 messages — each message goes to exactly one consumer (verify via the
      `id` fields in the three responses — all different).
- [ ] Nack immediately re-notifies a waiting consumer.
- [ ] Invalid `id` on ack/nack returns 404.

---

## Notes

- The `broadcast::channel(1)` capacity means only 1 notification is buffered. If two
  messages arrive before a consumer wakes up, one notification is dropped. That is fine —
  the consumer will call `claim()` after waking and find both; if it only takes one, the
  next notification will eventually come, or the requeue loop will wake it.
- Do not hold `broker.notifiers` lock across the DB query. Lock → get/create sender →
  call `.subscribe()` → drop the lock → then do the DB work. Holding the lock during I/O
  would block every other handler that needs to send a notification.
- The `topic` path parameter is user-supplied. Do not validate or restrict it — topics are
  created implicitly. A future milestone can add length/character validation if desired.
