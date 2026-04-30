# Escalafy Events — Backend Technical Test

Event ingestion and analytics pipeline built with Python 3.13, FastAPI, PostgreSQL 16, and Docker Compose.

---

## Architecture overview

```
                       ┌─────────────────────────────────────┐
                       │           PostgreSQL 16             │
                       │                                     │
   client ──POST──►  ┌─┤  event_jobs        (queue)          │
                  ┌─►│ │       │                             │
                  │  │ │       │  drained by consumer        │
                  │  │ │       ▼                             │
                  │  │ │  events            (raw, deduped)   │
                ┌─┴─┐│ │       │                             │
                │API││ │       │  read by identity           │
                └─┬─┘│ │       ▼                             │
                  │  │ │  sessions / users / session_users   │
                  │  │ │       │                             │
                  │  │ │       │  read by aggregator         │
                  │  │ │       ▼                             │
                  └──│ │  aggregates_daily  (pre-computed)   │
   client ◄──GET───  └─┤                                     │
                       └─────────────────────────────────────┘

   Workers (separate processes):
     ─ consumer    : event_jobs ──► events
     ─ identity    : events     ──► sessions / users / session_users
     ─ aggregator  : events + session_users  ──► aggregates_daily
```

Five services run together:

| Service     | Role |
|-------------|------|
| `postgres`  | Single database, queue, and persistent store |
| `api`       | FastAPI — accepts events, serves reports |
| `consumer`  | Drains `event_jobs` → inserts into `events` |
| `identity`  | Resolves user identity via union-find on sessions |
| `aggregator`| Incrementally updates `aggregates_daily` |

---

## How to run

**Step 1 — start everything**

```powershell
docker compose up --build
```

Postgres applies both migrations automatically on first start. All five services come up and the API is available at `http://localhost:5000`.

If you see a container name conflict from a previous run, clean up first:

```powershell
docker rm -f escalafy-postgres escalafy-consumer escalafy-identity escalafy-aggregator escalafy-api
```

**Step 2 — verify the API is up** (run in a second terminal)

```powershell
Invoke-WebRequest -Uri "http://localhost:5000/health" -UseBasicParsing | Select-Object -ExpandProperty Content
```

Expected: `{"status":"ok"}`

**Step 3 — send a sequence of events**

```powershell
Invoke-WebRequest -Uri "http://localhost:5000/events" -Method POST -ContentType "application/json" -Body '{"store_id":"s1","event_type":"page_view","session_id":"sess_a","timestamp":"2026-04-30T10:00:00Z","user_ip":"1.2.3.4","event_object_id":"/home"}' -UseBasicParsing | Select-Object -ExpandProperty Content

Invoke-WebRequest -Uri "http://localhost:5000/events" -Method POST -ContentType "application/json" -Body '{"store_id":"s1","event_type":"checkout_start","session_id":"sess_a","timestamp":"2026-04-30T10:01:00Z","user_ip":"1.2.3.4","event_object_id":"order-001"}' -UseBasicParsing | Select-Object -ExpandProperty Content

Invoke-WebRequest -Uri "http://localhost:5000/events" -Method POST -ContentType "application/json" -Body '{"store_id":"s1","event_type":"checkout_success","session_id":"sess_b","timestamp":"2026-04-30T10:02:00Z","user_ip":"5.6.7.8","event_object_id":"order-001"}' -UseBasicParsing | Select-Object -ExpandProperty Content
```

Each call returns `{"status":"accepted","job_id":<n>}`.

**Step 4 — wait ~60 seconds for workers to process, then query**

```powershell
Start-Sleep -Seconds 60
```

Daily report for store `s1`:

```powershell
Invoke-WebRequest -Uri "http://localhost:5000/stores/s1/report?from=2026-04-30&to=2026-04-30" -UseBasicParsing | Select-Object -ExpandProperty Content
```

Expected: 1 day with `sessions:2`, `page_views:1`, `checkouts_started:1`, `checkouts_completed:1`, `unique_users:1` (both sessions share the same checkout, so they resolve to one user).

Full journey for checkout `order-001`:

```powershell
Invoke-WebRequest -Uri "http://localhost:5000/conversions/order-001/journey" -UseBasicParsing | Select-Object -ExpandProperty Content
```

Expected: one user with two sessions (`sess_a` and `sess_b`) and their events in chronological order.

---

## Component interactions

**Ingestion path (synchronous):**
The API validates the event, writes a row to `event_jobs` (status `pending`) inside a transaction, and returns 202. No processing happens in the request path — latency stays low regardless of downstream load.

**Consumer (asynchronous):**
Polls `event_jobs` using `SELECT FOR UPDATE SKIP LOCKED` — this is the queue primitive. It picks up to 100 jobs per batch, inserts each into `events` (with deduplication), and marks jobs `processed`, all inside a single transaction. A crash before `COMMIT` rolls back automatically; jobs return to `pending` on the next poll.

**Identity worker (every 30s):**
For each store with new events: upserts sessions from events, creates a user per new session, then applies two merge rules — sessions sharing the same `user_ip` within a store become one user, sessions sharing a `checkout_id` become one user. All steps run in one transaction per store. Uses `identity_cursor` to track progress.

**Aggregator worker (every 30s):**
For each store: finds calendar dates that have events newer than its cursor, recomputes all metrics for those dates from scratch (including sessions resolved by the identity worker), and upserts into `aggregates_daily`. Uses its own `aggregator_cursor`, independent of the identity worker. `unique_users` is eventually consistent — accurate within one aggregator cycle (~30s) after identity has run.

**Reporting path (synchronous, fast):**
`GET /stores/{id}/report` reads only from `aggregates_daily` — no event table scan. `GET /conversions/{id}/journey` resolves the user from the checkout event and joins sessions with events.

---

## Queue choice: PostgreSQL with `SELECT FOR UPDATE SKIP LOCKED`

**Why not Redis or Kafka:** this system has one piece of infrastructure. Adding a second durable store introduces dual-write risk — an event could be written to the queue but not the database (or vice versa) if either write fails. Using PostgreSQL as the queue eliminates that risk: the `event_jobs` insert and any surrounding business logic share the same transaction.

**Why it works at this scale:** 2M events/day is ~23 RPS average. With 10x headroom that's 230 RPS. Load tests on a single-node Docker setup sustained 100 RPS with zero errors and p99 < 130ms. PostgreSQL can handle this with room to spare.

**Trade-off:** the throughput ceiling is lower than Kafka. At ~1000 RPS sustained with many concurrent consumers, lock contention on `event_jobs` would become a bottleneck. For 100M events/day I would migrate the queue to Kafka and keep PostgreSQL for identity and aggregates.

---

## At-least-once delivery guarantee

The consumer wraps every batch in a single transaction:

1. `SELECT FOR UPDATE SKIP LOCKED` — acquires row locks, other consumers skip these rows.
2. Parse each job payload into a domain `Event`.
3. `INSERT INTO events ... ON CONFLICT DO NOTHING` — idempotent write.
4. `UPDATE event_jobs SET status = 'processed'` for successful rows.
5. `COMMIT`.

If the process crashes between steps 1 and 5, the transaction rolls back. The row locks are released. On the next poll cycle the same jobs are picked up and reprocessed. This is at-least-once by construction — jobs are never lost, only potentially retried.

**Idempotence:** duplicate delivery is safe because `events` has a `UNIQUE` constraint on `(store_id, session_id, event_type, timestamp, event_object_id)`. Retried inserts are silently absorbed with `ON CONFLICT DO NOTHING`.

---

## Schema decisions

- **`TIMESTAMPTZ` everywhere.** Naive timestamps are rejected at the application layer (`__post_init__` checks `tzinfo`). All comparisons and cursors are timezone-aware.
- **`BIGSERIAL` for `users.id`.** Surrogate key, never exposed externally. Allows merge operations (repoint `session_users.user_id`) without touching the sessions table.
- **Partial index on `event_jobs`** (`WHERE status = 'pending'`). The queue query only cares about pending rows; this index stays small regardless of how many processed jobs accumulate.
- **Partial index on `events.event_object_id`** (`WHERE event_type IN ('checkout_start', 'checkout_success')`). The identity merge-by-checkout query scans only checkout events, which are a small fraction of total events.
- **`session_users` (plural).** `session_user` (singular) is a reserved word in PostgreSQL.
- **Separate cursors for identity and aggregator.** `identity_cursor` and `aggregator_cursor` are independent tables so each worker advances at its own pace without coordination or lock contention between them.

---

## Load test results

Tested against a single-node Docker Compose setup on a development machine (Windows 11, Docker Desktop).

| Target RPS | Actual RPS | Errors | p50 | p95 | p99 | Max |
|-----------|-----------|--------|-----|-----|-----|-----|
| 20        | 19.7      | 0      | 27ms | 46ms | 71ms | 996ms |
| 50        | 48.8      | 0      | 26ms | 56ms | 68ms | 92ms |
| 100       | 95.6      | 0      | 36ms | 84ms | 130ms | 273ms |

100 RPS = **8.6M events/day**, 4× the 2M target, with zero errors. The ingestion ceiling was not reached in these tests — bottleneck hunting would require testing beyond 200 RPS and monitoring `event_jobs` queue depth to detect backpressure.

---

## One thing I would change with more time

**Partitioning `events` by `(store_id, month)`.** At 2M events/day the table grows by ~60M rows/month. Identity and aggregator workers scan `events` filtered by `store_id` and `timestamp`; those queries will degrade as the table grows past a few hundred million rows even with good indexes. Range partitioning by month turns full-table stats into per-partition stats, keeps index scans tight, and makes it trivial to drop old data by detaching a partition. This is a purely operational change — no application code needs to change.

---

## Future improvements

- **Table partitioning** on `events` by store + month (see above).
- **Prometheus metrics** on queue depth, consumer lag, worker cycle duration, and error rates — essential for production oncall.
- **Idempotency keys on the API** (`X-Idempotency-Key` header) so clients can safely retry the HTTP request itself, not just the database insert.
- **Dead-letter queue** — after N failed attempts, move a job to a `event_jobs_dlq` table instead of incrementing `attempts` forever.
- **Rate limiting per `store_id`** at the API layer to prevent a single noisy tenant from saturating the queue.
- **Automated tests with pytest** — unit tests for domain validation, integration tests hitting a real database (no mocks), and a contract test for the API response shapes.
