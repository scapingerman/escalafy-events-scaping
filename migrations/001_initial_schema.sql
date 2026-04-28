-- Initial schema for the event ingestion and analytics pipeline.
-- Applied automatically by the postgres image entrypoint on first start.
--
-- Design notes:
-- * TIMESTAMPTZ everywhere. Naive timestamps are forbidden across the system.
-- * Identity scope: a "user" is always scoped to a (store_id, ...) pair.
--   A visitor with the same IP across two stores counts as two distinct users.
-- * Deduplication of events lives in the database via a UNIQUE constraint,
--   not in application code. Clients can retry safely.
-- * Aggregates are materialized into aggregates_daily by a background worker.
--   The reporting API never scans raw events.

BEGIN;

-- ---------------------------------------------------------------------------
-- 1) The job queue. One row per inbound event awaiting processing.
-- ---------------------------------------------------------------------------
-- Consumers drain it with SELECT ... FOR UPDATE SKIP LOCKED, providing
-- at-least-once delivery without external infrastructure. Status transitions
-- are: pending -> processed, or pending -> failed (poison pill).

CREATE TABLE event_jobs (
    id            BIGSERIAL PRIMARY KEY,
    payload       JSONB       NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'pending',
    attempts      INTEGER     NOT NULL DEFAULT 0,
    error_message TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at  TIMESTAMPTZ,
    CONSTRAINT event_jobs_status_check
        CHECK (status IN ('pending', 'processed', 'failed'))
);

-- Partial index: only index pending rows. The queue lookup query is
-- WHERE status = 'pending' ORDER BY id, so a partial index is dramatically
-- smaller (only pending jobs) and faster than a full index on status.
CREATE INDEX event_jobs_pending_idx
    ON event_jobs (id)
    WHERE status = 'pending';

-- ---------------------------------------------------------------------------
-- 2) Raw events. One row per business event. Idempotent on insert.
-- ---------------------------------------------------------------------------

CREATE TABLE events (
    id              BIGSERIAL   PRIMARY KEY,
    store_id        TEXT        NOT NULL,
    session_id      TEXT        NOT NULL,
    user_ip         TEXT        NOT NULL,
    event_type      TEXT        NOT NULL,
    event_object_id TEXT        NOT NULL,
    "timestamp"     TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT events_event_type_check
        CHECK (event_type IN (
            'page_view', 'add_to_cart', 'checkout_start', 'checkout_success'
        )),
    -- Dedup key: same store + session + type + timestamp + object => same event.
    -- Lets the consumer use INSERT ... ON CONFLICT DO NOTHING for safe retries.
    CONSTRAINT events_dedup_key
        UNIQUE (store_id, session_id, event_type, "timestamp", event_object_id)
);

-- Reporting needs to scan events of a given store across a date range.
CREATE INDEX events_store_time_idx
    ON events (store_id, "timestamp");

-- Journey reconstruction: replay events of a session in chronological order.
CREATE INDEX events_session_time_idx
    ON events (session_id, "timestamp");

-- Checkout lookups: find the session that produced a given checkout id.
-- Partial index — checkout events are a small minority of the table.
CREATE INDEX events_checkout_object_idx
    ON events (event_object_id)
    WHERE event_type IN ('checkout_start', 'checkout_success');

-- ---------------------------------------------------------------------------
-- 3) Identity model. Sessions, users, and the mapping between them.
-- ---------------------------------------------------------------------------
-- "users" here means a derived identity, not an authenticated account.
-- Two sessions are merged into the same user when they share an IP within
-- the same store, or when they share a checkout id.

CREATE TABLE sessions (
    session_id  TEXT        PRIMARY KEY,
    store_id    TEXT        NOT NULL,
    user_ip     TEXT        NOT NULL,
    first_seen  TIMESTAMPTZ NOT NULL,
    last_seen   TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Identity worker queries: find sessions in a store with the same IP.
CREATE INDEX sessions_store_ip_idx
    ON sessions (store_id, user_ip);

CREATE TABLE users (
    id          BIGSERIAL   PRIMARY KEY,
    store_id    TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX users_store_idx ON users (store_id);
 
-- Mapping: which session belongs to which user. One session => one user.
-- Updated by the identity worker as merge rules apply.
-- Note: named `session_users` (plural) because `session_user` is a reserved
-- function name in SQL standard.
CREATE TABLE session_users (
    session_id  TEXT        PRIMARY KEY
        REFERENCES sessions (session_id) ON DELETE CASCADE,
    user_id     BIGINT      NOT NULL
        REFERENCES users (id) ON DELETE CASCADE,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX session_users_user_idx ON session_users (user_id);

-- ---------------------------------------------------------------------------
-- 4) Pre-computed daily aggregates. Source of truth for the reporting API.
-- ---------------------------------------------------------------------------
-- Read path: GET /stores/{id}/report?from=...&to=... reads only this table.
-- Write path: aggregator worker upserts a row per (store_id, date) on each cycle.

CREATE TABLE aggregates_daily (
    store_id            TEXT        NOT NULL,
    date                DATE        NOT NULL,
    unique_users        INTEGER     NOT NULL DEFAULT 0,
    sessions            INTEGER     NOT NULL DEFAULT 0,
    page_views          INTEGER     NOT NULL DEFAULT 0,
    add_to_carts        INTEGER     NOT NULL DEFAULT 0,
    checkouts_started   INTEGER     NOT NULL DEFAULT 0,
    checkouts_completed INTEGER     NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, date)
);

-- ---------------------------------------------------------------------------
-- 5) Aggregator cursor. Tracks the latest event timestamp already aggregated,
-- per store, so the worker only processes new events on each cycle.
-- ---------------------------------------------------------------------------

CREATE TABLE aggregator_cursor (
    store_id           TEXT        PRIMARY KEY,
    last_event_time    TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMIT;