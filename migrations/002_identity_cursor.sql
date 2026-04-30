BEGIN;

-- Separate cursor for the identity worker so it advances independently
-- of the aggregator cursor. Both workers use the same cursor shape but
-- read/write different tables, removing any ordering dependency between them.
CREATE TABLE IF NOT EXISTS identity_cursor (
    store_id        TEXT        PRIMARY KEY,
    last_event_time TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMIT;