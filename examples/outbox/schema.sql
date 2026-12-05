-- ---------------------------------------------------------------------------
-- Producer side: the order service owns these two tables.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS orders (
    id          BIGSERIAL   PRIMARY KEY,
    customer_id TEXT        NOT NULL,
    total_cents BIGINT      NOT NULL CHECK (total_cents > 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The outbox is just another table in the same database, so writing to it
-- can share the transaction that writes the business row.
CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL   PRIMARY KEY,                       -- relay order
    event_id     UUID        NOT NULL UNIQUE DEFAULT gen_random_uuid(), -- dedupe key, stable across retries
    aggregate_id TEXT        NOT NULL,
    event_type   TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at      TIMESTAMPTZ                                     -- NULL = not yet published
);

-- Partial index: the relay only ever scans unsent rows, so the index stays
-- small no matter how many sent rows pile up.
CREATE INDEX IF NOT EXISTS outbox_unsent_idx ON outbox (id) WHERE sent_at IS NULL;

-- ---------------------------------------------------------------------------
-- Consumer side: in a real system this lives in the consumer's own database.
-- It shares a database here only to keep the example to one container.
-- ---------------------------------------------------------------------------

-- The inbox records which event IDs have already been applied.
CREATE TABLE IF NOT EXISTS inbox (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A deliberately non-idempotent read model: applying the same event twice
-- would double count. The inbox is what keeps it correct.
CREATE TABLE IF NOT EXISTS customer_stats (
    customer_id TEXT   PRIMARY KEY,
    order_count BIGINT NOT NULL,
    total_cents BIGINT NOT NULL
);
