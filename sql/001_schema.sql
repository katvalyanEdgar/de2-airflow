CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.batches (
    batch_id text PRIMARY KEY,
    sha256 char(64) NOT NULL,
    row_count integer NOT NULL CHECK (row_count > 0),
    status text NOT NULL DEFAULT 'raw' CHECK (status IN ('raw', 'processed')),
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz
);

CREATE TABLE IF NOT EXISTS raw.product_events (
    batch_id text NOT NULL REFERENCES meta.batches(batch_id),
    row_number integer NOT NULL,
    payload jsonb NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, row_number)
);

CREATE TABLE IF NOT EXISTS ods.product_events (
    event_id text PRIMARY KEY,
    product_id bigint NOT NULL CHECK (product_id > 0),
    event_at timestamptz NOT NULL,
    operation text NOT NULL CHECK (operation IN ('upsert', 'delete')),
    name text NOT NULL CHECK (btrim(name) <> ''),
    category text NOT NULL CHECK (category IN ('electronics', 'home', 'stationery')),
    price numeric(12,2) NOT NULL CHECK (price >= 0),
    batch_id text NOT NULL REFERENCES meta.batches(batch_id),
    UNIQUE (product_id, event_at)
);

CREATE TABLE IF NOT EXISTS ods.products_history (
    product_id bigint NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    is_current boolean NOT NULL,
    is_deleted boolean NOT NULL,
    name text NOT NULL,
    category text NOT NULL,
    price numeric(12,2) NOT NULL CHECK (price >= 0),
    source_event_id text NOT NULL REFERENCES ods.product_events(event_id),
    PRIMARY KEY (product_id, valid_from),
    CHECK (valid_to IS NULL OR valid_from < valid_to),
    CHECK (is_current = (valid_to IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS one_current_product
    ON ods.products_history(product_id) WHERE is_current;

-- Operational current state, without aggregations or a data mart.
CREATE OR REPLACE VIEW ods.products_current AS
SELECT product_id, name, category, price, valid_from, source_event_id
FROM ods.products_history
WHERE is_current AND NOT is_deleted;
