-- Live shopper activity: tables the streaming job writes, one transaction per
-- micro-batch. Safe to run again: nothing here drops or changes existing data.

SET client_min_messages = warning;   -- no notices for tables that already exist

-- The 26 catalogue products: the category and price every event of a product
-- takes (data_findings.md, problems 6 and 8). Loaded once, not by the streaming job.
CREATE TABLE IF NOT EXISTS product (
    product_id      integer PRIMARY KEY,
    category        text NOT NULL,
    unit_price_ghs  numeric(14,2) NOT NULL CHECK (unit_price_ghs > 0)
);

-- Every event once: the first copy in landing order wins (problems 1 and 5).
CREATE TABLE IF NOT EXISTS event (
    event_id        text PRIMARY KEY,
    event_time      timestamptz NOT NULL,
    time_format     text NOT NULL,
    event_type      text NOT NULL CHECK (event_type IN ('view', 'cart_add', 'purchase')),
    category        text NOT NULL,
    category_text   text,
    product_id      integer,
    quantity        integer CHECK (quantity > 0),
    unit_price_ghs  numeric(14,2),
    session_id      text,
    customer_id     text,
    device          text,
    city            text,
    ab_variant      text,
    issues          text[] NOT NULL DEFAULT '{}',
    file_name       text NOT NULL,
    landed_at       timestamptz NOT NULL,
    stored_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS event_by_time ON event (event_time);   -- scoreboard recalculation

-- Lines that cannot be counted, with the reason; one row per distinct line per file.
CREATE TABLE IF NOT EXISTS quarantine (
    file_name       text NOT NULL,
    line_md5        text NOT NULL,
    line            text NOT NULL,
    reason          text NOT NULL,
    landed_at       timestamptz NOT NULL,
    stored_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (file_name, line_md5)
);

-- One row per file per micro-batch: proof of what was read, kept, repeated or
-- set aside, and the landed-to-queryable latency of every file.
CREATE TABLE IF NOT EXISTS ingest_ledger (
    query_id        text NOT NULL,
    batch_id        bigint NOT NULL,
    file_name       text NOT NULL,
    data_lines      integer NOT NULL,
    events_new      integer NOT NULL,
    repeats         integer NOT NULL,
    quarantined     integer NOT NULL,
    landed_at       timestamptz NOT NULL,
    committed_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (query_id, batch_id, file_name),
    CHECK (data_lines = events_new + repeats + quarantined)
);

-- The scoreboard: events per minute, category and type. Rows touched by a
-- batch are recalculated from event, never incremented (problem 4).
CREATE TABLE IF NOT EXISTS minute_activity (
    minute          timestamptz NOT NULL,
    category        text NOT NULL,
    event_type      text NOT NULL,
    events          integer NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (minute, category, event_type)
);

-- Daily purchases (UTC days); a day is final 48 h after it ends, because
-- events arrive up to 30 h late (problem 4).
CREATE OR REPLACE VIEW daily_purchases AS
SELECT day, category, purchases,
       now() >= (day + 3)::timestamp AT TIME ZONE 'UTC' AS is_final
FROM (SELECT (minute AT TIME ZONE 'UTC')::date AS day, category, sum(events) AS purchases
      FROM minute_activity
      WHERE event_type = 'purchase'
      GROUP BY 1, 2) AS d;
