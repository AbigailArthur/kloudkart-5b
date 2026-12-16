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

-- Scoreboard v2 (ADR 0006): one row per minute and category, with purchase
-- units and value. Rows are rebuilt by refresh_minute_activity_v2, the ONE
-- definition used both by every micro-batch and by the backfill of history.
CREATE TABLE IF NOT EXISTS minute_activity_v2 (
    minute              timestamptz NOT NULL,
    category            text NOT NULL,
    views               integer NOT NULL,
    cart_adds           integer NOT NULL,
    purchases           integer NOT NULL,
    units_purchased     integer NOT NULL,
    purchase_value_ghs  numeric(14,2) NOT NULL,
    purchases_unvalued  integer NOT NULL,   -- quantity or price unusable (problems 6, 7)
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (minute, category)
);

-- Rebuild the given minutes from `event`. The advisory lock makes a backfill
-- and a micro-batch take turns, so neither can write counts the other has not
-- seen. Value = quantity x price, the event's price or else the catalogue's.
CREATE OR REPLACE FUNCTION refresh_minute_activity_v2(minutes timestamptz[]) RETURNS integer
LANGUAGE sql AS $$
    SELECT pg_advisory_xact_lock(hashtext('minute_activity_v2'));
    DELETE FROM minute_activity_v2 WHERE minute = ANY(minutes);
    INSERT INTO minute_activity_v2 (minute, category, views, cart_adds, purchases,
                                    units_purchased, purchase_value_ghs, purchases_unvalued)
    SELECT t.minute, e.category,
           count(*) FILTER (WHERE e.event_type = 'view'),
           count(*) FILTER (WHERE e.event_type = 'cart_add'),
           count(*) FILTER (WHERE e.event_type = 'purchase'),
           coalesce(sum(e.quantity) FILTER (WHERE e.event_type = 'purchase'), 0),
           coalesce(sum(e.quantity * coalesce(e.unit_price_ghs, p.unit_price_ghs))
                    FILTER (WHERE e.event_type = 'purchase'), 0),
           count(*) FILTER (WHERE e.event_type = 'purchase'
                            AND (e.quantity IS NULL OR coalesce(e.unit_price_ghs, p.unit_price_ghs) IS NULL))
    FROM unnest(minutes) AS t(minute)
    JOIN event e ON e.event_time >= t.minute AND e.event_time < t.minute + interval '1 minute'
    LEFT JOIN product p USING (product_id)
    GROUP BY 1, 2;
    SELECT cardinality(minutes);
$$;

-- Live cart-to-purchase signal per category (ADR 0008). Read from the scoreboard, so repeats and late
-- events are already handled. Whole minutes only: the minute in progress is still filling.
CREATE OR REPLACE FUNCTION cart_signal(as_of timestamptz DEFAULT now(),
                                       recent_window interval DEFAULT '15 minutes',
                                       normal_window interval DEFAULT '3 hours',
                                       min_carts integer DEFAULT 100)
RETURNS TABLE (category text, carts bigint, purchases bigint, pct numeric,
               normal_carts bigint, normal_purchases bigint, normal_pct numeric, signal text)
LANGUAGE sql STABLE AS $$
    WITH edge AS (SELECT date_trunc('minute', as_of) AS e),
    w AS (
        SELECT m.category,
               sum(m.events) FILTER (WHERE m.event_type = 'cart_add' AND m.minute >= e - recent_window) AS carts,
               sum(m.events) FILTER (WHERE m.event_type = 'purchase' AND m.minute >= e - recent_window) AS purchases,
               sum(m.events) FILTER (WHERE m.event_type = 'cart_add' AND m.minute < e - recent_window) AS normal_carts,
               sum(m.events) FILTER (WHERE m.event_type = 'purchase' AND m.minute < e - recent_window) AS normal_purchases
        FROM minute_activity m, edge
        WHERE m.minute >= e - recent_window - normal_window AND m.minute < e
          AND m.event_type IN ('cart_add', 'purchase')
        GROUP BY m.category),
    c AS (
        SELECT k.category, coalesce(w.carts, 0) AS carts, coalesce(w.purchases, 0) AS purchases,
               coalesce(w.normal_carts, 0) AS normal_carts, coalesce(w.normal_purchases, 0) AS normal_purchases
        FROM (SELECT p.category FROM product p UNION SELECT w.category FROM w) k
        LEFT JOIN w ON w.category = k.category)
    SELECT c.category, c.carts, c.purchases, round(100.0 * c.purchases / nullif(c.carts, 0), 1),
           c.normal_carts, c.normal_purchases, round(100.0 * c.normal_purchases / nullif(c.normal_carts, 0), 1),
           CASE WHEN c.carts < min_carts THEN 'too few carts'
                WHEN c.normal_carts < min_carts THEN 'no normal yet'
                WHEN c.purchases * c.normal_carts < 0.5 * c.normal_purchases * c.carts THEN 'LOW'
                ELSE 'ok' END
    FROM c ORDER BY c.category;
$$;
-- The contract for whoever queries these tables (read it with \d+ in psql).
COMMENT ON TABLE product IS 'The 26 catalogue products of cohort_1 with category and GHS price; loaded by the job at every start from jobs/sql/products.sql.';
COMMENT ON TABLE event IS 'Every shopper event exactly once: the first copy of each event_id in landing order, cleaned (data_findings.md).';
COMMENT ON COLUMN event.event_time IS 'When the event happened, UTC. If the feed time was unreadable: the landing time of its file (time_format = estimated_from_landing).';
COMMENT ON COLUMN event.category IS 'Catalogue category for the 26 catalogue products, otherwise the feed label normalised; the label as written is in category_text (ADR 0003).';
COMMENT ON COLUMN event.quantity IS 'Units; NULL when the feed value was 0, negative or unreadable (issue invalid_quantity).';
COMMENT ON COLUMN event.unit_price_ghs IS 'Price per unit in GHS, pesewas converted; NULL when the feed value was unusable (issue unusable_price).';
COMMENT ON COLUMN event.issues IS 'Fields repaired or set aside without losing the event, for example price_in_pesewas, invalid_quantity, category_conflicts_catalogue.';
COMMENT ON COLUMN event.landed_at IS 'When the file holding the event landed, UTC; landed_at minus event_time is how late the event arrived.';
COMMENT ON TABLE quarantine IS 'Lines that cannot be counted as events, with the reason; they are in no count.';
COMMENT ON TABLE ingest_ledger IS 'One row per file per micro-batch: data_lines = events_new + repeats + quarantined; committed_at minus landed_at is landed-to-queryable time.';
COMMENT ON TABLE minute_activity IS 'The scoreboard: events per UTC minute, category and type, rebuilt from event whenever the minute gets a new event; late events count in the minute they happened.';
COMMENT ON VIEW daily_purchases IS 'Purchases per UTC day and category; is_final is true once the day ended more than 48 h ago, after which late events can no longer change it (ADR 0002).';
COMMENT ON TABLE minute_activity_v2 IS 'Scoreboard v2 per UTC minute and category, with units and purchase value in GHS; rebuilt only by refresh_minute_activity_v2 (ADR 0006).';
COMMENT ON FUNCTION cart_signal(timestamptz, interval, interval, integer) IS 'Live cart-to-purchase rate per category from the scoreboard: the last 15 whole minutes against the 3 hours before; LOW under half its normal, too few carts under 100 (ADR 0008).';
