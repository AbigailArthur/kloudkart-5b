"""Write one micro-batch to PostgreSQL in ONE transaction (ADR: transactional
sink). Either every effect of a batch is stored, or none is: a job killed
mid-batch leaves nothing behind, and the batch simply runs again.

    1. every line of the batch is copied into a temporary table
    2. events go into `event`, the first copy of each event_id in landing order;
       a repeat of an event already stored is ignored (ON CONFLICT DO NOTHING)
    3. uncountable lines go into `quarantine`, with their reason
    4. scoreboard rows (`minute_activity`, and `minute_activity_v2` through
       refresh_minute_activity_v2) for every minute that received a new event
       are recalculated from `event`: never incremented, so a batch that runs
       twice, or a late event, cannot count twice
    5. one ledger row per file: lines read = new events + repeats + quarantined

Running the same batch again changes nothing. Connection details come from the
libpq environment variables (PGHOST, PGUSER, PGPASSWORD, PGDATABASE).
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import psycopg

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"

# The columns the streaming job hands over, in this order.
LINE_COLUMNS = ["kind", "reason", "file_name", "landed_at", "line", "event_id", "event_time",
                "time_format", "event_type", "category", "category_text", "product_id",
                "quantity", "unit_price_ghs", "session_id", "customer_id", "device", "city",
                "ab_variant", "issues"]

STAGE = """
CREATE TEMP TABLE batch_line (
    kind text, reason text, file_name text, landed_at timestamptz, line text,
    event_id text, event_time timestamptz, time_format text, event_type text,
    category text, category_text text, product_id integer, quantity integer,
    unit_price_ghs numeric(14,2), session_id text, customer_id text, device text,
    city text, ab_variant text, issues text[], line_md5 text
) ON COMMIT DROP
"""

# Step 2. DISTINCT ON keeps the first copy of an id inside the batch; ON CONFLICT
# keeps the copy already stored by an earlier batch. The catalogue decides the
# category of its 26 products (ADR: category from the product reference).
INSERT_EVENTS = """
INSERT INTO event (event_id, event_time, time_format, event_type, category, category_text,
                   product_id, quantity, unit_price_ghs, session_id, customer_id, device,
                   city, ab_variant, issues, file_name, landed_at)
SELECT DISTINCT ON (b.event_id)
       b.event_id, b.event_time, b.time_format, b.event_type,
       coalesce(p.category, b.category), b.category_text, b.product_id, b.quantity,
       b.unit_price_ghs, b.session_id, b.customer_id, b.device, b.city, b.ab_variant,
       CASE WHEN p.category <> b.category
            THEN array_append(b.issues, 'category_conflicts_catalogue') ELSE b.issues END,
       b.file_name, b.landed_at
FROM batch_line b LEFT JOIN product p USING (product_id)
WHERE b.kind = 'event'
ORDER BY b.event_id, b.landed_at, b.file_name, b.line
ON CONFLICT (event_id) DO NOTHING
RETURNING file_name, date_trunc('minute', event_time) AS minute
"""

INSERT_QUARANTINE = """
INSERT INTO quarantine (file_name, line_md5, line, reason, landed_at)
SELECT DISTINCT ON (file_name, line_md5) file_name, line_md5, line, reason, landed_at
FROM batch_line WHERE kind = 'quarantine'
ON CONFLICT (file_name, line_md5) DO NOTHING
"""

# Step 4: the minutes that changed, rebuilt from every event stored in them.
CLEAR_MINUTES = "DELETE FROM minute_activity WHERE minute = ANY(%(minutes)s::timestamptz[])"
RECALCULATE = """
INSERT INTO minute_activity (minute, category, event_type, events)
SELECT t.minute, e.category, e.event_type, count(*)
FROM unnest(%(minutes)s::timestamptz[]) AS t(minute)
JOIN event e ON e.event_time >= t.minute AND e.event_time < t.minute + interval '1 minute'
GROUP BY 1, 2, 3
"""

LEDGER = """
INSERT INTO ingest_ledger (query_id, batch_id, file_name, data_lines, events_new,
                           repeats, quarantined, landed_at)
SELECT %(query_id)s, %(batch_id)s, f.file_name, f.data_lines, coalesce(n.events_new, 0),
       f.data_lines - coalesce(n.events_new, 0) - f.quarantined, f.quarantined, f.landed_at
FROM (SELECT file_name, min(landed_at) AS landed_at,
             count(*) FILTER (WHERE kind <> 'header') AS data_lines,
             count(*) FILTER (WHERE kind = 'quarantine') AS quarantined
      FROM batch_line GROUP BY file_name) f
LEFT JOIN (SELECT unnest(%(files)s::text[]) AS file_name, unnest(%(counts)s::int[]) AS events_new) n
       USING (file_name)
ON CONFLICT (query_id, batch_id, file_name) DO NOTHING
"""


def connect() -> psycopg.Connection:
    conn = psycopg.connect(autocommit=False)
    conn.execute("SET TIME ZONE 'UTC'")
    conn.commit()
    return conn


def apply_schema(conn: psycopg.Connection) -> int:
    """Create anything missing (schema.sql) and load the product catalogue
    (products.sql); both are safe to run again, so a new machine needs only the
    feed and .env. Returns the number of catalogue products."""
    for name in ("schema.sql", "products.sql"):
        conn.execute((SQL_DIR / name).read_text())
    products = conn.execute("SELECT count(*) FROM product").fetchone()[0]
    conn.commit()
    return products


def write_batch(conn: psycopg.Connection, query_id: str, batch_id: int, rows) -> dict:
    """Store one micro-batch. `rows` are tuples in LINE_COLUMNS order (headers
    included). Returns the batch totals for the job's log."""
    with conn.transaction():
        cur = conn.cursor()
        # one writer at a time: the live job and a reconcile run may both write,
        # and two transactions rebuilding the same minute must not interleave
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('kloudkart_sink'))")
        cur.execute(STAGE)
        with cur.copy(f"COPY batch_line ({', '.join(LINE_COLUMNS)}, line_md5) FROM STDIN") as copy:
            for row in rows:
                copy.write_row((*row, hashlib.md5(row[4].encode()).hexdigest()))
        cur.execute(INSERT_EVENTS)
        stored = cur.fetchall()
        cur.execute(INSERT_QUARANTINE)
        new_by_file: dict[str, int] = {}
        for file_name, _ in stored:
            new_by_file[file_name] = new_by_file.get(file_name, 0) + 1
        minutes = sorted({minute for _, minute in stored})
        if minutes:
            cur.execute(CLEAR_MINUTES, {"minutes": minutes})
            cur.execute(RECALCULATE, {"minutes": minutes})
            # scoreboard v2 (ADR 0006): the same function the backfill uses
            cur.execute("SELECT refresh_minute_activity_v2(%(minutes)s::timestamptz[])", {"minutes": minutes})
        cur.execute(LEDGER, {"query_id": query_id, "batch_id": batch_id,
                             "files": list(new_by_file), "counts": list(new_by_file.values())})
        totals = cur.execute("""
            SELECT count(DISTINCT file_name), count(*) FILTER (WHERE kind <> 'header'),
                   count(*) FILTER (WHERE kind = 'quarantine')
            FROM batch_line""").fetchone()
    return {"files": totals[0], "data_lines": totals[1], "events_new": len(stored),
            "quarantined": totals[2], "repeats": totals[1] - len(stored) - totals[2],
            "minutes_recalculated": len(minutes)}
