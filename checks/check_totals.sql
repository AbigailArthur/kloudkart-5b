-- Totals that must reconcile after any run: the ledger against the events
-- stored, the scoreboard against the events, every price against the catalogue.
-- Read-only. Output: item,value (psql --csv), always in this order. After a
-- lost checkpoint the ledger holds more than one query run: the files are then
-- counted once, their lines once per run.

SELECT item, value FROM (
    SELECT  1 AS n, 'ledger: files' AS item, count(DISTINCT file_name)::text AS value FROM ingest_ledger
    UNION ALL SELECT  2, 'ledger: query runs (checkpoints)', count(DISTINCT query_id)::text FROM ingest_ledger
    UNION ALL SELECT  3, 'ledger: micro-batches', count(DISTINCT (query_id, batch_id))::text FROM ingest_ledger
    UNION ALL SELECT  4, 'ledger: data lines', sum(data_lines)::text FROM ingest_ledger
    UNION ALL SELECT  5, 'ledger: new events', sum(events_new)::text FROM ingest_ledger
    UNION ALL SELECT  6, 'ledger: repeats', sum(repeats)::text FROM ingest_ledger
    UNION ALL SELECT  7, 'ledger: quarantined', sum(quarantined)::text FROM ingest_ledger
    UNION ALL SELECT  8, 'event: rows', count(*)::text FROM event
    UNION ALL SELECT  9, 'event: purchases', count(*) FILTER (WHERE event_type = 'purchase')::text FROM event
    UNION ALL SELECT 10, 'scoreboard: events (must equal event rows)', sum(events)::text FROM minute_activity
    UNION ALL SELECT 11, 'scoreboard: purchases', sum(events) FILTER (WHERE event_type = 'purchase')::text FROM minute_activity
    UNION ALL SELECT 12, 'event: category_conflicts_catalogue', count(*) FILTER (WHERE 'category_conflicts_catalogue' = ANY(issues))::text FROM event
    UNION ALL SELECT 13, 'event: usable price on a catalogue product', count(*)::text FROM event e JOIN product p USING (product_id) WHERE e.unit_price_ghs IS NOT NULL
    UNION ALL SELECT 14, 'event: ... of which not the catalogue price', count(*)::text FROM event e JOIN product p USING (product_id) WHERE e.unit_price_ghs <> p.unit_price_ghs
    UNION ALL SELECT 15, 'quarantine: distinct lines per file', count(*)::text FROM quarantine
) AS totals ORDER BY n;
