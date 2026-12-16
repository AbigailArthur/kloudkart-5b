-- Late data: every late event is counted in the minute and day it happened,
-- not when it arrived (README stage 3; ADRs 0001, 0002). Read-only.
-- Late = its file landed more than 2 minutes after the event's own time
-- (events whose time was unreadable and estimated from landing are left out).
SET TIME ZONE 'UTC';

\echo '1. Late events stored, by how late'
SELECT CASE WHEN lag < interval '30 minutes' THEN 'a: 2-30 min'
            WHEN lag < interval '2 hours' THEN 'b: 30 min-2 h' ELSE 'c: 2-32 h' END AS lateness,
       count(*) AS events, count(*) FILTER (WHERE event_type = 'purchase') AS purchases,
       min(lag) AS least_late, max(lag) AS most_late
FROM (SELECT event_type, landed_at - event_time AS lag FROM event
      WHERE time_format <> 'estimated_from_landing') AS e
WHERE lag > interval '2 minutes'
GROUP BY 1 ORDER BY 1;

\echo '2. Minutes that received late events: scoreboard rebuilt after the minute ended, and exact'
WITH late AS (
    SELECT DISTINCT date_trunc('minute', event_time) AS minute FROM event
    WHERE time_format <> 'estimated_from_landing' AND landed_at - event_time > interval '2 minutes'),
direct AS (
    SELECT date_trunc('minute', e.event_time) AS minute, e.category, e.event_type, count(*) AS events
    FROM event e JOIN late l ON e.event_time >= l.minute AND e.event_time < l.minute + interval '1 minute'
    GROUP BY 1, 2, 3),
board AS (SELECT s.* FROM minute_activity s JOIN late USING (minute))
SELECT (SELECT count(*) FROM late) AS minutes_with_late_events,
       (SELECT count(*) FROM board) AS scoreboard_rows_in_them,
       (SELECT count(*) FROM board WHERE updated_at > minute + interval '2 minutes') AS rows_rebuilt_after_the_minute,
       (SELECT count(*) FROM direct d FULL JOIN board b USING (minute, category, event_type)
        WHERE d.events IS DISTINCT FROM b.events) AS mismatches;

\echo '3. Late events that crossed midnight: counted on the day they happened'
SELECT (event_time AT TIME ZONE 'UTC')::date AS happened_on, (landed_at AT TIME ZONE 'UTC')::date AS landed_on,
       count(*) AS events, count(*) FILTER (WHERE event_type = 'purchase') AS purchases
FROM event
WHERE time_format <> 'estimated_from_landing'
  AND (event_time AT TIME ZONE 'UTC')::date <> (landed_at AT TIME ZONE 'UTC')::date
GROUP BY 1, 2 ORDER BY 1, 2;
SELECT * FROM daily_purchases ORDER BY day, category;

\echo '4. What a Spark watermark would have dropped instead (ADR 0001)'
SELECT w.watermark, count(e.*) AS events_dropped, count(e.*) FILTER (WHERE e.event_type = 'purchase') AS purchases_dropped
FROM (VALUES ('10 minutes'::interval), ('1 hour'), ('24 hours')) AS w(watermark)
LEFT JOIN event e ON e.time_format <> 'estimated_from_landing' AND e.landed_at - e.event_time > w.watermark
GROUP BY 1 ORDER BY 1;
