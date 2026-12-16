-- Backfill scoreboard v2 from every stored event, with the same function the
-- streaming job calls for each micro-batch. Safe to run at any time, also while
-- the job runs (the function's advisory lock serialises the two), and safe to
-- run again: each minute is rebuilt, never added to.
SET TIME ZONE 'UTC';
SELECT refresh_minute_activity_v2(array_agg(DISTINCT date_trunc('minute', event_time))) AS minutes_rebuilt
FROM event;
