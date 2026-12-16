-- Proves cart_signal (ADR 0008) on test data, never on Nana's real data:
-- 1. its counts equal a direct count from the raw events, per category, for both windows;
-- 2. it flags LOW when a category's purchases stop (the scoreboard is changed inside a
--    transaction and rolled back, so nothing is left changed);
-- 3. it says "too few carts" rather than a rate when there are too few carts to judge.
-- The lab feed is fast, so the windows here are 3 minutes, ending at the last landed file.
\set ON_ERROR_STOP on
SELECT date_trunc('minute', max(landed_at)) + interval '1 minute' AS as_of FROM event \gset
\echo '--- 1. cart_signal against the raw events, as of' :'as_of'
WITH s AS (SELECT * FROM cart_signal(:'as_of', '3 minutes', '3 minutes', 100)),
d AS (
    SELECT category,
           count(*) FILTER (WHERE event_type = 'cart_add' AND event_time >= :'as_of'::timestamptz - interval '3 minutes') AS carts,
           count(*) FILTER (WHERE event_type = 'purchase' AND event_time >= :'as_of'::timestamptz - interval '3 minutes') AS purchases,
           count(*) FILTER (WHERE event_type = 'cart_add' AND event_time < :'as_of'::timestamptz - interval '3 minutes') AS normal_carts,
           count(*) FILTER (WHERE event_type = 'purchase' AND event_time < :'as_of'::timestamptz - interval '3 minutes') AS normal_purchases
    FROM event
    WHERE event_type IN ('cart_add', 'purchase')
      AND event_time >= :'as_of'::timestamptz - interval '6 minutes' AND event_time < :'as_of'
    GROUP BY category)
SELECT coalesce(s.category, d.category) AS category, s.carts, s.purchases, s.pct, s.normal_carts,
       s.normal_purchases, s.normal_pct, s.signal,
       (s.carts, s.purchases, s.normal_carts, s.normal_purchases)
           IS NOT DISTINCT FROM (coalesce(d.carts, 0), coalesce(d.purchases, 0),
                                 coalesce(d.normal_carts, 0), coalesce(d.normal_purchases, 0)) AS matches_events
FROM s FULL JOIN d ON d.category = s.category
ORDER BY 1;
\echo '--- 2. purchases removed for Appliances in the recent window (rolled back): expect Appliances LOW'
BEGIN;
DELETE FROM minute_activity
WHERE category = 'Appliances' AND event_type = 'purchase' AND minute >= :'as_of'::timestamptz - interval '3 minutes';
SELECT category, carts, purchases, pct, normal_pct, signal FROM cart_signal(:'as_of', '3 minutes', '3 minutes', 100);
ROLLBACK;
\echo '--- 3. a minimum no category reaches: expect every row too few carts'
SELECT count(*) AS categories, count(*) FILTER (WHERE signal = 'too few carts') AS too_few
FROM cart_signal(:'as_of', '3 minutes', '3 minutes', 100000);
