-- Scoreboard v2 against the events it is built from, and against scoreboard v1
-- (ADR 0006; runbook section 7). Read-only. Both counts must be 0. For a new
-- scoreboard, copy this file and change the table and its columns.
SET TIME ZONE 'UTC';

\echo 'v2 against a direct count from event (every minute and category)'
WITH direct AS (
    SELECT date_trunc('minute', e.event_time) AS minute, e.category,
           count(*) FILTER (WHERE e.event_type = 'view') AS views,
           count(*) FILTER (WHERE e.event_type = 'cart_add') AS cart_adds,
           count(*) FILTER (WHERE e.event_type = 'purchase') AS purchases,
           coalesce(sum(e.quantity) FILTER (WHERE e.event_type = 'purchase'), 0) AS units,
           coalesce(sum(e.quantity * coalesce(e.unit_price_ghs, p.unit_price_ghs)) FILTER (WHERE e.event_type = 'purchase'), 0) AS value,
           count(*) FILTER (WHERE e.event_type = 'purchase'
                            AND (e.quantity IS NULL OR coalesce(e.unit_price_ghs, p.unit_price_ghs) IS NULL)) AS unvalued
    FROM event e LEFT JOIN product p USING (product_id)
    GROUP BY 1, 2)
SELECT count(*) AS keys_compared,
       count(*) FILTER (WHERE d.minute IS NULL OR v.minute IS NULL
           OR (d.views, d.cart_adds, d.purchases, d.units, d.value, d.unvalued) IS DISTINCT FROM
              (v.views, v.cart_adds, v.purchases, v.units_purchased, v.purchase_value_ghs, v.purchases_unvalued)) AS mismatches
FROM direct d FULL JOIN minute_activity_v2 v USING (minute, category);

\echo 'v2 against v1 (views, carts, purchases per minute and category)'
WITH v1 AS (
    SELECT minute, category,
           sum(events) FILTER (WHERE event_type = 'view') AS views,
           sum(events) FILTER (WHERE event_type = 'cart_add') AS cart_adds,
           sum(events) FILTER (WHERE event_type = 'purchase') AS purchases
    FROM minute_activity GROUP BY 1, 2)
SELECT count(*) AS keys_compared,
       count(*) FILTER (WHERE a.minute IS NULL OR b.minute IS NULL
           OR (coalesce(a.views, 0), coalesce(a.cart_adds, 0), coalesce(a.purchases, 0))
              IS DISTINCT FROM (b.views, b.cart_adds, b.purchases)) AS mismatches
FROM v1 a FULL JOIN minute_activity_v2 b USING (minute, category);
