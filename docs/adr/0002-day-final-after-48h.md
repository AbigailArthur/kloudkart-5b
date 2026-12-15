# ADR 0002: A day's purchase count is final 48 hours after the day ends

- Status: accepted, 2026-12-15
- Author: Abigail Arthur

## Context

Events arrive late. In the normal recording 124 of 31,204 events with a
readable time were 3 to 30 hours old when their file landed; the flash-sale
recording has 43. Both recordings top out at exactly 108,000 s (30 h)
(profile tables N26, F26). Finance needs to know when a day's purchase count
will no longer change.

## Decision

The view `daily_purchases` marks a UTC day `is_final` from 48 hours after the
day ends. Late events are never refused: one that arrives later is still stored
and counted, and its landing time in `event` shows it came after the promise.

## Alternatives

| Threshold | Trade-off |
| --- | --- |
| 24 h | Finance gets numbers a day sooner, but about 0.4% of events (124 in the normal recording) can still change a "final" day. |
| 30 h (the maximum seen) | No margin: one event slower than anything recorded changes a final number. |
| 48 h (chosen) | Covers the longest delay seen plus 18 h of margin, for one day of waiting beyond the 30 h. |
| 72 h | Safer, but Finance waits an extra day for nothing the data shows. |

## Consequences

- Nana sees purchases update live; Finance reads a day only once it is final.
- The threshold lives in one place (the view) and can be changed without
  touching data.

## Cost if wrong

Too short: a final number changes and no longer matches Finance; detectable,
because every event keeps its landing time. Too long: Finance waits longer than
needed; no number is wrong.
