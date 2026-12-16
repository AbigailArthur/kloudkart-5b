# ADR 0002: Late data is counted in the minute it happened; a day is final 48 hours after it ends

- Status: accepted, 2026-12-15 (evidence added 2026-12-16)
- Author: Abigail Arthur

## Context

Events arrive late. In the normal recording 124 of 31,204 events with a
readable time were 3 to 30 hours old when their file landed; the flash-sale
recording has 43. Both recordings top out at exactly 108,000 s (30 h)
(profile tables N26, F26). Finance needs to know when a day's purchase count
will no longer change.

## Decision

A late event is stored like any other and counted in the minute it happened:
its batch rebuilds that minute of the scoreboard from the stored events
(ADR 0001), so no watermark is needed and nothing is dropped.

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

## Evidence

`evidence/checks/late_data_flash.txt` (`checks/late_data.sql`): in a 5-minute
flash-sale run, 664 late events (69 of them 2 to 30 h late) are all stored; the
274 scoreboard rows of the 82 minutes they fell in were rebuilt after those
minutes ended and match a direct count exactly; 59 events from the previous
day are counted on that day. A 10-minute watermark would have dropped 455
events and 12 of 553 purchases; even 24 hours would have dropped 17 events.

## Cost if wrong

Too short: a final number changes and no longer matches Finance; detectable,
because every event keeps its landing time. Too long: Finance waits longer than
needed; no number is wrong.
