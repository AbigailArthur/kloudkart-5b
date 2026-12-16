# ADR 0006: Change the scoreboard by backfilling from stored events, with one definition

- Status: accepted, 2026-12-16
- Author: Abigail Arthur

## Context

Nana asked for purchase units and value next to the counts. Changing what the
scoreboard holds must not stop the live feed, must cover all history, and must
be provably right at the switch: no minute counted by the old rule on one side
and the new rule on the other, nothing missed between the backfill and the
first live batch.

This is the rehearsal for the brief's Drill 2, a change the checkpoint cannot
absorb. Here the checkpoint holds only which files were read (ADR 0001), so it
survives any change to how the scoreboard aggregates; the work is rebuilding
history and proving the switch.

## Decision

Scoreboard v2 (`minute_activity_v2`): one row per minute and category with
views, cart adds, purchases, units purchased, purchase value in GHS and
purchases that cannot be valued. Value = quantity x price, the event's cleaned
price or else the catalogue price (data_findings.md problem 6); a purchase with
no usable quantity is counted as unvalued, never guessed.

The definition exists ONCE, as the database function
`refresh_minute_activity_v2(minutes)`. Every micro-batch calls it for the
minutes it touched (`kloudkart/sink.py`); the backfill calls it for every minute
in `event` (`jobs/sql/backfill_minute_activity_v2.sql`). It rebuilds minutes,
never adds to them, and takes an advisory lock so a batch and the backfill take
turns. The switch-over is therefore: deploy the function and the sink, restart
the job, run the backfill while the job runs. Order and overlap do not matter;
v1 keeps running until its readers move.

## Alternatives

| Option | Why not |
| --- | --- |
| Replay every landed file through Spark | Slow, and repeats work already done: every event is already stored, cleaned, once. |
| Stop the feed, backfill, restart | Needless downtime; the lock makes running both safe. |
| Write the v2 rule twice, in Python for batches and in SQL for the backfill | Two copies drift; a mismatch between history and new data would be hard to see. |
| Increment v2 from each batch, backfill only once | A late event, a batch re-run or a backfill overlapping a batch would count twice. |

## Evidence

`evidence/drills/drill2_scoreboard_change.txt`: v1 ran for 90 s of a 4-minute live
feed; v2 was deployed with the job restarted while files kept landing; the
backfill rebuilt 32 minutes while the job ran; the job then wrote 109 v2 rows on
its own. Over all 123 minute-and-category keys: 0 differences between v2 and a
separate direct count from `event`, and 0 between v2 and v1 for views, carts and
purchases. Views + carts + purchases = 6,283 = the events stored; the ledger
6,349 lines = 6,283 + 57 repeats + 9 quarantined = the generator's rows.

## Cost if wrong

If the value rule is wrong, only v2 is wrong: fix the function, rerun the
backfill, and every minute is rebuilt; no event changes. A function change
that is not followed by a backfill would leave old minutes on the old rule:
the backfill is part of any change to the function.
