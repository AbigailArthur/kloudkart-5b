# Post-mortem: the live job was killed on a live feed (Drill 1 rehearsal)

Blameless. This describes what the system did and what we change, not who did what.

| | |
| --- | --- |
| Date | 2026-12-16 |
| Kind | Rehearsal of the brief's Drill 1: the job dies without warning, recovery with runbook.md only |
| Machine | Lab laptop, Spark container 2 CPU / 4 GB, PostgreSQL 16, test data only (never Nana's) |
| Evidence | evidence/drills/drill1_rehearsal.txt (this run), evidence/drills/drill1_kill_mid_batch.txt (the mid-batch case) |
| Status | Resolved, nothing lost, nothing counted twice |

## Summary

The streaming job was killed with SIGKILL at a random moment, 99 s into a 6-minute live feed.
The freshness alert fired 35 s later. Following runbook.md sections 5 and 6, the job was restarted
with its checkpoint, caught up on 19 waiting files, and the data was fresh again 62 s after the kill.
Reconciliation against the feed found 0 events missing and 0 counted twice.

## Impact

- For about one minute the live numbers stopped moving. At the worst point the oldest unread file
  was 55 s old, with 19 files waiting (monitor, 10:14:21).
- No events lost: reconcile re-read all 120 files (9,501 lines) and found 0 missing.
- Nothing counted twice: 9,394 stored events = 9,394 on the scoreboard; 276 purchases = 276.
- No wrong prices: 0 of 9,253 usable prices differ from the catalogue.
- Daily totals were never wrong, only late. Two mails were sent: one STALE and one RECOVERED, with no noise.

## Timeline (UTC, from the evidence file, the ledger and Mailpit)

| Time | Event |
| --- | --- |
| 10:11:46 | Live feed and monitor running |
| 10:13:24.25 | Batch 31 committed (last commit before the failure) |
| 10:13:25 | Job processes killed with SIGKILL (87243, 87249, 87296) |
| 10:13:26 | First file nobody reads arrives (events_000035_20261216T101326.csv) |
| 10:13:59 | Monitor: oldest waiting file 33 s, over the 30 s limit; STALE mail sent |
| 10:14:00.37 | STALE mail received (Mailpit) |
| 10:14:04 | On-call reads the mail, starts runbook 5.1: status shows job NOT running, 13 files waiting, oldest 39 s |
| 10:14:04 | Runbook 5.2: ledger shows batch 31 complete, so the checkpoint is kept (no repair needed) |
| 10:14:16 | Runbook 5.3: .\ops.ps1 start, checkpoint kept |
| 10:14:27.80 | RECOVERED mail received: oldest waiting file back under 30 s |
| 10:14:39 | Runbook 5.4: status shows waiting : nothing, backlog cleared |
| 10:17:48 | Feed finished |
| after | Runbook 6.1 reconcile: 0 missing. Runbook 6.2 check_totals: all counts agree |

| Measure | Value | From |
| --- | --- | --- |
| Time to detect | 35 s | kill 10:13:25 to STALE mail 10:14:00 |
| Time to respond | 16 s (scripted, a lower bound) | mail 10:14:00 to restart 10:14:16 |
| Restart to fresh | 12 s | 10:14:16 to RECOVERED 10:14:27 |
| Kill to fresh | 62 s | 10:13:25 to 10:14:27 |
| Kill to backlog cleared | at most 74 s | 10:13:25 to 10:14:39 |

Detection cannot be faster than about 30-35 s: the alert waits until a file has waited 30 s
(ADR 0005) and checks every 5 s.

## What was in flight

Nothing. The kill came 1 s after batch 31 committed: Spark's checkpoint showed batch 31 both planned
and finished, and the ledger held batch 31 complete (1 file, 104 lines). The section of the evidence
file headed "the in-flight batch 31 after the restart" therefore shows batch 31 as committed before the
kill (a note at the end of the file says so).

The kill can land in three places. All three are safe, and the first was proven separately:

1. **During a batch, before the database commit.** The database transaction rolls back, so the batch
   leaves no rows, not even ledger rows. Spark has planned the batch but not finished it, so it re-runs
   the whole batch after the restart. Proven in drill1_kill_mid_batch.txt: 0 rows stored, and batch 0
   re-ran after the restart.
2. **After the database commit, before Spark's commit marker.** Spark re-runs the batch, and every
   event is skipped as a repeat (ON CONFLICT on event_id). The scoreboard minutes are recalculated
   from the stored events, not incremented, so they come out the same.
3. **Between batches (this run).** There is nothing to redo.

## Contributing factors

1. **One process, restarted by a person.** The job has no automatic restart (ADR 0005, restart
   section), so time to recover includes a person reading a mail.
2. **The alert watches freshness, not the process.** This is by design: a dead job during a quiet feed
   harms no one until data waits. The cost is that detection always takes at least 30 s.
3. **The alert is a mail.** It reaches someone only if they are reading mail. In this rehearsal the
   response was scripted (16 s), so a real response will be slower.

## What went well

- The alert fired once, and the recovery mail followed without anyone sending it.
- Runbook 5.1 and 5.2 were enough to decide on the case: the job was not running, the backlog was
  growing, and the last batch was complete. No guessing and no database repair.
- Keeping the checkpoint meant the restart caught up 19 files in 12 s.
- Proof needed no extra tools: reconcile and check_totals both come from the runbook.

## What went less well

- The rehearsal script labelled batch 31 "in flight" in one heading even though it was not.
  It was corrected with a note in the evidence; the recorded output is unchanged.
- The kill landed between batches, so this cold run did not repeat the mid-batch rollback. That case
  rests on the forced drill.

## Actions

| # | Action | Owner | When | Status |
| --- | --- | --- | --- | --- |
| 1 | Send the STALE alert to the on-call phone as well as mail, so detection does not depend on someone reading mail | Data engineer on call, with Nana's operations lead | Before go-live | Open |
| 2 | Revisit the restart decision in ADR 0005 with these numbers: 62 s with a scripted response, plus a real person's reaction time | Data engineer (Abigail) | Before go-live | Open |
| 3 | Repeat the cold drill with someone who did not write runbook.md, timing each step, to test whether the runbook is clear | Data engineer (Abigail), with a reviewer | Next lab session | Open |
| 4 | Mark the misleading heading in the rehearsal evidence | Data engineer (Abigail) | 2026-12-16 | Done |
