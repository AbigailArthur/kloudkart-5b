# ADR 0001: How we write to PostgreSQL, and why raw events and scoreboard counts are duplicate-safe

- Status: accepted, 2026-12-15 (failure evidence added 2026-12-16)
- Author: Abigail Arthur
- Answers: how the job writes to PostgreSQL; how raw events and the
  scoreboard's counts stay duplicate-safe. Late data: see also ADR 0002.

## Context

The feed re-uploads whole files under new names (16,018 rows in the normal
recording), repeats event ids (333 repeats in the originals) and delivers some
events up to 30 hours late (data_findings.md, problems 1, 4 and 5). Nana's
daily purchases must match Finance. The job must survive being killed, losing
its checkpoint, and a change to the scoreboard definition.

## Decision

Spark Structured Streaming reads each landed file as text, cleans it
(`kloudkart/feed.py`) and hands every micro-batch to `foreachBatch`, which
stores it in PostgreSQL in ONE transaction (`kloudkart/sink.py`):

1. insert events with `ON CONFLICT (event_id) DO NOTHING`: exact dedupe against
   all history, first copy in landing order wins;
2. store uncountable lines in `quarantine`, with their reason;
3. recalculate every scoreboard minute that received a new event from the
   stored events (never increment);
4. write one ledger row per file (lines = new events + repeats + quarantined,
   enforced by a CHECK constraint).

Spark's checkpoint holds only which files were read. All counting is derived
from `event`, which keeps every event once.

## Alternatives

| Option | Why not |
| --- | --- |
| Spark windowed count with a watermark | Drops events later than the watermark (124 events 3-30 h late in the normal recording), so daily purchases fall short of Finance. A 30 h watermark keeps 30 h of state per key in the checkpoint; losing the checkpoint loses the counts; a new scoreboard definition means replaying every file. |
| Increment counters in PostgreSQL per batch | `foreachBatch` is at-least-once: a batch re-run after a crash adds its counts twice, unless extra bookkeeping proves each batch ran once. |
| Store events only; compute the scoreboard in a view at read time | Exact and simpler, but every dashboard refresh scans all events; the read cost grows with history. Kept as the fallback if the scoreboard table ever disagrees with `event`. |

## Consequences

- Exactly-once effect on top of at-least-once delivery: re-running a batch, or
  re-reading every file with a new checkpoint, adds nothing.
- A killed job leaves no partial batch: the transaction rolls back and the
  batch runs again.
- A new scoreboard definition is a SQL backfill from `event`, provable by
  reconciliation against it.
- Every event is stored (about 31,000 rows per 400 files): storage grows with
  history.
- Each batch is collected to the driver (50 files, about 4,000 lines). Fine at
  this volume; at 100 times the volume the driver becomes the limit.

## Evidence

`evidence/stream/backfill_normal.csv`: the job, run on the 600 files of the
normal recording, stores 31,292 events and 882 purchases, exactly the profile's
figures (data_findings.md section 4); ledger 47,675 = 31,292 + 16,335 + 48;
scoreboard total equals the event count; the four batches holding only
re-uploaded files add 0 events. 158.5 s for 600 files on 2 CPU / 4 GB,
2-3 s per 50-file batch after start-up.

Later runs prove the same under failure (README stage 3):

- Killed inside an open batch transaction (SIGKILL): nothing was stored, and
  after a restart the same batch ran again; totals match the generator exactly
  (`evidence/drills/drill1_kill_mid_batch.txt`).
- Checkpoint deleted and every file read a second time: 0 new events, and the
  fingerprints of every event id and of the whole scoreboard are unchanged
  (`evidence/checks/checkpoint_loss.txt`).
- Events up to 30 h late: all counted in the minute they happened, 0
  scoreboard mismatches (`evidence/checks/late_data_flash.txt`).

## Cost if wrong

If the feed grows far beyond this volume, the driver-side collect and a single
PostgreSQL instance limit throughput: the fix is writing from the executors
(`foreachPartition` into a staging table) with the same SQL, so the design
survives and only the transport changes. If dedupe on `event_id` alone were
wrong (two real events sharing an id), the second would be lost; the profile
found 107 such ids, all copies of other rows, none a distinct real event.
