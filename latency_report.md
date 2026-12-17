# Latency report: landed to queryable

How long a shopper-event file takes from landing in `landing/live` to being
queryable in PostgreSQL (its batch committed), measured on real runs of the
live feed: normal traffic and the flash sale. Target: 30 seconds.

All runs: Spark container 2 CPU / 4 GB, PostgreSQL 16, Docker Desktop on
Windows, generator cohort_1 writing one file every 3 s, trigger every 2 s.

## Result

| Run (evidence in `evidence/stream/`) | Files | Lines per file | Median | 95th pct | Max | Over 30 s |
| --- | --- | --- | --- | --- | --- | --- |
| Normal, final setup (`live_normal_volume.csv`) | 200 | 78 | 1.63 s | 2.57 s | 15.75 s | 0 |
| Flash sale, final setup (`live_flash.csv`) | 100 | 184 | 1.30 s | 2.31 s | 8.89 s | 0 |

Both runs reconcile exactly with the generator's own count of rows written
(15,639 and 18,442), so no file was fast because it was skipped.

The maximum is always the first file after the job starts: it waits while
Spark plans its first micro-batch. After that the 95th percentile stays under
3 seconds, more than 10 times inside the target.

## How it is measured

- Landed: the file's modification time, set by Windows when the generator
  finishes writing it (the generator writes to a hidden `.partial` name and
  renames, so a file is never read half-written; 2% are copied in place, see
  data_findings.md problem 16).
- Queryable: `ingest_ledger.committed_at`, written inside the same transaction
  as the file's events, so the file is visible to queries exactly then.
- Per file: `committed_at - landed_at`, from the ledger; every file is measured.
- The two clocks differ: Windows ran 0.4 to 0.6 s behind the database
  (`run: host clock minus database clock`), so every figure above is about
  half a second longer than the true delay. The error is on the safe side.

## Where the time goes

Spark's own breakdown of each trigger (progress listener in
`jobs/stream_events.py`), median per quarter of the run after start-up, in ms:

| Step | What it is | Normal (q2-q4) | Flash sale (q2-q4) |
| --- | --- | --- | --- |
| latestOffset | find new files, record them in the checkpoint | 77-89 | 47-51 |
| getBatch, queryPlanning | build the micro-batch | 71-89 | 41-45 |
| addBatch | clean the lines, one database transaction | 257-300 | 158-167 |
| walCommit, commitOffsets | checkpoint writes | 85-99 | 46-49 |
| whole trigger | | 516-584 | 303-315 |

A file's delay is therefore the wait for the next trigger (0 to 2 s, 1 s on
average) plus one trigger (about 0.3 to 0.6 s): 1.3 to 1.6 s, which is what
the medians show. Heavier files (flash sale, 2.4 times the rows) did not make
the trigger slower; the run-to-run difference between the two days is within
normal variation and is not attributed to load.

## What it took to get here

| Setup (`evidence/stream/`) | Median | 95th pct | Trend through the run |
| --- | --- | --- | --- |
| Landing and checkpoint folders shared from Windows (`live_normal.csv`) | 3.12 s | 5.71 s | listing 100 files already took 3.2 s per trigger |
| Read files archived, checkpoint still shared (`live_normal_archived.csv`) | 3.69 s | 13.83 s | "what is new" step grew from 0.4 s to 5.8 s (`trigger_breakdown.csv`) |
| Archived, checkpoint on a Docker volume (`live_normal_volume.csv`) | 1.63 s | 2.57 s | flat (`trigger_breakdown_volume.csv`) |

Folders shared from Windows list about 80 times slower than the container's
own disk, and Spark lists both the landing folder and its checkpoint log on
every trigger. Without the two fixes the delay grows with every file and,
projected from the measured growth, would pass 30 s within about an hour. ADR 0004 records the decision.

## What would change it

- Trigger interval: the main term. 2 s gives a median under 2 s; 10 s would
  give about 5 to 6 s (estimate: 5 s average wait plus one trigger) at less CPU.
- Start-up: about 9 to 18 s for the first batch after every start; a running
  job does not pay it. A restart is therefore visible, but stays inside 30 s.
- Volume: in the load test (ADR 0007) the 95th percentile stayed under 30 s up to 780
  events/s (8.49 s), 30 times this feed; at 1,300 events/s the pipeline fell behind.
- Source: reading the same feed from a Kafka-API topic instead of the folder gave a median of
  2.30 s and a 95th percentile of 3.20 s (ADR 0009).
- Freshness is watched continuously by `ops.ps1 monitor` (ADR 0005), which
  mails when the oldest waiting file passes 30 s.
