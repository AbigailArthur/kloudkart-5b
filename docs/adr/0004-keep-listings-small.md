# ADR 0004: Archive read files, and keep Spark's checkpoint on a Docker volume

- Status: accepted, 2026-12-15
- Author: Abigail Arthur

## Context

The landing and checkpoint folders are shared from Windows into the Spark
container (Docker Desktop bind mounts). Listing a folder there is slow:
148 checkpoint entries took 470 ms there against 6 ms on the container's own
disk, about 80 times slower. Spark lists the landing folder on every trigger,
and lists the checkpoint's file log (`sources/0`, one entry per batch plus a
checksum file) while recording each batch. Both folders grow for as long as
the job runs, so the time to notice a new file grows with them, and the 30 s
freshness target would eventually break.

## Decision

1. Once a file's batch is committed, Spark moves it to `landing/archive`
   (`cleanSource=archive`), so the landing folder holds only unread files.
   Tests and backfills (`--once`) never move files.
2. Spark's checkpoint lives on a Docker volume (`spark_state`), set in
   `docker-compose.override.yml`; the provided `docker-compose.yml` is
   unchanged. The job's log stays in `checkpoints/`, readable from Windows.

## Evidence

Three live runs of the same feed (cohort_1, one file every 3 s, 2 CPU / 4 GB):

| Run | Evidence | Median / 95th pct / max (s) | Over 2 s triggers | Spark's "what is new" step, q1 -> q4 median |
| --- | --- | --- | --- | --- |
| Shared folders, no archive, 100 files | `evidence/stream/live_normal.csv` | 3.12 / 5.71 / 17.60 | listing 100 files took 3.2 s | not measured |
| Archive, checkpoint shared, 200 files | `live_normal_archived.csv`, `trigger_breakdown.csv` | 3.69 / 13.83 / 17.29 | 76 | 431 -> 5,772 ms |
| Archive, checkpoint on a volume, 200 files | `live_normal_volume.csv`, `trigger_breakdown_volume.csv` | 1.63 / 2.57 / 15.75 | 3 | 86 -> 89 ms |

The second row's breakdown comes from a repeat of the same run with Spark's
progress listener added (`trigger_breakdown.csv`). In the last run every part of the trigger stays flat from the first quarter of
the run to the last; checkpoint writes fall from about 350 ms to about 50 ms.
The maximum (15.75 s) is the first file, waiting while Spark plans its first
batch. All three runs reconcile exactly with the generator's own count.

## Alternatives

| Option | Why not |
| --- | --- |
| Leave both folders shared | Freshness degrades as the folders grow; measured above. |
| Archive only | Fixes the landing folder; the checkpoint log still grows and freshness still degrades (second run). |
| `maxFileAge` / `latestFirst` options | Spark still lists every file to apply them. |
| Landing folder on a Docker volume too | The generator runs on Windows and must write there; archiving already keeps it small. |
| Checkpoint inside the container without a volume | Fast, but lost when the container is recreated; safe (ADR 0001) yet a needless full re-read. |

## Consequences

- Read files are kept, not deleted: `landing/archive` holds every file for
  audits and for the reconcile command; the freshness monitor counts
  `landing/live` plus `landing/archive` as landed.
- The checkpoint is no longer visible in the project folder; inspect or reset
  it with `docker compose exec spark` (the ops script will do this).
- `docker compose down -v` deletes the volume and so the checkpoint: safe, the
  job re-reads only files still in `landing/live` and stores nothing twice.

## Cost if wrong

If moving a file failed after its batch committed, the file would stay in
`landing/live`; it is already in the ledger, so re-reading it adds nothing.
If the volume were lost, see above: no wrong number, only a short re-read.
