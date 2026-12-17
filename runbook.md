# Runbook: live shopper activity

For whoever is on call. You do not need to know the code. Every command runs in
Windows PowerShell from the project folder (the folder that holds this file), for example:

    cd C:\path\to\kloudkart-5b

## 1. What is running

| Part | What it does | Where |
| --- | --- | --- |
| The feed | The web team's system drops CSV files of shopper events into `landing\live` every few seconds | `landing\live` |
| The streaming job | Reads each new file, cleans it, stores it in the database in one transaction, then moves the file to `landing\archive` | Spark container; log in `checkpoints\stream_events.log` |
| The database | `event` (every event once), `minute_activity` (the scoreboard), `ingest_ledger` (one row per file read), `quarantine` (unusable lines) | PostgreSQL container |
| The monitor | Mails the team when data is more than 30 s behind | `.\ops.ps1 monitor`, inbox at http://localhost:8025 |

Passwords live only in `.env`. Never type one into a command, a file or a chat.

## 2. Everyday commands

| Command | What it does | Healthy output |
| --- | --- | --- |
| `.\ops.ps1 status` | Is the job running, is anything waiting, when did it last store data | `job : running`, `waiting : nothing` (or files a few seconds old) |
| `.\ops.ps1 start` | Starts the job if it is not running (about 20 s) | `started` or `already running` |
| `.\ops.ps1 stop` | Stops the job; a batch in flight is rolled back, nothing half-stored | `stopped` |
| `.\ops.ps1 monitor` | Watches freshness and mails alerts; leave it running in its own window | one line every 5 s |
| `.\ops.ps1 reconcile` | Reads every landed file again and stores anything missing | `... 0 events were missing ...` |

If PowerShell says running scripts is disabled, run once:
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.

If the containers are not up (after a reboot): `docker compose --profile alerts up -d`,
then `.\ops.ps1 start`, then start the monitor.

## 3. Healthy or stuck?

Run `.\ops.ps1 status`.

| You see | It means | Do |
| --- | --- | --- |
| `job : running`, `waiting : nothing`, last commit a few seconds ago | Healthy, feed active | Nothing |
| `job : running`, `waiting : nothing`, last commit minutes ago | Healthy, feed quiet (no new files). A quiet feed is not a fault | Nothing |
| `job : running`, waiting files, oldest under 30 s | Healthy, catching up | Check again in a minute |
| `job : running`, waiting files, oldest over 30 s and growing | Stuck or overloaded | Section 4, case B |
| `job : NOT running` | Stopped or crashed | Section 4, case A |

The `last batch` line shows Spark's own timing for the last batch in
milliseconds. `triggerExecution` is normally under 1,000; several seconds means
it is overloaded (section 4, case B).

## 4. The freshness alert fired

The mail says how far behind the data is, how many files are waiting and
whether the job is running. Nothing is lost while data is late: waiting files
are counted as soon as the job catches up, and nothing is counted twice.

First, tell Nana's analyst: "the dashboard is behind, not wrong; we are on it".

### Case A: the job is NOT running

1. `.\ops.ps1 start` (wait for `started`).
2. `.\ops.ps1 status` after a minute: `waiting : nothing`. A RECOVERED mail follows.
3. If it does not start, read the end of the log:
   `Get-Content checkpoints\stream_events.log -Tail 30`. Common causes:
   - "Connection refused" or "could not connect": the database is down.
     `docker compose up -d db`, then start again.
   - The containers are down: `docker compose --profile alerts up -d`, then start.
4. Then run section 6 to prove nothing was lost.

### Case B: the job is running but files keep waiting

1. Look at the `last batch` line in `.\ops.ps1 status`, and at
   `Get-Content checkpoints\stream_events.log -Tail 30`.
2. Many `falling behind` warnings with large batches: more data is arriving than
   this machine absorbs (about 1,100 events per second, see
   `docs/adr/0007-is-spark-justified.md`). It catches up when the burst ends.
   Tell Nana's analyst how far behind it is.
3. An error repeating in the log: stop and start the job
   (`.\ops.ps1 stop`, `.\ops.ps1 start`). A batch that failed is retried from
   the start; it cannot be stored twice.
4. If it is still stuck after a restart, escalate to the pipeline owner with
   the last 50 lines of the log.

## 5. Drill 1: the job died in the middle of a batch

What happened to the batch in flight: the job writes each batch in ONE database
transaction. If it dies before the commit, the database rolls the whole batch
back: none of its events, ledger rows or scoreboard changes exist. Spark's
checkpoint still lists that batch as started but not finished, so on restart it
runs exactly that batch again. Nothing is lost and nothing is counted twice.

1. `.\ops.ps1 status`: confirms `job : NOT running`.
2. Optional, to show the rollback: list what was stored for the newest batch.
   It is either fully there or not at all:

        'SELECT batch_id, count(*) AS files, sum(data_lines) AS lines, max(committed_at) FROM ingest_ledger GROUP BY batch_id ORDER BY batch_id DESC LIMIT 3;' | docker compose exec -T db sh -c 'psql -q -U $POSTGRES_USER -d ${POSTGRES_DB:-$POSTGRES_USER}'

3. `.\ops.ps1 start`. Do NOT delete the checkpoint: it is how the job knows
   which batch to finish.
4. Wait until `.\ops.ps1 status` shows `waiting : nothing`.
5. Prove the numbers are exactly right (section 6).

## 6. Prove nothing was lost and nothing was counted twice

1. Nothing lost: `.\ops.ps1 reconcile` reads every file that ever landed and
   must report `0 events were missing`. If it reports more, those events were
   missing and are now stored; write down the number for the incident report.
2. Nothing counted twice, raw events and scoreboard:

        Get-Content checks\check_totals.sql -Raw | docker compose exec -T db sh -c 'psql -q --csv -U $POSTGRES_USER -d ${POSTGRES_DB:-$POSTGRES_USER}'

   Check that:
   - `ledger: data lines` = `ledger: new events` + `ledger: repeats` + `ledger: quarantined`
     (for one query run; after a checkpoint loss see the note in the file);
   - `scoreboard: events` = `event: rows`, and `scoreboard: purchases` = `event: purchases`;
   - `event: ... of which not the catalogue price` = 0.

   An event cannot be stored twice: `event_id` is the table's primary key.
3. Save the output in `evidence\` with the date in the file name.

## 7. Drill 2: a change to how the scoreboard is aggregated

Example: "count per 5 minutes", "add distinct shoppers", "split by device".

Why this is safe here: the job's checkpoint records only which files were read.
It holds no counts, so no change to the scoreboard can break it. Every event is
stored once in `event`, so any new scoreboard can be rebuilt from history.

1. Write the new scoreboard as a table plus ONE function that rebuilds given
   minutes from `event`, appended to `jobs\sql\schema.sql`. Copy the pattern of
   `minute_activity_v2` and `refresh_minute_activity_v2` (ADR 0006), including
   its `pg_advisory_xact_lock` line.
2. In `jobs\kloudkart\sink.py`, call the new function next to the existing
   `refresh_minute_activity_v2` call, with the same minutes.
3. Deploy: `.\ops.ps1 stop`, then `.\ops.ps1 start`. The job applies
   `schema.sql` at every start, so the new table and function now exist.
   Files that land meanwhile wait and are processed after the start.
4. Backfill today's history while the job runs, with the same function: copy
   `jobs\sql\backfill_minute_activity_v2.sql`, change the function name, and
   run it:

        Get-Content jobs\sql\<your_backfill>.sql -Raw | docker compose exec -T db sh -c 'psql -q -U $POSTGRES_USER -d ${POSTGRES_DB:-$POSTGRES_USER}'

   Order and overlap with live batches do not matter: every call rebuilds whole
   minutes, and the lock makes the two take turns.
5. Prove the switch-over: copy `checks\scoreboard_v2.sql` for the new table
   (it compares every minute with a count written directly against `event`,
   and the measures shared with the old scoreboard) and run it like the
   backfill. Both comparisons must show 0 mismatches. Save the output in
   `evidence\`.
6. Leave the old scoreboard running until its readers have moved.

The old checkpoint stays as it is. Do not delete it for this change.

## 8. When is it safe to delete the checkpoint?

The checkpoint is Spark's note of which files it has read. It lives in a Docker
volume (`docker compose exec spark ls /opt/kloudkart/state`).

- Safe for correctness, always: without it the job reads the files still in
  `landing\live` again, and every event already stored is skipped. Cost: a
  re-read, not a wrong number (shown in `evidence\checks\checkpoint_loss.txt`).
- Needed: only if Spark refuses to start because the checkpoint itself is
  damaged (errors naming `/opt/kloudkart/state` in the log).
- Not needed, so do not: after a crash (Drill 1: the checkpoint is how the job
  finishes the batch it was writing) or for a scoreboard change (Drill 2).
- Not safe: together with the database tables or `landing\archive`. The
  checkpoint is not a backup; the tables and the archive are the data.
- How: `.\ops.ps1 stop`, then
  `docker compose exec -T spark rm -rf /opt/kloudkart/state/stream_events`,
  then `.\ops.ps1 start`, then `.\ops.ps1 reconcile`.
- Never delete `landing\archive` or the database tables to "start clean": they
  are the only copy of the data. The tests in `loadtest\` empty the tables on
  purpose and must never run against Nana's real data.

## 9. Escalation

Escalate to the pipeline owner when a restart does not help, when reconcile
reports missing events, or when `check_totals.sql` shows a mismatch. Bring the
last 50 lines of `checkpoints\stream_events.log`, the output of
`.\ops.ps1 status`, and the alert mail.

## 10. Only if the job reads the Kafka topic instead of the folder

The normal setup reads the folder. Topic mode (ADR 0009) is started with
`.\ops.ps1 start -Kafka`, and `.\ops.ps1 status` then shows `reading topic shopper-events`
in the job log.

- The freshness alert, the `waiting` line of `.\ops.ps1 status` and `.\ops.ps1 reconcile`
  watch the folder only. In topic mode, check the `last commit` line of `.\ops.ps1 status`:
  while the feed is active it must be seconds old.
- Job not running: `.\ops.ps1 start -Kafka`. It continues from its checkpoint
  (`/opt/kloudkart/state/stream_events_kafka`); as in section 5, do not delete it.
- Checkpoint damaged: stop, delete `/opt/kloudkart/state/stream_events_kafka` (not the folder
  job's checkpoint), start with `-Kafka`. The job re-reads every message still on the topic and
  skips everything already stored.
- The topic keeps messages for 7 days. If the job was down longer, escalate (section 9): the
  missing messages must be re-sent from the source files.
- Prove the numbers with section 6, step 2 (`check_totals.sql`).
