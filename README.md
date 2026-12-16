# Live Shopper Activity at Kloud Kart (Module 5B)

A Spark Structured Streaming job that reads the shopper-event feed as it lands,
writes every event exactly once to PostgreSQL, and keeps a per-category
scoreboard that Nana's analyst can query. Measured freshness: 1.6 s median and
2.6 s at the 95th percentile from a file landing to its events being queryable,
with an alert when it passes 30 s (`latency_report.md`, ADR 0005).

## How the work is organised

| Stage | What it produces | Done when |
|---|---|---|
| 0. Setup | Containers up, `.env` with generated passwords, this repo | Every service healthy, nothing secret tracked |
| 1. Diagnose the feed | `data_findings.md`, profiling evidence | Every row of a recorded feed reconciles: read = kept + duplicate + quarantined |
| 2. Pipeline | `jobs/`: the streaming job, its SQL, the scoreboard | Runs end to end from the feed and `.env` alone |
| 3. Prove it | Re-upload, kill and late-data tests; `checks/` | Raw events and scoreboard both exact against the feed |
| 4. Freshness | `latency_report.md` | Landed-to-queryable measured on a real run, normal and flash sale |
| 5. Alert | Freshness alert to the mail catcher | Shown firing and clearing, without repeating every minute |
| 6. Load test | `loadtest/`, ADR "Is Spark justified at this volume?" | Rate asked, rate achieved and latency per step, past 3x and a flash sale |
| 7. Drills | `runbook.md`, `postmortem.md` | Both drills rehearsed; runbook followed cold |
| 8. Improvement and memo | ADR 0008 (`.\ops.ps1 carts`), `memo_to_nana.md` | One page, no tool names, a plain yes or no on re-upload risk |
| 9. Stretch | Queue swap and its ADR | Same job on the topic, re-upload still exact |

Quality gates applied at every stage: every number has its evidence file and
states the CPU and memory it was measured on; every count reconciles; every
judgement call is an ADR with the alternatives and the cost if wrong; no
password anywhere but `.env`; one commit per stage after a password check
(the password from `.env` is searched for in every staged file, never printed).

## Results at a glance

All measured with the Spark container at 2 CPU / 4 GB and PostgreSQL 16, on test data.

| Question | Result | Evidence |
|---|---|---|
| Does the feed reconcile? | Normal recording: 48,264 lines, 31,292 events and 882 purchases kept; 0 mismatches against the generator | `data_findings.md`, `evidence/feed/` |
| Is a re-upload exact? | Yes: a recorded day loads to exactly 31,292 events and 882 purchases; re-reading every file of a live run adds 0 | `evidence/stream/backfill_normal.csv`, `evidence/drills/drill1_rehearsal.txt` |
| Killed mid-batch? | The batch rolls back (0 rows stored) and re-runs after the restart | `evidence/drills/drill1_kill_mid_batch.txt` |
| Checkpoint lost? | Restart re-reads everything; every count unchanged | `evidence/checks/checkpoint_loss.txt` |
| Late data? | 664 late events counted in the minute they happened, 0 mismatches; a 10-minute watermark would have dropped 455 events (12 purchases) | `evidence/checks/late_data_flash.txt`, ADR 0002 |
| How fresh? | Normal: median 1.63 s, p95 2.57 s. Flash sale: median 1.30 s, p95 2.31 s | `latency_report.md` |
| Does the alert work? | STALE mail at 33 s, RECOVERED 26 s after the restart, no mail while the feed is quiet | `evidence/ops/alert_test.txt` |
| How much can it take? | Keeps up to 780 events/s; falls behind at 1,300; freshness breaks at 1,800. Nana's peak is about 21 | `loadtest/results/load_test.csv`, ADR 0007 |
| Drill 1 (job killed, cold) | Detected in 35 s, fresh again 62 s after the kill, 0 lost, 0 counted twice | `postmortem.md` |
| Drill 2 (scoreboard change) | New scoreboard built alongside the old one and switched over: 123 keys, 0 mismatches | `evidence/drills/drill2_scoreboard_change.txt`, ADR 0006 |
| Cart-to-purchase signal | Counts match the raw events in all 4 categories; LOW fires when purchases stop | `evidence/checks/cart_signal.txt`, ADR 0008 |
| Same job on a topic (stretch) | Live: 4,718 messages, all reconciled; freshness median 2.30 s, p95 3.20 s. Re-upload of 30 files (2,291 lines) onto the topic: 0 new events | `evidence/kafka/kafka_run.txt`, ADR 0009 |

## Running it

Windows PowerShell 5.1, Docker Desktop, and Python 3 on the host for the feed generator.

1. Settings: `copy .env.example .env`, then set `POSTGRES_PASSWORD` and `PGPASSWORD`
   to one new password. `.env` is ignored by Git and is the only place a password lives.
2. Containers: `docker compose up -d --build`. For the alert's mail catcher:
   `docker compose --profile alerts up -d mailpit` (inbox at http://localhost:8025).
3. Once per machine: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.
4. Start the job: `.\ops.ps1 start`. It loads `jobs/sql/schema.sql` and the product
   catalogue at every start. The same job directly, in the foreground:

       docker compose exec -e PYTHONPATH=/opt/kloudkart/jobs spark spark-submit /opt/kloudkart/jobs/stream_events.py

5. Feed it: `python event_generator.py --cohort cohort_1 --out landing\live --minutes 10 --interval 3`
   (add `--flash-sale` for a flash sale).
6. Watch it:
   - `.\ops.ps1 status`: whether the job runs, the last commit, files waiting, today's totals.
   - `.\ops.ps1 monitor`: the freshness alert.
   - `.\ops.ps1 carts`: the cart-to-purchase signal.
7. Prove it:
   - `.\ops.ps1 reconcile` re-reads every landed file and reports anything that was missing.
   - Each file in `checks/` runs the same way, for example:

         Get-Content checks\check_totals.sql -Raw | docker compose exec -T db sh -c 'psql -q -U $POSTGRES_USER -d ${POSTGRES_DB:-$POSTGRES_USER}'

8. Stop: `.\ops.ps1 stop`. A batch in flight rolls back; nothing is half-stored.

Stretch, the same job on a Kafka topic (ADR 0009):

1. Once: `pip install kafka-python==3.0.11`.
2. `.\ops.ps1 stop`, then `.\ops.ps1 start -Kafka`. This also starts Redpanda. Then, once:
   `docker compose exec redpanda rpk topic create shopper-events -p 3`.
3. Feed it:
   `python event_generator.py --cohort cohort_1 --sink kafka --bootstrap localhost:19092 --topic shopper-events`.

The freshness alert and `reconcile` watch the folder only (ADR 0009).

If something goes wrong, follow `runbook.md`. Never run `loadtest\run_load.ps1`
or the drills against Nana's real data: they empty the tables.

## Repository layout

| Path | What is there |
|---|---|
| `jobs/` | `stream_events.py` (the streaming job), `kloudkart/` (settings, feed, sink), `sql/` (schema, catalogue, scoreboard v2 backfill), `profile_feed.py` (stage 1) |
| `checks/` | `check_totals.sql`, `late_data.sql`, `scoreboard_v2.sql`, `cart_signal.sql` |
| `docs/adr/` | The 9 decisions listed below |
| `evidence/` | Output of every run quoted anywhere: `feed/`, `stream/`, `ops/`, `drills/`, `checks/` |
| `loadtest/` | `run_load.ps1` and `results/` |
| `ops.ps1` | start (`-Kafka` for the topic), stop, status, monitor, reconcile, carts |
| `spark/` | The Spark container image |
| `event_generator.py` | The course's feed generator |
| Top level | `data_findings.md`, `latency_report.md`, `runbook.md`, `postmortem.md`, `memo_to_nana.md` |

## Progress

Updated at the end of every stage. Commits before this table were labelled by
the order the work was done, not by the stages above; this is the mapping.

| Stage | Status | Commits | Where to look |
|---|---|---|---|
| 0. Setup | done | 92b9954 | `docker-compose.yml`, `docker-compose.override.yml` (checkpoint volume, ADR 0004) |
| 1. Diagnose the feed | done | ea8860b | `data_findings.md`, `evidence/feed/` |
| 2. Pipeline | done | f2753a4 | `jobs/`, ADRs 0001-0003 |
| 3. Prove it | done | f2753a4, 910cf53, b08f6c6 | re-upload: `evidence/stream/backfill_normal.csv`; kill: `evidence/drills/drill1_kill_mid_batch.txt`; late data: `checks/late_data.sql`; totals: `checks/check_totals.sql` |
| 4. Freshness | done | aa17b63 (labelled "Stage 3"), d415768 | `latency_report.md`, ADR 0004, `evidence/stream/` |
| 5. Alert | done | 6322094 (labelled "Stage 4") | `ops.ps1 monitor`, ADR 0005, `evidence/ops/alert_test.txt` |
| 6. Load test | done | 5bc4ba0, 71a6ce1 | `loadtest/results/load_test.csv`, ADR 0007 |
| 7. Drills | done (a cold run by a second person is post-mortem action 3) | 910cf53 (labelled "Stage 5"), 335707c | `runbook.md`, `postmortem.md`, `evidence/drills/`, `checks/scoreboard_v2.sql`, ADRs 0005-0006 |
| 8. Improvement and memo | done | 52ec6b7, 67be914 | ADR 0008, `checks/cart_signal.sql`, `evidence/checks/cart_signal.txt`, `memo_to_nana.md` |
| 9. Stretch | done | the stage 9 commit | ADR 0009, `evidence/kafka/kafka_run.txt`, `jobs/kloudkart/feed.py` (`read_topic`) |

## Decisions (ADRs)

Each decision in `docs/adr/` answers one question, with the alternatives
considered, the evidence and the cost if wrong.

| ADR | The question it answers |
|---|---|
| [0001](docs/adr/0001-transactional-sink.md) | How does the job write to PostgreSQL, and why are raw events and scoreboard counts duplicate-safe? |
| [0002](docs/adr/0002-late-data-and-day-finality.md) | How is late data counted, and when is a day's purchase count final? |
| [0003](docs/adr/0003-category-from-product-reference.md) | Which category does an event belong to when the feed's label is wrong? |
| [0004](docs/adr/0004-keep-listings-small.md) | How does freshness stay flat as files pile up on a Windows machine? |
| [0005](docs/adr/0005-freshness-alert.md) | When does the freshness alert fire, who acts on it, and who restarts the job? |
| [0006](docs/adr/0006-scoreboard-v2-switch-over.md) | How is a change to the scoreboard shipped without counting anything twice? |
| [0007](docs/adr/0007-is-spark-justified.md) | Is Spark justified at this volume? |
| [0008](docs/adr/0008-cart-signal.md) | How should the live cart-to-purchase signal be computed, and when should it say LOW? |
| [0009](docs/adr/0009-kafka-topic-source.md) | Can the same job read a Kafka topic instead of the folder, and does a re-upload stay exact? |
