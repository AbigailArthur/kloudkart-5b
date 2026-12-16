# Live Shopper Activity at Kloud Kart (Module 5B)

A Spark Structured Streaming job that reads the shopper-event feed as it lands,
writes every event exactly once to PostgreSQL, and keeps a per-category
scoreboard that Nana's analyst can query, fresh within 30 seconds.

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
password anywhere but `.env`; one commit per stage after a token check.

## Running it

    copy .env.example .env      # then set the two passwords (stage 0 does this)
    docker compose up -d --build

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
| 7. Drills | done (a cold run by a second person is post-mortem action 3) | 910cf53 (labelled "Stage 5"), and the stage 7 commit | `runbook.md`, `postmortem.md`, `evidence/drills/`, `checks/scoreboard_v2.sql`, ADRs 0005-0006 |
| 8. Improvement and memo | improvement done; memo to write | the stage 8 commit | ADR 0008, `checks/cart_signal.sql`, `evidence/checks/cart_signal.txt` |
| 9. Stretch | to do | | |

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
