# ADR 0007: Is Spark justified at this volume?

- Status: accepted, 2026-12-16
- Author: Abigail Arthur
- Evidence: `loadtest/results/load_test.csv` (one row per step, with the CPU and
  memory it ran on), `loadtest/run_load.ps1` (repeatable), `latency_report.md`.

## The question

Nana has heard that Spark is for "big data" and asks whether Kloud Kart has any.
A developer proposed polling the folder every minute instead. The answer below
comes from measurements on the provided Spark container: 2 CPUs, 4 GB.

## How much data there is

| Volume | Events per second | Source |
| --- | --- | --- |
| The simulated feed, normal day | 26 | measured: 15,639 rows in 600 s (`evidence/stream/live_normal_volume.csv`) |
| Kloud Kart today, daily average | about 1.6 | brief: 4,000 orders a day; purchases are 2.9% of events (443 of 15,440 in the same run), so about 139,000 events a day, assuming one order is one purchase event |
| Today, flash-sale peak | about 21 | brief: a flash sale adds a normal day's traffic within two hours (139,000 / 7,200 s + the 1.6 base) |
| Tripled, flash-sale peak | about 58 | three times the above |

The simulated feed is already above today's flash-sale peak, so every test below
is conservative. Even the highest real figure is a few dozen events per second:
by any usual measure this is small data.

## What the pipeline sustained

Each step ran for 3 minutes on a clean pipeline and was reconciled against the
generator's own count; every step reconciled exactly, including the ones that
fell behind.

| Step | Asked | Generator delivered | Pipeline absorbed | Share | Freshness median / 95th pct | Spark CPU avg (of 200%) / memory peak | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1x | 26 | 26 | 26 | 100% | 1.19 / 2.18 s | 26% / 1,386 MiB | sustained |
| 3x | 78 | 78 | 78 | 100% | 1.47 / 2.34 s | 49% / 1,319 MiB | sustained |
| flash on 3x | 156 | 156 | 156 | 100% | 1.32 / 2.29 s | 47% / 1,430 MiB | sustained |
| 10x | 260 | 260 | 259 | 99.6% | 1.59 / 4.02 s | 77% / 1,027 MiB | sustained |
| 30x | 780 | 780 | 774 | 99.2% | 2.52 / 8.49 s | 96% / 1,063 MiB | sustained |
| 50x | 1,300 | 1,300 | 1,175 | 90.4% | 18.77 / 21.17 s | 127% / 1,064 MiB | falling behind |
| 70x | 1,800 | 1,800 | 1,108 | 61.6% | 68.06 / 110.06 s | 111% / 1,335 MiB | freshness broke |
| 100x | 2,600 | 2,600 | 1,086 | 41.8% | 142.69 / 241.38 s | 106% / 1,438 MiB | freshness broke |

"Falling behind": at 1,300 events/s the 3-minute run stayed under 30 s, but the
pipeline absorbed 10% less than arrived and the delay grew through the run
(median 17.9 s in the first half, 19.4 s in the second); over a two-hour sale it
would break. The CSV keeps the script's original verdict for that row ("ok");
this ADR applies the stricter rule now in `run_load.ps1`.

So the limit is the pipeline, not the generator (it always delivered what was
asked) and not PostgreSQL (11 to 23% CPU at the top steps): this setup sustains
about 1,100 events/s, at Spark's 50-file batch cap (about 4,000 rows a batch,
about 3 s each). That is 42 times the simulated feed, about 19 times the tripled
flash-sale peak and about 50 times today's peak.

## What a simpler design would need

All counting already happens in PostgreSQL, in one transaction per batch
(`kloudkart/sink.py`, ADR 0001), and the ledger already records which files
have been read. Spark does three things here: it notices new files, parses and
cleans them (`kloudkart/feed.py`), and records its progress in a checkpoint.

A simpler design keeps the database half unchanged and replaces Spark with one
small Python process that, every 2 to 5 seconds, lists `landing/live`, skips
files already in the ledger, applies the same cleaning rules in plain Python and
calls the same `write_batch`.

- Today and at tripling (up to about 58 events/s) it would handle at most a few
  files a second of a few hundred rows each. It would need a fraction of one CPU
  core and tens of MB of memory, against Spark's 1.0 to 1.4 GB and a quarter of
  a core even at 1x (table above). These figures for the simpler design are
  estimates: it was not built or measured.
- It would not need the fixes of ADR 0004: it would read the ledger, not list a
  growing checkpoint.
- What it would cost: rewriting the cleaning rules (about 150 lines, now Spark
  expressions) and owning what Spark gives for free, chiefly the start-up
  sequence that re-runs an unfinished batch and the per-batch metrics.

Polling only once a minute, as proposed, fails the bar on its own: a file
waits on average 30 s and up to 60 s before it is even seen, so about half the
files would be older than 30 s before any processing.

## What Spark buys and costs here

Buys:

- Built and proven: every bar met with about 19 times headroom over the tripled
  peak; killed mid-batch, checkpoint lost, late and re-sent data all reconciled
  (ADRs 0001, 0002, 0006).
- Growth without redesign: more cores raise the ceiling; reading a queue instead
  of the folder changes the source, not the rest (the stretch tests this).
- Progress metrics per batch (`latency_report.md`) at no extra work.

Costs:

- 1.0 to 1.4 GB of memory, and about a quarter of a CPU core on the normal
  feed (26% at 1x); 9 to 18 s to start.
- Operational surprises specific to Spark: the shared-folder listings of
  ADR 0004 had to be found and fixed.
- No money: it runs on the existing machine, which Nana wants to keep.

## Where the answer flips

- Below about 1,000 events/s sustained, one machine is enough either way, and
  volume alone does not justify Spark. Kloud Kart's tripled peak (about 58) is
  well below that.
- Above about 1,100 events/s on these 2 CPUs this setup falls behind. Beyond
  that, the choice is more cores for Spark (the same job, its natural strength)
  or a hand-built parallel reader; Spark becomes the cheaper path from there.
- Raising the 50-file batch cap may raise the ceiling on the same hardware; it
  was not tested.

## Verdict

Kloud Kart does not have big data: at today's volume and at tripling, nothing
in these numbers requires Spark, and a single small process would do the same
job with far less memory. We keep Spark for this trial because it is already
built, meets every requirement with about 19 times headroom, costs nothing but
memory on the existing machine, and keeps the move to a queue a small change.
We would not buy hardware or licences for it. Revisit if sustained volume
approaches about 500 events/s (half the measured ceiling), or if the machine's
memory is needed elsewhere: the swap to the simpler design replaces only the
reader, because the counting lives in the database.

## Cost if wrong

If volume grows faster than expected, the measured ceiling (about 1,100
events/s, 19 times the tripled peak) leaves time to add cores before freshness
suffers. If Spark is judged too heavy after all, the simpler reader can replace
it without touching the tables, the sink or the scoreboard.
