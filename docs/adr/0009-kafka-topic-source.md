# ADR 0009: Can the same job read a Kafka topic instead of the folder, and does a re-upload stay exact?

Status: accepted, 2026-12-16. Stage 9, the stretch.

## Context

The stretch swaps the landing folder for a Kafka-API topic. The course provides what is needed:

- A single-node Redpanda broker (compose profile `kafka`, 1 CPU / 1.5 GB) and the topic
  `shopper-events` with 3 partitions.
- The Kafka connector, already in the Spark image.
- A generator that publishes the same feed to the topic: one message per row, with the CSV line as
  the value, the shopper's session as the key, and the name the file would have had in a `batch_file`
  header.

## Decision

Swap only the reader. `feed.read_topic` turns each message into the three columns that
`feed.read_lines` gives for a file:

| Column | From a file | From the topic |
| --- | --- | --- |
| file_name | the file's name | the `batch_file` header (topic and partition if it is missing) |
| landed_at | when the file landed | the message timestamp, when the generator sent it |
| line | one line of the file | the message value |

Everything after the reader is unchanged:
- the cleaning rules
- the dedupe on `event_id`
- one database transaction per micro-batch
- the ledger, with one row per file per batch and lines = new + repeats + quarantined
- the scoreboard

`stream_events.py --kafka` (`.\ops.ps1 start -Kafka`) reads from the first message with its own
checkpoint, `stream_events_kafka`, so the folder job's checkpoint is never touched. The folder stays
the default.

## Why it stays exact

- **Repeats.** A repeat is caught by its `event_id` against everything already stored, whatever the
  source.
- **Order across partitions.** One file's rows are spread over the 3 partitions by session. Copies of
  the same event share a session, so they land in the same partition, where order is kept, and the
  first copy still wins.
- **A file in several batches.** The ledger's key is (query, batch, file), so it simply gets one row
  per batch.
- **A kill or restart.** Spark keeps the topic offsets in its checkpoint, and each batch commits in
  one transaction, so ADR 0001's argument applies unchanged.

## Evidence

From evidence/kafka/kafka_run.txt: Spark 2 CPU / 4 GB, PostgreSQL 16, Redpanda 1 CPU / 1.5 GB, test
data.

- **Live run, 3 minutes.** The broker counted 4,718 messages, and the ledger holds 4,718 lines:
  4,676 new + 38 repeats + 4 quarantined.
- **The same feed.** Regenerated as files from the same seed, it has 4,718 data lines.
- **The re-upload** (`--replay` onto the topic). The generator re-sent 30 of those files, 2,291
  lines: 0 new, 2,289 repeats, 2 quarantined. Stored events were 4,676 before and after.
- **Totals.** 7,009 messages on the broker = 7,009 ledger lines. Events = scoreboard (4,676).
  Purchases 127 = 127. 0 prices are off the catalogue.
- **Freshness**, from message sent to queryable, over 60 files: median 2.30 s, p95 3.20 s, max 8.65 s.
  The folder run took 1.63 s and 2.57 s (latency_report.md). Both are far under the 30 s limit.

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| Rely on Kafka's own exactly-once delivery | It covers the path from broker to job. The duplicates here come from re-uploads before the broker, so the dedupe on `event_id` is needed anyway. |
| Count the ledger by partition and offset instead of by file | It loses the link to the file Nana's team would re-upload and needs a new reconciliation rule. The header gives the file name for free. |
| A second job for the topic | Two copies of the reading rules to keep in step. A flag keeps one job. |
| Send each file to both the folder and the topic | Two sources of truth for the same events. |

## Cost if wrong, and what was not done

- **Not watched on the topic.** The freshness alert, the "waiting" line of `.\ops.ps1 status`, and
  `reconcile` look at files in the folder, so on the topic a stopped job is **not alerted**. Before the
  topic is used for real:
  - Alert on consumer lag: the age of the oldest message the checkpoint has not reached.
  - Reconcile by re-reading the topic from its first message with a separate checkpoint.
- **Not re-drilled on the topic.** The kill mid-batch, the checkpoint loss and the load test rest on
  the folder runs plus the argument above.
- **The re-upload covered half the feed.** The generator's replay re-sent 30 of the 60 files. Every line it sent was a
  repeat or quarantined; the other 30 files were not tested on the topic.
- **Retention.** Recovering from a lost checkpoint, and any reconcile, need the messages still on
  the topic. If the broker deletes messages the job has not read, Spark stops with an error (its
  default, failOnDataLoss) rather than skip them silently.
- **Freshness.** The topic was about 0.7 s slower at the median. The cause was not investigated; it
  stays far inside the limit.
- **Cost.** Redpanda takes 1 CPU and 1.5 GB of the same machine. ADR 0007's verdict holds more
  strongly here: at this volume a queue is one more service to run, so the folder stays the default
  until there is a reason to change.
