"""Live shopper activity: stream every feed file that lands into PostgreSQL.

    spark-submit /opt/kloudkart/jobs/stream_events.py [--source DIR] [--checkpoint DIR]
        [--archive DIR] [--max-files 50] [--trigger-seconds 2] [--once]
        [--kafka [--topic shopper-events]]

Each micro-batch is cleaned by the rules in kloudkart.feed (data_findings.md)
and stored by kloudkart.sink in one transaction. Spark keeps no counting
state: its checkpoint only records which files have been read. Killing the job
mid-batch is safe (the batch rolls back and runs again); deleting the
checkpoint is safe too (every file is read again, every event is already
stored, nothing is counted twice).

A file whose batch is committed is moved to --archive (default
landing/archive), so each trigger lists only new files (ADR 0004).

--once reads what is in the folder now and stops (tests and backfills); it
never moves files.

--kafka reads the topic (KAFKA_BOOTSTRAP, default redpanda:9092) instead of
the folder, from its first message, with its own checkpoint
(stream_events_kafka). Each message becomes a line with the file name it would
have had, so cleaning, the sink and the ledger are the same (ADR 0009).
"""

from __future__ import annotations

import argparse
import json
import os
import time

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from kloudkart import feed, settings, sink

UTC_TEXT = "yyyy-MM-dd HH:mm:ss.SSSSSSXXX"     # session time zone is UTC: ends in Z


class ProgressLog(StreamingQueryListener):
    """One JSON line per batch with data: where Spark's time went (durationMs:
    latestOffset = listing, walCommit/commitOffsets = checkpoint writes,
    addBatch = cleaning + our sink)."""

    def onQueryStarted(self, event): pass

    def onQueryProgress(self, event):
        p = event.progress
        if p.numInputRows:
            print(json.dumps({"progress": p.batchId, "rows": p.numInputRows, "ms": p.durationMs}), flush=True)

    def onQueryIdle(self, event): pass

    def onQueryTerminated(self, event): pass


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default=os.path.join(settings.LANDING_DIR, "live"))
    parser.add_argument("--checkpoint")
    parser.add_argument("--archive", default=os.path.join(settings.LANDING_DIR, "archive"))
    parser.add_argument("--max-files", type=int, default=50)
    parser.add_argument("--trigger-seconds", type=int, default=2)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--kafka", action="store_true")
    parser.add_argument("--topic", default="shopper-events")
    args = parser.parse_args()
    if args.checkpoint is None:
        args.checkpoint = os.path.join(settings.CHECKPOINT_DIR,
                                       "stream_events_kafka" if args.kafka else "stream_events")

    with sink.connect() as conn:
        if sink.apply_schema(conn) == 0:
            raise SystemExit("table product is still empty after loading jobs/sql/products.sql")

    spark = settings.spark_session("stream-events")
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLog())
    archive = None if args.once or args.kafka else args.archive
    if args.kafka:
        bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
        source = f"topic {args.topic} on {bootstrap}"
        lines = feed.classify(feed.read_topic(spark, bootstrap, args.topic))
    else:
        os.makedirs(args.source, exist_ok=True)
        source = args.source
        lines = feed.classify(feed.read_lines(spark, args.source, streaming=True,
                                              max_files=args.max_files, archive_dir=archive))
    timestamps = {"landed_at", "event_time"}
    rows = lines.select(*[F.date_format(c, UTC_TEXT).alias(c) if c in timestamps else F.col(c)
                          for c in sink.LINE_COLUMNS])

    query_id = None

    def store(batch, batch_id: int) -> None:
        nonlocal query_id
        if query_id is None:        # the query's id, kept in the checkpoint across restarts
            with open(os.path.join(args.checkpoint, "metadata")) as f:
                query_id = json.load(f)["id"]
        started = time.monotonic()
        data = batch.collect()
        if not data:
            return
        with sink.connect() as conn:
            totals = sink.write_batch(conn, query_id, batch_id, data)
        totals["batch_id"] = batch_id
        totals["seconds"] = round(time.monotonic() - started, 2)
        print(json.dumps(totals), flush=True)

    writer = (rows.writeStream.foreachBatch(store)
              .option("checkpointLocation", args.checkpoint))
    writer = (writer.trigger(availableNow=True) if args.once
              else writer.trigger(processingTime=f"{args.trigger_seconds} seconds"))
    print(f"reading {source}, checkpoint {args.checkpoint}, archive {archive}", flush=True)
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
