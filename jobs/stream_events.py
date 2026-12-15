"""Live shopper activity: stream every feed file that lands into PostgreSQL.

    spark-submit /opt/kloudkart/jobs/stream_events.py [--source DIR] [--checkpoint DIR]
        [--max-files 50] [--trigger-seconds 2] [--once]

Each micro-batch is cleaned by the rules in kloudkart.feed (data_findings.md)
and stored by kloudkart.sink in one transaction. Spark keeps no counting
state: its checkpoint only records which files have been read. Killing the job
mid-batch is safe (the batch rolls back and runs again); deleting the
checkpoint is safe too (every file is read again, every event is already
stored, nothing is counted twice).

--once reads what is in the folder now and stops (tests and backfills).
"""

from __future__ import annotations

import argparse
import json
import os
import time

from pyspark.sql import functions as F

from kloudkart import feed, settings, sink

UTC_TEXT = "yyyy-MM-dd HH:mm:ss.SSSSSSXXX"     # session time zone is UTC: ends in Z


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default=os.path.join(settings.LANDING_DIR, "live"))
    parser.add_argument("--checkpoint", default=os.path.join(settings.CHECKPOINT_DIR, "stream_events"))
    parser.add_argument("--max-files", type=int, default=50)
    parser.add_argument("--trigger-seconds", type=int, default=2)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    with sink.connect() as conn:
        if sink.apply_schema(conn) == 0:
            raise SystemExit("table product is empty: load jobs/sql/products.sql first")

    spark = settings.spark_session("stream-events")
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(args.source, exist_ok=True)

    lines = feed.classify(feed.read_lines(spark, args.source, streaming=True, max_files=args.max_files))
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
    print(f"reading {args.source}, checkpoint {args.checkpoint}", flush=True)
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
