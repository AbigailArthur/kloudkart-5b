"""Profile a recorded feed folder and reconcile every line of it.

    spark-submit /opt/kloudkart/jobs/profile_feed.py /opt/kloudkart/landing/profile/normal \
        [--truth /opt/kloudkart/landing/profile/truth_normal.json] \
        [--csv-dir /opt/kloudkart/landing/profile/report_normal]

Prints a Markdown report and, with --csv-dir, writes each table as a numbered
CSV file; the numbers in data_findings.md come from it. The truth file is the
generator's own count of rows per file (--emit-truth): an independent check
that no line was missed or invented by the reader.
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import os
import re

from pyspark.sql import Window
from pyspark.sql import functions as F

from kloudkart import feed, settings


def cell(value) -> str:
    """A value as shown in the report: missing and empty are told apart."""
    if value is None:
        return "(null)"
    text = str(value)
    return "(empty)" if text == "" else text


CSV_DIR: str | None = None      # set by --csv-dir
_section = 0


def show(title, frame, n=40):
    """One report section: a Markdown table on stdout (first n rows) and, with
    --csv-dir, the whole table as a numbered CSV file for a CSV viewer."""
    global _section
    _section += 1
    rows = frame.collect()
    print(f"\n## {_section:02d}. {title}\n")
    print("| " + " | ".join(frame.columns) + " |")
    print("|" + " --- |" * len(frame.columns))
    for row in rows[:n]:
        print("| " + " | ".join(cell(v).replace("|", "\\|") for v in row) + " |")
    if not rows:
        print("| (none) |" + " |" * (len(frame.columns) - 1))
    if len(rows) > n:
        print(f"\n... {len(rows) - n} more rows: see the CSV file")
    if CSV_DIR:
        slug = re.sub("[^a-z0-9]+", "_", title.lower()).strip("_")[:50].rstrip("_")
        with open(os.path.join(CSV_DIR, f"{_section:02d}_{slug}.csv"), "w",
                  newline="", encoding="utf-8") as out:
            writer = csv.writer(out, lineterminator="\n")
            writer.writerow(frame.columns)
            writer.writerows([cell(v) for v in row] for row in rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("folder")
    parser.add_argument("--truth")
    parser.add_argument("--csv-dir", help="also write every table as a CSV file here")
    args = parser.parse_args()
    if args.csv_dir:
        global CSV_DIR
        CSV_DIR = args.csv_dir
        os.makedirs(CSV_DIR, exist_ok=True)
        for old in glob.glob(os.path.join(CSV_DIR, "*.csv")):    # no stale tables from an earlier run
            os.remove(old)
    spark = settings.spark_session("profile-feed")
    spark.sparkContext.setLogLevel("ERROR")

    rows = feed.classify(feed.read_lines(spark, args.folder)).cache()
    data = rows.filter("kind != 'header'")
    events = rows.filter("kind = 'event'")

    # --- files: whole-file repeats are re-uploads (same lines, new name)
    files = (rows.groupBy("file_name")
             .agg(F.count("*").alias("lines"),
                  F.sum(F.expr("int(kind = 'header')")).alias("headers"),
                  F.max(F.expr("int(line LIKE '%,ab_variant')")).alias("extra_header"),
                  F.max(F.expr("int(field_count = 13)")).alias("extra_fields"),
                  F.sha2(F.concat_ws("\n", F.sort_array(F.collect_list("line"))), 256).alias("content"),
                  F.min("landed_at").alias("landed_at")))
    first_name = Window.partitionBy("content").orderBy("file_name")
    files = files.withColumn("copy_of", F.first("file_name").over(first_name)).cache()
    show("files", files.agg(
        F.count("*").alias("files"), F.sum("lines").alias("lines"),
        F.sum("headers").alias("header_lines"),
        F.sum(F.expr("int(headers = 0)")).alias("files_without_header"),
        F.sum("extra_header").alias("files_with_ab_variant_header"),
        F.sum("extra_fields").alias("files_with_13_fields"),
        F.sum(F.expr("int(copy_of != file_name)")).alias("files_identical_to_an_earlier_file"),
        F.sum(F.expr("CASE WHEN copy_of != file_name THEN lines - headers END")).alias("rows_in_those_files")))
    show("file names: lowest and highest sequence", files.agg(F.min("file_name"), F.max("file_name")))

    # --- every data line ends in quarantine or as an event
    show("data lines by outcome", data.groupBy("kind", "reason").count().orderBy("kind", "reason"))
    show("field counts", data.groupBy("field_count").count().orderBy("field_count"))

    # --- repeats of an event_id: identical copies, or the same id on different content
    by_id = (events.groupBy("event_id")
             .agg(F.count("*").alias("copies"), F.countDistinct("line").alias("versions"),
                  F.countDistinct("file_name").alias("files")))
    show("event ids", by_id.agg(
        F.count("*").alias("distinct_event_ids"), F.sum("copies").alias("event_rows"),
        F.sum(F.expr("copies - 1")).alias("repeat_rows"),
        F.sum(F.expr("CASE WHEN versions = 1 THEN copies - 1 ELSE 0 END")).alias("repeats_identical"),
        F.sum(F.expr("CASE WHEN versions > 1 THEN copies - 1 ELSE 0 END")).alias("repeats_with_other_content"),
        F.sum(F.expr("int(versions > 1)")).alias("ids_with_other_content")))
    same_file = (events.groupBy("file_name", "event_id", "line").count()
                 .filter("count > 1").agg(F.sum(F.expr("count - 1")).alias("identical_repeats_inside_one_file")))
    show("repeats inside a single file", same_file)

    # --- field by field
    show("event_type as written -> meaning", data.groupBy("event_type_text", "event_type").count().orderBy(F.desc("count")))
    show("category as written -> meaning", data.groupBy("category_text", "category").count().orderBy(F.desc("count")))
    show("event_time formats", data.groupBy("time_format").count().orderBy(F.desc("count")))
    show("event_time values no format fits (time estimated from landing)",
         data.filter("time_format = 'estimated_from_landing'").groupBy("event_time_text").count())
    show("day-first dates: first number above 12 (so it is the day)",
         data.filter("time_format = 'day_first_minutes'")
         .agg(F.count("*"), F.sum(F.expr("int(int(substr(event_time_text, 1, 2)) > 12)"))))
    show("currency", data.groupBy("currency").count().orderBy(F.desc("count")))
    show("unit_price that is not a GHS or GHp amount, and how many products carry it",
         data.filter("unit_price_ghs IS NULL").groupBy("unit_price_text", "currency")
         .agg(F.count("*").alias("rows"), F.countDistinct("product_id").alias("products")).orderBy(F.desc("rows")))
    show("GHp rows: price/100 equals the product's usual GHS price",
         data.filter("currency = 'GHp' AND unit_price_ghs IS NOT NULL").alias("p")
         .join(data.filter("currency = 'GHS' AND unit_price_ghs IS NOT NULL")
               .groupBy("product_id").agg(F.expr("mode(unit_price_ghs)").alias("usual")), "product_id", "left")
         .agg(F.count("*"), F.sum(F.expr("int(unit_price_ghs = usual)"))))
    show("quantity", data.groupBy("event_type", "quantity_text").count().orderBy("event_type", "quantity_text"))
    products = (data.groupBy("product_id")
                .agg(F.count("*").alias("rows"), F.countDistinct("category").alias("categories"),
                     F.countDistinct(F.when(F.col("currency") == "GHS", F.col("unit_price_ghs"))).alias("ghs_prices")))
    show("products: catalogue-like (seen 20+ times) vs rare ids",
         products.groupBy(F.expr("CASE WHEN product_id IS NULL THEN 'missing' WHEN rows >= 20 THEN 'seen 20+ times' ELSE 'seen fewer' END").alias("group"))
         .agg(F.count("*").alias("ids"), F.sum("rows").alias("rows"), F.min("product_id"), F.max("product_id"),
              F.max("categories"), F.max("ghs_prices")))
    catalogue = products.filter("rows >= 20 AND product_id IS NOT NULL").select("product_id")
    usual = (data.filter("currency = 'GHS' AND unit_price_ghs IS NOT NULL")
             .groupBy("product_id").agg(F.expr("mode(unit_price_ghs)").alias("usual_price")))
    # if the odd rows still carry the product's own price, the product_id is right
    # and the category is the wrong field
    by_category = (data.filter("category IS NOT NULL").join(catalogue, "product_id")
                   .join(usual, "product_id", "left")
                   .groupBy("product_id", "category")
                   .agg(F.count("*").alias("count"),
                        F.sum(F.expr("int(unit_price_ghs IS NOT NULL)")).alias("with_usable_price"),
                        F.sum(F.expr("int(unit_price_ghs = usual_price)")).alias("at_products_usual_price")))
    mixed = by_category.groupBy("product_id").count().filter("count > 1").select("product_id")
    show("catalogue products seen under more than one category", by_category.join(mixed, "product_id")
         .orderBy("product_id", F.desc("count")), n=120)
    show("product_id as written when not a number", data.filter("product_id IS NULL").groupBy("product_id_text").count())
    show("session_id and customer_id missing", data.agg(
        F.count("*"), F.sum(F.expr("int(session_id IS NULL)")), F.sum(F.expr("int(customer_id IS NULL)"))))
    show("customer_id missing, by event type", data.groupBy("event_type")
         .agg(F.count("*"), F.round(F.avg(F.expr("int(customer_id IS NULL)")) * 100, 1)).orderBy("event_type"))
    show("city as written", data.groupBy("city_text").count().orderBy(F.desc("count")))
    show("device", data.groupBy("device").count().orderBy(F.desc("count")))
    show("issues kept on events (all copies)", events.select(F.explode("issues").alias("issue")).groupBy("issue").count().orderBy(F.desc("count")))

    # --- where each data line ends up: originals and re-uploaded files apart
    # rank events only: a quarantined line sharing an id must not push an event to rank 2
    first = Window.partitionBy("kind", "event_id").orderBy("file_name", "line")
    ranked = (data.join(files.select("file_name", (F.col("copy_of") != F.col("file_name")).alias("reupload")), "file_name")
              .withColumn("n", F.when(F.col("kind") == "event", F.row_number().over(first))))
    show("every data line accounted for (reupload, lines, quarantined, repeats, events kept)",
         ranked.groupBy("reupload").agg(
             F.count("*").alias("data_lines"),
             F.sum(F.expr("int(kind = 'quarantine')")).alias("quarantined"),
             F.sum(F.expr("int(n > 1)")).alias("repeats_removed"),
             F.sum(F.expr("int(n = 1)")).alias("events_kept"),
             F.sum(F.expr("int(n = 1 AND event_type = 'purchase')")).alias("purchases_kept")).orderBy("reupload"))
    show("quarantined lines by event type as written", data.filter("kind = 'quarantine'")
         .groupBy("reason", "event_type").count().orderBy("reason", "event_type"))
    kept = ranked.filter("n = 1")

    # --- lateness: how long before its file landed did the event happen (first copies)
    late = kept.filter("time_format != 'estimated_from_landing'").select(
        (F.unix_timestamp("landed_at") - F.unix_timestamp("event_time")).alias("seconds"), "event_type")
    bands = ("CASE WHEN seconds < 0 THEN 'a: after landing' WHEN seconds <= 30 THEN 'b: 0-30 s' "
             "WHEN seconds <= 120 THEN 'c: 30 s-2 min' WHEN seconds <= 1800 THEN 'd: 2-30 min' "
             "WHEN seconds <= 7200 THEN 'e: 30 min-2 h' WHEN seconds <= 115200 THEN 'f: 2-32 h' ELSE 'g: older' END")
    show("event age when its file landed", late.groupBy(F.expr(bands).alias("band"))
         .agg(F.count("*"), F.min("seconds"), F.max("seconds")).orderBy("band"))

    # --- against the generator's own record of what it wrote
    if args.truth:
        truth = json.loads(open(args.truth).read())
        rows_written = sum(f["rows"] for f in truth["files"])
        t = spark.createDataFrame([(f["file"], f["rows"], f["header"], f["extra_column"]) for f in truth["files"]],
                                  "file_name string, rows long, header boolean, extra_column boolean")
        observed = files.select("file_name", (F.col("lines") - F.col("headers")).alias("data_lines"),
                                (F.col("headers") > 0).alias("header_seen"),
                                (F.col("extra_header") > 0).alias("extra_seen"))
        joined = t.join(observed, "file_name", "full")
        show("against the generator's record", joined.agg(
            F.lit(rows_written).alias("rows_written_by_generator"),
            F.sum(F.expr("int(rows IS NOT NULL)")).alias("files_written"),
            F.sum(F.expr("int(rows IS NOT NULL AND data_lines IS NOT NULL)")).alias("files_read"),
            F.sum(F.when(F.col("rows").isNotNull(), F.col("data_lines"))).alias("data_lines_read_from_them"),
            F.sum(F.expr("int(rows != data_lines)")).alias("files_with_other_count"),
            F.sum(F.expr("int(header != header_seen)")).alias("header_mismatches"),
            F.sum(F.expr("int(extra_column != extra_seen AND header)")).alias("extra_column_mismatches"),
            F.sum(F.expr("int(rows IS NULL)")).alias("files_not_in_record")))


if __name__ == "__main__":
    main()
