"""Reading and cleaning the shopper-event feed: one set of rules for the
streaming job and for the profiling that justified them (data_findings.md).

Every line of every file ends in exactly one of three places:

    header      the column names (present in most files, not all)
    quarantine  a row that cannot be counted as an event, with its reason
    event       a cleaned event; repeats of an event_id are removed later,
                against everything already stored

Built-in Spark functions only. Nothing is inferred: every field is read as text
and converted by an explicit rule.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

FEED_COLUMNS = ["event_id", "event_time", "session_id", "customer_id", "product_id",
                "category", "event_type", "quantity", "unit_price", "currency",
                "device", "city"]
EXTRA_COLUMNS = ["ab_variant"]          # present in some files (finding: extra column)
CSV_SCHEMA = ", ".join(f"{c} STRING" for c in FEED_COLUMNS + EXTRA_COLUMNS)

# Commas outside double quotes: the csv writer quotes fields that contain one.
FIELD_SEPARATOR = ',(?=(?:[^"]*"[^"]*")*[^"]*$)'

EVENT_TYPES = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "cart_add", "cart_add": "cart_add", "addtocart": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}
CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
EVENT_ID_PATTERN = "^e-[0-9a-f]{13}$"
# A row cut short keeps whole fields; with the 7th (event_type) it can still be
# counted, without it it cannot (finding: truncated rows).
EVENT_TYPE_FIELD = 7

# The four ways event_time is written (finding: timestamp formats), all UTC.
TIME_FORMATS = {
    "standard": "yyyy-MM-dd HH:mm:ss",
    "iso_offset": "yyyy-MM-dd'T'HH:mm:ssXXX",
    "day_first_minutes": "dd/MM/yyyy HH:mm",
}
EPOCH_MILLIS = "^[0-9]{13}$"


def read_lines(spark: SparkSession, folder: str, streaming: bool = False,
               max_files: int | None = None, archive_dir: str | None = None) -> DataFrame:
    """Every line of every events_*.csv in `folder`, with the file it came from
    and when that file landed. Hidden .partial files are never read.
    Streaming with `archive_dir`: once a file's batch is committed, Spark moves
    the file there, so each trigger lists only files not yet read (ADR 0004)."""
    reader = spark.readStream if streaming else spark.read
    reader = reader.format("text").option("pathGlobFilter", "events_*.csv")
    if streaming and max_files:
        reader = reader.option("maxFilesPerTrigger", max_files)
    if streaming and archive_dir:
        reader = reader.option("cleanSource", "archive").option("sourceArchiveDir", archive_dir)
    return (reader.load(folder)
            .select(F.col("_metadata.file_name").alias("file_name"),
                    F.col("_metadata.file_modification_time").alias("landed_at"),
                    # the feed's csv writer ends lines with \r\n
                    F.regexp_replace("value", "\r$", "").alias("line"))
            .filter(F.length("line") > 0))


def read_topic(spark: SparkSession, bootstrap: str, topic: str) -> DataFrame:
    """Every message on a Kafka-API topic, as the same three columns read_lines
    gives, so everything after it is unchanged (ADR 0009). The generator sends
    one row per message, with the name the file would have had in the
    batch_file header; the message timestamp is when it was sent, the topic's
    equivalent of a file landing. A message without that header is counted
    under its topic and partition, never dropped."""
    batch_file = F.try_element_at(F.filter("headers", lambda h: h["key"] == "batch_file"),
                                  F.lit(1))["value"].cast("string")
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("includeHeaders", "true")
            .load()
            .select(F.coalesce(batch_file, F.format_string("%s-partition-%d", "topic", "partition"))
                     .alias("file_name"),
                    F.col("timestamp").alias("landed_at"),
                    F.regexp_replace(F.col("value").cast("string"), "[\r\n]+$", "").alias("line"))
            .filter(F.length("line") > 0))


def _parse_time(text: Column) -> tuple[Column, Column]:
    """(timestamp, format name); both null when no known format fits."""
    parsed = [(name, F.try_to_timestamp(text, F.lit(fmt))) for name, fmt in TIME_FORMATS.items()]
    epoch = F.when(text.rlike(EPOCH_MILLIS), F.timestamp_millis(text.cast("bigint")))
    value = F.coalesce(epoch, *[p for _, p in parsed])
    fmt = F.when(epoch.isNotNull(), "epoch_millis")
    for name, p in parsed:
        fmt = fmt.when(p.isNotNull(), name)
    return value, fmt


def _lookup(mapping: dict, key: Column) -> Column:
    return F.element_at(F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv]), key)


def classify(lines: DataFrame) -> DataFrame:
    """Parse and check every line. Adds `kind` (header, quarantine, event) and,
    for quarantined rows, `reason`; events also carry `issues`, the fields that
    were repaired or set aside without losing the event."""
    f = F.from_csv("line", CSV_SCHEMA)
    raw = lines.select("*", F.size(F.split("line", FIELD_SEPARATOR)).alias("field_count"),
                       f.alias("f"))
    event_time, time_format = _parse_time(F.trim(F.col("f.event_time")))
    type_key = F.regexp_replace(F.lower(F.trim(F.col("f.event_type"))), "[^a-z_]", "")
    category_key = F.regexp_replace(
        F.regexp_replace(F.lower(F.trim(F.col("f.category"))), "&", "and"), "\\s+", " ")
    currency = F.trim(F.col("f.currency"))
    price_text = F.trim(F.col("f.unit_price"))
    price_number = price_text.try_cast("decimal(14,2)")
    quantity = F.trim(F.col("f.quantity")).try_cast("int")
    product_id = F.trim(F.col("f.product_id")).try_cast("int")

    out = raw.select(
        "file_name", "landed_at", "line", "field_count",
        F.trim(F.col("f.event_id")).alias("event_id"),
        F.col("f.event_time").alias("event_time_text"),
        # no format fits: the event still happened; its file's landing time is
        # the best estimate (finding: unreadable event times)
        F.coalesce(event_time, F.col("landed_at")).alias("event_time"),
        F.coalesce(time_format, F.lit("estimated_from_landing")).alias("time_format"),
        F.nullif(F.trim(F.col("f.session_id")), F.lit("")).alias("session_id"),
        F.nullif(F.trim(F.col("f.customer_id")), F.lit("")).alias("customer_id"),
        F.col("f.product_id").alias("product_id_text"), product_id.alias("product_id"),
        F.col("f.category").alias("category_text"),
        _lookup(CATEGORIES, category_key).alias("category"),
        F.col("f.event_type").alias("event_type_text"),
        _lookup(EVENT_TYPES, type_key).alias("event_type"),
        F.col("f.quantity").alias("quantity_text"),
        F.when(quantity > 0, quantity).alias("quantity"),
        price_text.alias("unit_price_text"), currency.alias("currency"),
        F.when((currency == "GHS") & price_text.rlike("^[0-9]+\\.[0-9]{2}$"), price_number)
         .when((currency == "GHp") & price_text.rlike("^[0-9]+$"),
               (price_number / 100).cast("decimal(14,2)"))
         .alias("unit_price_ghs"),
        F.nullif(F.trim(F.col("f.device")), F.lit("")).alias("device"),
        F.col("f.city").alias("city_text"),
        F.trim(F.split(F.col("f.city"), ",").getItem(0)).alias("city"),
        F.col("f.ab_variant").alias("ab_variant"))

    is_header = F.col("line").startswith("event_id,event_time,")
    reason = (F.when(F.col("field_count") < EVENT_TYPE_FIELD, "truncated_before_event_type")
              .when(~F.coalesce(F.col("event_id").rlike(EVENT_ID_PATTERN), F.lit(False)), "bad_event_id")
              .when(F.col("event_type").isNull(), "unknown_event_type")
              .when(F.col("category").isNull(), "unknown_category"))
    issues = F.array_compact(F.array(
        F.when(F.col("field_count") < len(FEED_COLUMNS), F.lit("truncated_row")),
        F.when(F.col("time_format") == "estimated_from_landing", F.lit("event_time_estimated")),
        F.when(F.col("currency") == "GHp", F.lit("price_in_pesewas")),
        F.when(F.col("unit_price_ghs").isNull(), F.lit("unusable_price")),
        F.when(F.col("quantity").isNull(), F.lit("invalid_quantity")),
        F.when(F.col("product_id").isNull(), F.lit("missing_product")),
        F.when(F.col("session_id").isNull(), F.lit("missing_session")),
        F.when(F.col("city") != F.trim(F.col("city_text")), F.lit("city_with_region")),
        F.when(F.col("category") != F.col("category_text"), F.lit("category_spelling"))))
    return out.select(
        "*",
        F.when(is_header, "header").when(reason.isNotNull(), "quarantine")
         .otherwise("event").alias("kind"),
        F.when(~is_header, reason).alias("reason"),
        F.when(~is_header & reason.isNull(), issues).alias("issues"))
