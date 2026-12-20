"""Profile every file in one folder (the landing folder by default) and print a markdown report.

A batch job: it reads, counts and never writes or deletes anything. It applies
the same contract as the streaming job (feed_contract.py), so the counts it
prints are the counts the pipeline should produce.

Run from the host (redirect the output into the run's folder):
    docker compose exec -T spark spark-submit /opt/kloudkart/jobs/profile_feed.py [folder]

Once the streaming job has run, the files it stored are in the archive:
pass /opt/kloudkart/archive/opt/kloudkart/landing as the folder.
"""

from __future__ import annotations

import sys

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from feed_contract import (
    EPOCH_MILLIS_PATTERN,
    FEED_COLUMNS,
    MAX_FIELD_COUNT,
    PESEWAS_PER_CEDI,
    apply_contract,
    parse_event_time,
    read_feed_lines,
    split_fields,
)
from runtime import build_spark_session
from settings import LANDING_DIR, PROMPT_ARRIVAL_SECONDS, SETTLED_AFTER_SECONDS

SECONDS_PER_DAY = 24 * 60 * 60
# Lateness = file landing time minus event time. Bucket edges in seconds, chosen
# to separate normal jitter, the minutes-late tail and the hours-late tail; two
# edges are named settings: prompt arrival and the settling threshold (ADR-003).
# Labels are numbered so the report sorts them in order of lateness.
PROMPT_LABEL = f"{PROMPT_ARRIVAL_SECONDS:g} s"
SETTLED_LABEL = f"{SETTLED_AFTER_SECONDS / 60:g} min"
LATENESS_BUCKETS = [
    (0, PROMPT_ARRIVAL_SECONDS, f"1. 0-{PROMPT_LABEL}"),
    (PROMPT_ARRIVAL_SECONDS, 120, f"2. {PROMPT_LABEL}-2 min"),
    (120, SETTLED_AFTER_SECONDS, f"3. 2 min-{SETTLED_LABEL}"),
    (SETTLED_AFTER_SECONDS, SECONDS_PER_DAY, f"4. {SETTLED_LABEL}-24 h"),
    (SECONDS_PER_DAY, None, "5. over 24 h"),
]
LATENESS_PERCENTILES = [0.5, 0.95, 0.99, 0.999]
SEQUENCE_PATTERN = r"^events_(\d+)_"
# Every contract field except the id: two rows are the same event content when these match.
RAW_PAYLOAD_FIELDS = FEED_COLUMNS[1:]


# Column expressions need an active Spark session, so these are functions, not constants.
def lateness_s() -> Column:
    """Seconds from the event to its file landing."""
    return F.col("landed_at").cast("double") - F.col("event_time").cast("double")


def revenue_ghs() -> Column:
    return F.col("quantity") * F.col("unit_price_ghs")


def copy_rank() -> Column:
    """1 for the copy of an event id the pipeline keeps: the earliest-landed (event_sink.INSERT_EVENTS)."""
    return F.row_number().over(Window.partitionBy("event_id").orderBy("landed_at", "source_file"))


def print_table(title: str, frame: DataFrame) -> None:
    """Print a DataFrame as a markdown table under a heading."""
    rows = frame.collect()
    print(f"\n### {title}\n")
    print("| " + " | ".join(frame.columns) + " |")
    print("|" + "---|" * len(frame.columns))
    for row in rows:
        print("| " + " | ".join("" if value is None else str(value) for value in row) + " |")


def profile_files(fields: DataFrame) -> None:
    per_file = fields.groupBy("source_file").agg(
        F.max(F.col("is_header").cast("int")).alias("has_header"),
        F.max((F.col("field_count") == MAX_FIELD_COUNT).cast("int")).alias("has_extra_column"),
        F.sha2(F.concat_ws("\n", F.sort_array(F.collect_list("raw_line"))), 256).alias("content_hash"),
        F.count("*").alias("lines"),
    )
    copies = per_file.groupBy("content_hash").count().filter("count > 1")
    sequences = per_file.select(F.regexp_extract("source_file", SEQUENCE_PATTERN, 1).cast("int").alias("seq"))
    summary = (
        per_file.agg(
            F.count("*").alias("files"),
            F.sum("has_header").alias("with_header"),
            F.sum(1 - F.col("has_header")).alias("without_header"),
            F.sum("has_extra_column").alias("with_extra_column"),
        )
        .crossJoin(
            copies.agg(
                F.count("*").alias("content_groups_seen_twice_or_more"), F.sum("count").alias("files_in_those_groups")
            )
        )
        .crossJoin(sequences.agg(F.min("seq").alias("first_seq"), F.max("seq").alias("last_seq")))
    )
    print_table("Files", summary)


def profile_lines(fields: DataFrame) -> None:
    print_table(
        "Lines by field count",
        fields.groupBy("is_header", "field_count").count().orderBy("is_header", "field_count"),
    )


def profile_spellings(data_rows: DataFrame) -> None:
    print_table(
        "Raw event_type spellings",
        data_rows.groupBy(F.col("raw.event_type").alias("event_type")).count().orderBy(F.desc("count")),
    )
    print_table(
        "Raw category spellings",
        data_rows.groupBy(F.col("raw.category").alias("category")).count().orderBy(F.desc("count")),
    )
    print_table(
        "Raw currency values",
        data_rows.groupBy(F.col("raw.currency").alias("currency")).count().orderBy(F.desc("count")),
    )
    time_layout = (
        F.when(F.col("raw.event_time").rlike(EPOCH_MILLIS_PATTERN), "epoch millis")
        .when(F.col("raw.event_time").rlike(r"^\d{4}-\d{2}-\d{2}T"), "ISO 8601 with offset")
        .when(F.col("raw.event_time").rlike(r"^\d{2}/\d{2}/\d{4} "), "dd/MM/yyyy HH:mm")
        .when(F.col("raw.event_time").rlike(r"^\d{4}-\d{2}-\d{2} "), "yyyy-MM-dd HH:mm:ss")
        .otherwise("other")
    )
    print_table(
        "Event time layouts (and how many parse)",
        data_rows.groupBy(time_layout.alias("layout"))
        .agg(F.count("*").alias("rows"), F.count(parse_event_time(F.col("raw.event_time"))).alias("parsed"))
        .orderBy(F.desc("rows")),
    )


def profile_contract(events: DataFrame) -> None:
    print_table(
        "Quarantine reasons (first failing rule per row)",
        events.groupBy("quarantine_reason").count().orderBy(F.desc("count")),
    )
    print_table(
        "Field-level flags on countable events, by event type",
        (
            events.filter("quarantine_reason IS NULL AND quality_flags IS NOT NULL")
            .select("event_type", F.explode(F.split("quality_flags", ",")).alias("flag"))
            .groupBy("flag")
            .pivot("event_type")
            .count()
            .orderBy("flag")
        ),
    )


def profile_duplicates(events: DataFrame) -> None:
    """Duplicates among countable events, compared on the contract fields.

    The raw line is not used for comparison: in files with the optional
    ab_variant column, two copies of one event carry different A/B labels.
    """
    payload = F.sha2(
        F.concat_ws("|", *[F.coalesce(F.col(f"raw.{name}"), F.lit("")) for name in RAW_PAYLOAD_FIELDS]), 256
    )
    keyed = events.filter("quarantine_reason IS NULL").select("event_id", payload.alias("payload_hash"), "source_file")
    by_id = (
        keyed.groupBy("event_id")
        .agg(
            F.count("*").alias("copies"),
            F.countDistinct("payload_hash").alias("distinct_payloads"),
            F.countDistinct("source_file").alias("files"),
        )
        .filter("copies > 1")
    )
    shape = F.when(F.col("distinct_payloads") == 1, "identical event").otherwise("same id, different content")
    print_table(
        "Event ids that appear more than once",
        by_id.groupBy(shape.alias("kind"), (F.col("files") > 1).alias("across_files"))
        .agg(
            F.count("*").alias("event_ids"),
            F.sum("copies").alias("rows"),
            F.sum(F.col("copies") - 1).alias("extra_rows"),
        )
        .orderBy("kind", "across_files"),
    )
    payload_seen_elsewhere = keyed.groupBy("payload_hash").agg(
        F.countDistinct("event_id").alias("ids_with_this_payload")
    )
    conflicting_ids = by_id.filter("distinct_payloads > 1").select("event_id")
    conflicting_rows = keyed.join(conflicting_ids, "event_id").join(payload_seen_elsewhere, "payload_hash")
    print_table(
        "Same-id-different-content rows: is the content a copy of another event?",
        conflicting_rows.groupBy((F.col("ids_with_this_payload") > 1).alias("payload_also_under_another_id")).count(),
    )
    reused_payloads = conflicting_rows.select("payload_hash").distinct().withColumn("has_reused_id", F.lit(True))
    shared_payloads = payload_seen_elsewhere.filter("ids_with_this_payload > 1").join(
        reused_payloads, "payload_hash", "left"
    )
    print_table(
        "Identical content under different event ids (genuine repeat events vs re-sent copies)",
        shared_payloads.groupBy(F.coalesce("has_reused_id", F.lit(False)).alias("involves_reused_id")).agg(
            F.count("*").alias("content_groups"), F.sum("ids_with_this_payload").alias("event_ids")
        ),
    )


def profile_first_copies(events: DataFrame) -> None:
    """Whether the copy the pipeline keeps (the first) of a repeated id was quarantined (F-03 residual risk)."""
    ranked = events.filter("event_id IS NOT NULL").withColumn("copy_rank", copy_rank())
    repeated_ids = ranked.groupBy("event_id").count().filter("count > 1").select("event_id")
    print_table(
        "Repeated event ids (including quarantined copies): is the first copy quarantined?",
        ranked.join(repeated_ids, "event_id")
        .filter("copy_rank = 1")
        .groupBy(F.col("quarantine_reason").alias("first_copy_quarantine_reason"))
        .count(),
    )


def profile_lateness(events: DataFrame) -> None:
    countable = events.filter("quarantine_reason IS NULL").withColumn("lateness_s", lateness_s())
    bucket = None
    for lower, upper, label in LATENESS_BUCKETS:
        condition = (
            F.col("lateness_s") >= lower
            if upper is None
            else (F.col("lateness_s") >= lower) & (F.col("lateness_s") < upper)
        )
        bucket = F.when(condition, label) if bucket is None else bucket.when(condition, label)
    bucket = bucket.otherwise("0. negative (event after landing)")
    print_table(
        "Lateness: landing time minus event time", countable.groupBy(bucket.alias("bucket")).count().orderBy("bucket")
    )
    print_table(
        "Lateness percentiles (seconds)",
        countable.agg(
            F.count("*").alias("rows"),
            *[
                F.percentile_approx("lateness_s", fraction).alias(f"p{fraction * 100:g}")
                for fraction in LATENESS_PERCENTILES
            ],
            F.max("lateness_s").alias("max"),
        ),
    )
    print_table(
        "Events whose UTC event date differs from their landing date",
        countable.groupBy((F.to_date("event_time") != F.to_date("landed_at")).alias("different_day")).count(),
    )


def profile_prices(data_rows: DataFrame, events: DataFrame) -> None:
    usual_price = (
        events.filter("unit_price_ghs IS NOT NULL AND product_id IS NOT NULL")
        .groupBy("product_id")
        .agg(
            F.mode("unit_price_ghs").alias("usual_price_ghs"),
            F.countDistinct("unit_price_ghs").alias("distinct_prices"),
        )
    )
    print_table("Products: distinct valid prices per product", usual_price.groupBy("distinct_prices").count())
    lenient = F.regexp_replace(F.regexp_replace(F.trim("raw.unit_price"), r"^GHS\s*", ""), ",", "").try_cast(
        "decimal(12,2)"
    )
    rejected = (
        data_rows.select(
            F.col("raw.product_id").alias("product_id"),
            F.col("raw.unit_price").alias("raw_price"),
            lenient.alias("lenient_ghs"),
        )
        .filter(F.col("raw_price").rlike(r"^(GHS\s|.*,)"))
        .join(usual_price, "product_id", "left")
    )
    print_table(
        "Formatted prices ('GHS 240.00', '1,240.00'): do they match the product's usual price?",
        rejected.groupBy(
            "raw_price", (F.col("lenient_ghs") == F.col("usual_price_ghs")).alias("matches_usual_price")
        ).count(),
    )


def profile_looks_wrong_but_valid(events: DataFrame) -> None:
    """Oddities that are legitimate shopper data and must not be rejected."""
    countable = events.filter("quarantine_reason IS NULL")
    total = countable.count()
    product_rows = countable.groupBy("product_id").count()
    one_off_products = product_rows.filter("count = 1 AND product_id IS NOT NULL").select("product_id")
    checks = [
        ("blank customer_id (guest shopper)", countable.filter("customer_id IS NULL")),
        ("city carries a region suffix (', Greater Accra')", countable.filter(F.col("city").contains(","))),
        ("city outside Ghana (Lagos)", countable.filter(F.col("city").startswith("Lagos"))),
        ("product_id seen exactly once (not in the regular catalogue)", countable.join(one_off_products, "product_id")),
    ]
    summary = None
    for label, frame in checks:
        row = frame.agg(
            F.lit(label).alias("observation"),
            F.count("*").alias("rows"),
            F.round(F.count("*") * 100.0 / total, 2).alias("pct_of_countable"),
        )
        summary = row if summary is None else summary.unionByName(row)
    print_table("Looks wrong but is valid shopper data", summary)


def profile_purchase_impact(events: DataFrame) -> None:
    """What each problem would do to purchase counts and revenue if uncaught."""
    purchases = (
        events.filter("event_type = 'purchase'")
        .withColumn("copy_rank", copy_rank())
        .withColumn("revenue_ghs", revenue_ghs())
    )
    unique_countable = purchases.filter("quarantine_reason IS NULL AND copy_rank = 1")
    raw_quantity = F.trim("raw.quantity").try_cast("int")
    issues = [
        (
            "duplicate purchase rows (would be counted again)",
            purchases.filter("quarantine_reason IS NULL AND copy_rank > 1"),
            F.col("revenue_ghs"),
        ),
        (
            "purchases priced in pesewas (revenue x100 if read as cedis)",
            unique_countable.filter(F.trim("raw.currency") == "GHp"),
            # Read as cedis, the revenue is 100 times the true value: the overstatement is 99 times it.
            F.col("revenue_ghs") * (PESEWAS_PER_CEDI - 1),
        ),
        ("purchases with zero or negative quantity", unique_countable.filter(raw_quantity <= 0), F.lit(None)),
        ("purchases with an unusable price", unique_countable.filter(F.col("unit_price_ghs").isNull()), F.lit(None)),
        (
            "purchases landing over 30 min after they happened",
            unique_countable.filter(lateness_s() > SETTLED_AFTER_SECONDS),
            F.col("revenue_ghs"),
        ),
        (
            "purchases whose UTC event date differs from landing date",
            unique_countable.filter(F.to_date("event_time") != F.to_date("landed_at")),
            F.col("revenue_ghs"),
        ),
        ("quarantined rows that were purchases", purchases.filter("quarantine_reason IS NOT NULL"), F.lit(None)),
    ]
    summary = None
    for label, frame, revenue_at_stake in issues:
        row = frame.agg(
            F.lit(label).alias("issue"),
            F.count("*").alias("purchase_rows"),
            F.sum(revenue_at_stake).alias("revenue_at_stake_ghs"),
        )
        summary = row if summary is None else summary.unionByName(row)
    print_table("Effect on purchases if uncaught", summary)


def profile_reconciliation(data_rows: DataFrame, events: DataFrame) -> None:
    countable = events.filter("quarantine_reason IS NULL")
    quarantined = events.filter("quarantine_reason IS NOT NULL")
    summary = (
        data_rows.agg(F.count("*").alias("data_rows"))
        .crossJoin(quarantined.agg(F.count("*").alias("quarantined_rows")))
        .crossJoin(
            countable.agg(
                F.count("*").alias("countable_rows"),
                F.countDistinct("event_id").alias("unique_countable_events"),
            )
        )
        .withColumn("duplicate_rows_removed", F.col("countable_rows") - F.col("unique_countable_events"))
    )
    print_table("Reconciliation: data rows = quarantined + unique countable + duplicates removed", summary)
    unique_events = countable.withColumn("copy_rank", copy_rank()).filter("copy_rank = 1")
    print_table(
        "Unique countable events by type",
        unique_events.groupBy("event_type")
        .agg(
            F.count("*").alias("events"),
            F.sum(F.when(F.col("event_type") == "purchase", revenue_ghs())).alias("revenue_ghs"),
        )
        .orderBy("event_type"),
    )


def main() -> None:
    folder = sys.argv[1] if len(sys.argv) > 1 else LANDING_DIR
    spark = build_spark_session("profile_feed")
    fields = split_fields(read_feed_lines(spark, folder)).cache()
    data_rows = fields.filter(~F.col("is_header")).cache()
    events = apply_contract(data_rows).cache()

    print("# Feed profile\n")
    print(f"Folder profiled: {folder}")
    profile_files(fields)
    profile_lines(fields)
    profile_spellings(data_rows)
    profile_contract(events)
    profile_duplicates(events)
    profile_first_copies(events)
    profile_lateness(events)
    profile_prices(data_rows, events)
    profile_looks_wrong_but_valid(events)
    profile_purchase_impact(events)
    profile_reconciliation(data_rows, events)
    spark.stop()


if __name__ == "__main__":
    main()
