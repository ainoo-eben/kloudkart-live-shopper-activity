"""The data contract for Kloud Kart's shopper-event feed.

One place for every parsing, normalisation and validation rule, used by both
the profiling job and the streaming job so they can never disagree. The
evidence behind each rule is in docs/data_findings.md.

Rule of thumb applied throughout:
- a row is QUARANTINED only when the event cannot be counted at all (no
  identity, no usable time, unknown type or category, or a broken row);
- a field that is wrong but not needed to count the event is set to NULL and
  FLAGGED, and the event is kept, so views, carts and purchases are not
  under-counted because of, say, a bad price on a view.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from settings import HEADER_FIRST_FIELD

FEED_COLUMNS = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]
# Some batches carry one extra trailing column (an A/B test label). It is valid
# and is ignored; the row's twelve contract columns are unaffected.
OPTIONAL_TRAILING_COLUMNS = ["ab_variant"]
EXPECTED_FIELD_COUNT = len(FEED_COLUMNS)
MAX_FIELD_COUNT = EXPECTED_FIELD_COUNT + len(OPTIONAL_TRAILING_COLUMNS)

# Header lines are recognised by content, not position (HEADER_FIRST_FIELD, in
# settings.py so the plain-Python counters share it): about 2% of files have no
# header, so reading with header=true would silently discard one real event from
# each of those files.

# Quoted fields may contain commas ("Accra, Greater Accra"). They are collapsed to
# a single character before counting separators, so the count is quote-aware.
# A doubled quote ("") inside a quoted field is part of the field.
QUOTED_FIELD_PATTERN = r'"([^"]|"")*"'

EVENT_ID_PATTERN = r"^e-[0-9a-f]{13}$"

# Spellings seen in the feed, compared after lower-casing and trimming.
# "checkout" is the storefront's other name for a completed purchase.
EVENT_TYPE_BY_SPELLING = {
    "view": "view",
    "page_view": "view",
    "product_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase",
    "checkout": "purchase",
}

# Category keys are lower-cased, trimmed, "&" spelled "and", spaces collapsed.
# Limitation: a misspelling (for example "aplliances") is not corrected; it is
# quarantined as an unknown category instead.
CATEGORY_BY_KEY = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}

# Why a line is quarantined, in the order the checks run (apply_contract).
# The database allows exactly these values (sql/003); the streaming job checks
# that the two lists agree before it starts (stream_job.contract_mismatches).
QUARANTINE_REASONS = (
    "truncated_row",
    "too_many_fields",
    "invalid_event_id",
    "invalid_event_time",
    "event_time_in_future",
    "unknown_event_type",
    "unknown_category",
)

# Text timestamp layouts in the feed. All are UTC: the storefront writes UTC and
# Ghana is on GMT all year. Epoch milliseconds are handled separately.
TEXT_TIME_FORMATS = [
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm:ssXXX",
    "dd/MM/yyyy HH:mm",  # the reporting export layout: day first, no seconds
]
EPOCH_MILLIS_PATTERN = r"^\d{12,13}$"

# An event time ahead of its file's landing time by more than this is treated as
# impossible rather than as clock drift between the storefront and the folder.
FUTURE_TOLERANCE_SECONDS = 300

CEDIS_PATTERN = r"^\d+(\.\d{1,2})?$"
PESEWAS_PATTERN = r"^\d+$"
PESEWAS_PER_CEDI = 100

RAW_SCHEMA = T.StructType([T.StructField(name, T.StringType()) for name in FEED_COLUMNS + OPTIONAL_TRAILING_COLUMNS])


# --------------------------------------------------------------------- reading
def line_columns(text: DataFrame) -> DataFrame:
    """Shape a text read (batch or streaming) into non-blank lines with their file and landing time."""
    return text.select(
        F.col("value").alias("raw_line"),
        F.col("_metadata.file_name").alias("source_file"),
        F.col("_metadata.file_modification_time").alias("landed_at"),
    ).filter(F.trim("raw_line") != "")


def read_feed_lines(spark: SparkSession, landing_dir: str) -> DataFrame:
    """Every non-blank line of every landed file, with its file and landing time."""
    return spark.read.text(landing_dir).transform(line_columns)


def split_fields(lines: DataFrame) -> DataFrame:
    """Parse each line into raw string fields and count its fields quote-aware."""
    collapsed = F.regexp_replace("raw_line", QUOTED_FIELD_PATTERN, "Q")
    parsed = F.from_csv("raw_line", RAW_SCHEMA.simpleString(), {"mode": "PERMISSIVE"})
    return (
        lines.withColumn("field_count", F.size(F.split(collapsed, ",")))
        .withColumn("raw", parsed)
        .withColumn("is_header", F.col("raw.event_id") == F.lit(HEADER_FIRST_FIELD))
    )


# ------------------------------------------------------------ normalisation
def _map_lookup(mapping: dict[str, str], key: Column) -> Column:
    pairs = [F.lit(item) for pair in mapping.items() for item in pair]
    return F.create_map(*pairs)[key]


def normalise_event_type(raw_event_type: Column) -> Column:
    return _map_lookup(EVENT_TYPE_BY_SPELLING, F.lower(F.trim(raw_event_type)))


def normalise_category(raw_category: Column) -> Column:
    key = F.regexp_replace(F.lower(F.trim(raw_category)), "&", "and")
    key = F.regexp_replace(key, r"\s+", " ")
    return _map_lookup(CATEGORY_BY_KEY, key)


def parse_event_time(raw_event_time: Column) -> Column:
    """UTC timestamp from any of the feed's four layouts; NULL when unusable."""
    text = F.trim(raw_event_time)
    from_text = F.coalesce(*[F.try_to_timestamp(text, F.lit(layout)) for layout in TEXT_TIME_FORMATS])
    from_epoch = F.timestamp_millis(text.cast("long"))
    return F.when(text.rlike(EPOCH_MILLIS_PATTERN), from_epoch).otherwise(from_text)


def parse_unit_price_cedis(raw_price: Column, raw_currency: Column) -> Column:
    """Unit price in cedis (GHS). Pesewa prices (GHp) are converted.

    Only plain numbers are accepted. Values such as "GHS 240.00" or "1,240.00"
    are not rescued: profiling showed they do not match the product's price
    anywhere else in the feed, so they are corrupt values, not formatting.
    """
    price = F.trim(raw_price)
    currency = F.trim(raw_currency)
    cedis = F.when(price.rlike(CEDIS_PATTERN), price.cast("decimal(12,2)"))
    pesewas = F.when(
        price.rlike(PESEWAS_PATTERN),
        (price.cast("decimal(14,0)") / PESEWAS_PER_CEDI).cast("decimal(12,2)"),
    )
    return F.when(currency == "GHS", cedis).when(currency == "GHp", pesewas)


def parse_quantity(raw_quantity: Column) -> Column:
    """Positive whole quantity; zero or negative quantities are NULL."""
    quantity = F.trim(raw_quantity).try_cast("int")
    return F.when(quantity > 0, quantity)


def blank_to_null(raw_value: Column) -> Column:
    trimmed = F.trim(raw_value)
    return F.when(trimmed != "", trimmed)


# --------------------------------------------------------------- validation
def _first_reason(checks: list[tuple[Column, str]]) -> Column:
    """The first failing check's reason, or NULL when every check passes."""
    return reduce(
        lambda chained, check: chained.when(check[0], F.lit(check[1])),
        checks[1:],
        F.when(checks[0][0], F.lit(checks[0][1])),
    )


def _flags(checks: list[tuple[Column, str]]) -> Column:
    """Comma-separated names of every field-level problem; NULL when none."""
    names = [F.when(condition, F.lit(name)) for condition, name in checks]
    joined = F.concat_ws(",", *names)
    return F.when(joined != "", joined)


def apply_contract(fields: DataFrame) -> DataFrame:
    """Typed, normalised events with a quarantine reason and quality flags.

    Expects the output of split_fields with header lines already removed.
    quarantine_reason is NULL for a countable event.
    """
    typed = fields.select(
        "raw_line",
        "source_file",
        "landed_at",
        "field_count",
        "raw",
        blank_to_null(F.col("raw.event_id")).alias("event_id"),
        parse_event_time(F.col("raw.event_time")).alias("event_time"),
        blank_to_null(F.col("raw.session_id")).alias("session_id"),
        blank_to_null(F.col("raw.customer_id")).alias("customer_id"),
        blank_to_null(F.col("raw.product_id")).alias("product_id"),
        normalise_category(F.col("raw.category")).alias("category"),
        normalise_event_type(F.col("raw.event_type")).alias("event_type"),
        parse_quantity(F.col("raw.quantity")).alias("quantity"),
        parse_unit_price_cedis(F.col("raw.unit_price"), F.col("raw.currency")).alias("unit_price_ghs"),
        blank_to_null(F.col("raw.device")).alias("device"),
        blank_to_null(F.col("raw.city")).alias("city"),
    )
    future_limit = F.col("landed_at") + F.make_interval(secs=F.lit(FUTURE_TOLERANCE_SECONDS))
    quarantine_checks = [
        (F.col("field_count") < EXPECTED_FIELD_COUNT, "truncated_row"),
        (F.col("field_count") > MAX_FIELD_COUNT, "too_many_fields"),
        (F.col("event_id").isNull() | ~F.col("event_id").rlike(EVENT_ID_PATTERN), "invalid_event_id"),
        (F.col("event_time").isNull(), "invalid_event_time"),
        (F.col("event_time") > future_limit, "event_time_in_future"),
        (F.col("event_type").isNull(), "unknown_event_type"),
        (F.col("category").isNull(), "unknown_category"),
    ]
    if tuple(reason for _, reason in quarantine_checks) != QUARANTINE_REASONS:
        raise ValueError("quarantine_checks no longer match QUARANTINE_REASONS: change both, and sql/003")
    flag_checks = [
        (F.col("unit_price_ghs").isNull(), "invalid_unit_price"),
        (F.col("quantity").isNull(), "invalid_quantity"),
        (F.col("product_id").isNull(), "missing_product_id"),
        (F.col("session_id").isNull(), "missing_session_id"),
    ]
    return typed.withColumn("quarantine_reason", _first_reason(quarantine_checks)).withColumn(
        "quality_flags", _flags(flag_checks)
    )
