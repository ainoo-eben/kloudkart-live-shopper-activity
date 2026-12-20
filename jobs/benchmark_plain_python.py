"""Benchmark the simpler design: the feed contract in plain Python, one process, no Spark.

Measures what would replace Spark's share of each micro-batch in a design
without Spark: read each file, split it into fields, and apply the feed
contract (same constants as feed_contract.py) row by row in plain Python, on one
core. The database write is not measured here: it would be the same SQL as the
Spark design's (event_sink.py), whose cost the load test already measured.

Fidelity check: for the files benchmarked, the data rows it counts and the rows
it quarantines must equal what the pipeline logged for the same files
(activity.file_ingestion_log); otherwise it exits 1, because a benchmark of
different rules would measure the wrong thing.

Read-only. Runs under spark-submit only so that feed_contract's constants import;
the benchmark itself uses no Spark. The optional argument limits the run to the
first N archived files (by name); without it, every archived file is read:
    docker compose exec spark spark-submit /opt/kloudkart/jobs/benchmark_plain_python.py [file count]
"""

from __future__ import annotations

import csv
import datetime as dt
import re
import sys
import time
from pathlib import Path

from database import connect_database
from feed_contract import (
    CATEGORY_BY_KEY,
    CEDIS_PATTERN,
    EPOCH_MILLIS_PATTERN,
    EVENT_ID_PATTERN,
    EVENT_TYPE_BY_SPELLING,
    EXPECTED_FIELD_COUNT,
    FUTURE_TOLERANCE_SECONDS,
    MAX_FIELD_COUNT,
    PESEWAS_PATTERN,
    PESEWAS_PER_CEDI,
)
from settings import ARCHIVED_LANDING_DIR, FEED_FILE_GLOB, HEADER_FIRST_FIELD, LINE_BREAK

# Python spellings of feed_contract.TEXT_TIME_FORMATS, in the same order.
PYTHON_TIME_FORMATS = ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"]
EVENT_ID = re.compile(EVENT_ID_PATTERN)
EPOCH_MILLIS = re.compile(EPOCH_MILLIS_PATTERN)
CEDIS = re.compile(CEDIS_PATTERN)
PESEWAS = re.compile(PESEWAS_PATTERN)
SPACES = re.compile(r"\s+")


def parse_time(raw: str) -> dt.datetime | None:
    raw = raw.strip()
    if EPOCH_MILLIS.match(raw):
        return dt.datetime.fromtimestamp(int(raw) / 1000, dt.timezone.utc)
    for layout in PYTHON_TIME_FORMATS:
        try:
            parsed = dt.datetime.strptime(raw, layout)
        except ValueError:
            continue
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)
    return None


def check_row(fields: list[str], landed_at: dt.datetime) -> tuple[str | None, tuple | None]:
    """(quarantine reason, typed event): the same quarantine rules, in the same order, as apply_contract.

    The optional text fields (session, device, city) are kept as read, not trimmed
    or blanked to NULL as the pipeline does: that changes no count, and counts are
    what the fidelity check compares.
    """
    if len(fields) < EXPECTED_FIELD_COUNT:
        return "truncated_row", None
    if len(fields) > MAX_FIELD_COUNT:
        return "too_many_fields", None
    (
        event_id,
        raw_time,
        session_id,
        customer_id,
        product_id,
        raw_category,
        raw_type,
        raw_quantity,
        raw_price,
        currency,
        device,
        city,
    ) = fields[:EXPECTED_FIELD_COUNT]
    if not EVENT_ID.match(event_id.strip()):
        return "invalid_event_id", None
    event_time = parse_time(raw_time)
    if event_time is None:
        return "invalid_event_time", None
    if event_time > landed_at + dt.timedelta(seconds=FUTURE_TOLERANCE_SECONDS):
        return "event_time_in_future", None
    event_type = EVENT_TYPE_BY_SPELLING.get(raw_type.strip().lower())
    if event_type is None:
        return "unknown_event_type", None
    category = CATEGORY_BY_KEY.get(SPACES.sub(" ", raw_category.strip().lower().replace("&", "and")))
    if category is None:
        return "unknown_category", None
    price, currency = raw_price.strip(), currency.strip()
    if currency == "GHS" and CEDIS.match(price):
        unit_price = float(price)
    elif currency == "GHp" and PESEWAS.match(price):
        unit_price = int(price) / PESEWAS_PER_CEDI
    else:
        unit_price = None
    try:
        quantity = int(raw_quantity.strip())
    except ValueError:
        quantity = None
    quantity = quantity if quantity is not None and quantity > 0 else None
    return None, (
        event_id.strip(),
        event_time,
        event_type,
        category,
        session_id or None,
        customer_id or None,
        product_id or None,
        quantity,
        unit_price,
        device,
        city,
    )


def main() -> None:
    sample_size = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    files = sorted(Path(ARCHIVED_LANDING_DIR).glob(FEED_FILE_GLOB))[: sample_size or None]
    started = time.perf_counter()
    rows = quarantined = 0
    for path in files:
        landed_at = dt.datetime.fromtimestamp(path.stat().st_mtime, dt.timezone.utc)
        for line in LINE_BREAK.split(path.read_text(encoding="utf-8")):
            if not line.strip(" "):
                continue
            fields = next(csv.reader([line]))
            if fields[0] == HEADER_FIRST_FIELD:
                continue
            rows += 1
            reason, _ = check_row(fields, landed_at)
            quarantined += reason is not None
    seconds = time.perf_counter() - started
    with connect_database() as connection:
        logged = connection.execute(
            "SELECT coalesce(sum(data_rows), 0), coalesce(sum(rows_quarantined), 0) FROM activity.file_ingestion_log "
            "WHERE source_file = ANY(%(names)s)",
            {"names": [path.name for path in files]},
        ).fetchone()
    print(
        f"files: {len(files)}; data rows: {rows} (pipeline logged {logged[0]}); "
        f"quarantined: {quarantined} (pipeline quarantined {logged[1]})"
    )
    print(f"plain Python, one process: {seconds:.2f} s, {rows / seconds:,.0f} rows/s")
    if (rows, quarantined) != tuple(logged):
        sys.exit("FAILED: the plain-Python rules disagree with the pipeline for these files")


if __name__ == "__main__":
    main()
