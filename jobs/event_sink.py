"""Write one micro-batch to PostgreSQL, duplicate-safely, in one transaction.

Called from the streaming job's foreachBatch. For each micro-batch it stores:
- every countable event in activity.shopper_events, first copy of an id wins;
- the scoreboard windows that gained new events, recounted from the event
  table (scoreboard.py);
- every uncountable row in activity.quarantined_rows, verbatim with its reason;
- one row per file in activity.file_ingestion_log, written last.

Why one transaction: if the job dies mid-write, PostgreSQL rolls the whole
batch back, and Spark re-runs the same batch on restart. Why that re-run is
harmless: every insert skips rows whose key already exists and the scoreboard
is recounted, never added to, so writing a batch twice leaves the tables
exactly as writing it once.

Rows are brought to the driver and sent with COPY. Micro-batches here are
small (about 80 rows per file, a few files per batch); this choice is revisited
in the load test, where batch size grows.
"""

from __future__ import annotations

import datetime as dt
from collections import Counter
from dataclasses import dataclass

import psycopg
from pyspark.sql import Row

from scoreboard import WINDOW_PARAMS, WINDOW_START_SQL, refresh_windows

EVENT_COLUMNS = [
    "event_id",
    "event_time",
    "event_type",
    "category",
    "session_id",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "device",
    "city",
    "quality_flags",
    "source_file",
    "landed_at",
]
QUARANTINE_COLUMNS = ["source_file", "line_hash", "raw_line", "quarantine_reason", "event_id", "landed_at"]
TIMESTAMP_COLUMNS = {"event_time", "landed_at"}

CREATE_STAGING = """
    CREATE TEMP TABLE staged_events (
        event_id text, event_time timestamptz, event_type text, category text,
        session_id text, customer_id text, product_id text, quantity integer,
        unit_price_ghs numeric(12,2), device text, city text, quality_flags text,
        source_file text, landed_at timestamptz
    ) ON COMMIT DROP;
    CREATE TEMP TABLE staged_quarantine (
        source_file text, line_hash text, raw_line text, quarantine_reason text,
        event_id text, landed_at timestamptz
    ) ON COMMIT DROP;
"""
_event_list = ", ".join(EVENT_COLUMNS)
# DISTINCT ON keeps one copy per id inside the batch: the earliest-landed file
# wins, so a re-sent copy never displaces the original (data_findings F-03).
INSERT_EVENTS = f"""
    INSERT INTO activity.shopper_events ({_event_list}, run_id, batch_id)
    SELECT DISTINCT ON (event_id) {_event_list}, %(run_id)s, %(batch_id)s
    FROM staged_events
    ORDER BY event_id, landed_at, source_file
    ON CONFLICT (event_id) DO NOTHING
    RETURNING source_file, category, {WINDOW_START_SQL} AS window_start
"""
_quarantine_list = ", ".join(QUARANTINE_COLUMNS)
INSERT_QUARANTINE = f"""
    INSERT INTO activity.quarantined_rows ({_quarantine_list}, run_id, batch_id)
    SELECT DISTINCT ON (line_hash) {_quarantine_list}, %(run_id)s, %(batch_id)s
    FROM staged_quarantine
    ORDER BY line_hash, landed_at, source_file
    ON CONFLICT (line_hash) DO NOTHING
"""
INSERT_FILE_LOG = """
    INSERT INTO activity.file_ingestion_log
        (source_file, landed_at, data_rows, rows_inserted, rows_duplicate, rows_quarantined,
         run_id, batch_id, batch_started_at)
    VALUES (%(source_file)s, %(landed_at)s, %(data_rows)s, %(rows_inserted)s, %(rows_duplicate)s,
            %(rows_quarantined)s, %(run_id)s, %(batch_id)s, %(batch_started_at)s)
    ON CONFLICT (source_file) DO NOTHING
"""


@dataclass(frozen=True)
class FileSummary:
    source_file: str
    landed_at: dt.datetime
    data_rows: int


@dataclass(frozen=True)
class BatchResult:
    files: int
    data_rows: int
    inserted: int
    duplicates: int
    quarantined: int
    windows_changed: int


def as_utc(value: dt.datetime | None) -> dt.datetime | None:
    """Spark hands timestamps to Python as naive UTC (the job pins TZ=UTC)."""
    return None if value is None else value.replace(tzinfo=dt.timezone.utc)


def _copy_rows(cursor: psycopg.Cursor, table: str, columns: list[str], rows: list[Row]) -> None:
    with cursor.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row([as_utc(row[name]) if name in TIMESTAMP_COLUMNS else row[name] for name in columns])


def write_batch(
    connection: psycopg.Connection,
    files: list[FileSummary],
    events: list[Row],
    quarantined: list[Row],
    run_id: str,
    batch_id: int,
    batch_started_at: dt.datetime,
) -> BatchResult:
    """Store one micro-batch atomically and return its counts."""
    keys = {"run_id": run_id, "batch_id": batch_id}
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute(CREATE_STAGING)
        _copy_rows(cursor, "staged_events", EVENT_COLUMNS, events)
        _copy_rows(cursor, "staged_quarantine", QUARANTINE_COLUMNS, quarantined)
        cursor.execute(INSERT_EVENTS, {**keys, **WINDOW_PARAMS})
        inserted_rows = cursor.fetchall()
        inserted_by_file = Counter(source_file for source_file, _, _ in inserted_rows)
        # Only windows that gained a new event are recounted: duplicates and
        # re-sends insert nothing, so they cannot move the scoreboard.
        windows_changed = refresh_windows(cursor, {(category, start) for _, category, start in inserted_rows})
        cursor.execute(INSERT_QUARANTINE, keys)
        countable_by_file = Counter(row["source_file"] for row in events)
        quarantined_by_file = Counter(row["source_file"] for row in quarantined)
        # Written last, so committed_at (clock_timestamp at insert) is within
        # milliseconds of the commit that makes the file's rows queryable.
        cursor.executemany(
            INSERT_FILE_LOG,
            [
                {
                    **keys,
                    "source_file": summary.source_file,
                    "landed_at": as_utc(summary.landed_at),
                    "data_rows": summary.data_rows,
                    "rows_inserted": inserted_by_file[summary.source_file],
                    "rows_duplicate": countable_by_file[summary.source_file] - inserted_by_file[summary.source_file],
                    "rows_quarantined": quarantined_by_file[summary.source_file],
                    "batch_started_at": batch_started_at,
                }
                for summary in files
            ],
        )
    return BatchResult(
        files=len(files),
        data_rows=sum(summary.data_rows for summary in files),
        inserted=len(inserted_rows),
        duplicates=len(events) - len(inserted_rows),
        quarantined=len(quarantined),
        windows_changed=windows_changed,
    )
