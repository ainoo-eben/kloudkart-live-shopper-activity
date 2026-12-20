"""Kloud Kart's live shopper-activity pipeline: a Spark Structured Streaming job.

Watches the landing folder, picks up each CSV file as it lands, applies the
feed contract (feed_contract.py), and stores every micro-batch in PostgreSQL
through event_sink.write_batch: countable events, quarantined rows, and one
ingestion-log row per file. It keeps running until stopped. Files whose batch
has committed are moved to the archive folder, under their full original path
(archive/opt/kloudkart/landing/).

Start it (bash; PowerShell is the same without the MSYS_NO_PATHCONV prefix):
    MSYS_NO_PATHCONV=1 docker compose exec -e RUN_ID=<run id> spark \
        spark-submit /opt/kloudkart/jobs/stream_job.py

Restarting it resumes from its checkpoint: files already committed are not
read again, and a micro-batch that was in flight when the job died is re-run,
which the sink makes harmless.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import re
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from apply_schema import apply_schema
from database import connect_database
from event_sink import EVENT_COLUMNS, QUARANTINE_COLUMNS, FileSummary, write_batch
from feed_contract import (
    CATEGORY_BY_KEY,
    EVENT_ID_PATTERN,
    EVENT_TYPE_BY_SPELLING,
    QUARANTINE_REASONS,
    apply_contract,
    line_columns,
    split_fields,
)
from runtime import build_spark_session
from settings import ARCHIVE_DIR, CHECKPOINT_DIR, FEED_FILE_GLOB, LANDING_DIR, setup_logging

QUERY_NAME = "shopper_events_ingest"
CHECKPOINT_PATH = f"{CHECKPOINT_DIR}/{QUERY_NAME}"

# How often Spark looks for new files. Part of the 30-second budget: a file can
# wait up to one interval before its batch starts. 5 s keeps that wait to a
# sixth of the budget while the generator lands a file about every 3 s.
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "5 seconds")

# Caps one micro-batch after a backlog (job restart, re-upload). Smaller batches
# commit sooner, so freshness recovers in steps instead of one long batch. 100
# files is about 8,000 rows at today's feed (about 80 rows per file); the 46-file
# backlog after a 2-minute outage fit in one batch
# (run_20261215T2023Z_freshness_alert).
MAX_FILES_PER_TRIGGER = int(os.environ.get("MAX_FILES_PER_TRIGGER", "100"))

# Spark lists the whole landing folder on every trigger, at about 2.5 ms per file
# on Docker Desktop's shared folder (run_20261215T1839Z_latency_breakdown). Left
# to grow at one file every 3 s, that listing alone would pass 30 s within about
# 8 hours. So each file is moved to the archive once its batch has committed:
# the landing folder holds only files not yet stored, and the raw files are kept
# for replay and audit.
CLEAN_SOURCE = "archive"

RUN_ID = os.environ.get("RUN_ID") or f"run_{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%MZ}_stream"

log = logging.getLogger(QUERY_NAME)


class ProgressLogger(StreamingQueryListener):
    """Logs Spark's own timing of each micro-batch, so a slow batch shows which step was slow.

    durationMs splits a trigger into latestOffset (listing the landing folder),
    walCommit (recording the batch in the checkpoint), queryPlanning, addBatch
    (process_batch, including the database write) and triggerExecution (all of it).
    """

    def onQueryStarted(self, event) -> None:
        pass

    def onQueryProgress(self, event) -> None:
        progress = event.progress
        if progress.numInputRows:  # skip the empty polls between files
            log.info(
                "run=%s progress batch=%d input_rows=%d duration_ms=%s",
                RUN_ID,
                progress.batchId,
                progress.numInputRows,
                ",".join(f"{step}:{ms}" for step, ms in sorted(progress.durationMs.items())),
            )

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        pass


def read_landing_folder(spark) -> DataFrame:
    """The feed as an unbounded table of lines, with each line's file and landing time."""
    return (
        spark.readStream.option("maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
        .option("pathGlobFilter", FEED_FILE_GLOB)
        .option("cleanSource", CLEAN_SOURCE)
        .option("sourceArchiveDir", ARCHIVE_DIR)
        .text(LANDING_DIR)
        .transform(line_columns)
    )


def process_batch(lines: DataFrame, batch_id: int) -> None:
    """foreachBatch handler: apply the contract, then store the batch atomically."""
    batch_started_at = dt.datetime.now(dt.timezone.utc)
    fields = split_fields(lines).cache()
    try:
        files = [
            FileSummary(row.source_file, row.landed_at, row.data_rows)
            for row in fields.groupBy("source_file", "landed_at")
            .agg(F.sum((~F.col("is_header")).cast("int")).alias("data_rows"))
            .collect()
        ]
        if not files:
            return
        checked = apply_contract(fields.filter(~F.col("is_header")))
        events = checked.filter("quarantine_reason IS NULL").select(*EVENT_COLUMNS).collect()
        quarantined = (
            checked.filter("quarantine_reason IS NOT NULL")
            .withColumn("line_hash", F.sha2("raw_line", 256))
            .select(*QUARANTINE_COLUMNS)
            .collect()
        )
        rows_ready_at = dt.datetime.now(dt.timezone.utc)
        with connect_database() as connection:
            result = write_batch(connection, files, events, quarantined, RUN_ID, batch_id, batch_started_at)
        finished_at = dt.datetime.now(dt.timezone.utc)
        # spark_seconds: reading, cleaning and collecting the rows; write_seconds: the
        # PostgreSQL transaction (staging, inserts, scoreboard recount, file log).
        log.info(
            "run=%s batch=%d files=%d rows=%d inserted=%d duplicates=%d quarantined=%d windows=%d "
            "seconds=%.2f spark_seconds=%.2f write_seconds=%.2f",
            RUN_ID,
            batch_id,
            result.files,
            result.data_rows,
            result.inserted,
            result.duplicates,
            result.quarantined,
            result.windows_changed,
            (finished_at - batch_started_at).total_seconds(),
            (rows_ready_at - batch_started_at).total_seconds(),
            (finished_at - rows_ready_at).total_seconds(),
        )
    finally:
        fields.unpersist()


# The tables' CHECK lists must allow exactly what the feed contract produces. A
# value the contract emits but a table rejects would fail every retry of the
# same batch, stopping the job instead of quarantining the line.
CHECK_CONSTRAINTS = """
    SELECT conrelid::regclass::text, pg_get_constraintdef(oid)
    FROM pg_constraint
    WHERE connamespace = 'activity'::regnamespace AND contype = 'c'
"""
QUOTED_LITERAL = re.compile(r"'((?:[^']|'')*)'")


def contract_mismatches(connection) -> list[str]:
    """Each (table, column) whose CHECK list differs from the feed contract."""
    expected = {
        ("activity.shopper_events", "event_id"): {EVENT_ID_PATTERN},
        ("activity.shopper_events", "event_type"): set(EVENT_TYPE_BY_SPELLING.values()),
        ("activity.shopper_events", "category"): set(CATEGORY_BY_KEY.values()),
        ("activity.category_scoreboard", "category"): set(CATEGORY_BY_KEY.values()),
        ("activity.quarantined_rows", "quarantine_reason"): set(QUARANTINE_REASONS),
    }
    allowed: dict[tuple[str, str], set[str]] = {}
    for table, definition in connection.execute(CHECK_CONSTRAINTS):
        for key_table, column in expected:
            if table == key_table and definition.startswith(f"CHECK (({column} "):
                allowed[(table, column)] = {value.replace("''", "'") for value in QUOTED_LITERAL.findall(definition)}
    return [
        f"{table}.{column}: the table allows {sorted(allowed.get((table, column), []))}, the contract {sorted(values)}"
        for (table, column), values in expected.items()
        if allowed.get((table, column)) != values
    ]


def main() -> None:
    os.environ["TZ"] = "UTC"
    time.tzset()  # Python's naive datetimes from Spark are UTC (event_sink.as_utc)
    setup_logging()
    with connect_database() as connection:
        apply_schema(connection)
        mismatches = contract_mismatches(connection)
    if mismatches:
        raise SystemExit("the feed contract and the database disagree: " + "; ".join(mismatches))
    spark = build_spark_session(QUERY_NAME)
    spark.streams.addListener(ProgressLogger())
    log.info(
        "run=%s starting: landing=%s checkpoint=%s archive=%s trigger=%s max_files=%d",
        RUN_ID,
        LANDING_DIR,
        CHECKPOINT_PATH,
        ARCHIVE_DIR,
        TRIGGER_INTERVAL,
        MAX_FILES_PER_TRIGGER,
    )
    query = (
        read_landing_folder(spark)
        .writeStream.queryName(QUERY_NAME)
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
