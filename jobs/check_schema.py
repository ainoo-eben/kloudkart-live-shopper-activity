"""Prove the schema's duplicate-safety and constraints against the live database.

The checks exercise the tables' keys and constraints directly, and the
scoreboard through the pipeline's own recount (scoreboard.refresh_windows).
Every check runs inside one transaction that is rolled back at the end, so the
tables are left exactly as they were. Exits non-zero if any check fails.

    docker compose exec spark python3 /opt/kloudkart/jobs/check_schema.py
"""

from __future__ import annotations

import datetime as dt
import sys
from collections.abc import Callable

import psycopg
from psycopg import errors

from apply_schema import apply_schema
from database import connect_database
from scoreboard import SCOREBOARD_WINDOW, refresh_windows

TEST_RUN_ID = "schema_check"
TEST_FILE = "events_999999_schema_check.csv"
TEST_EVENT_ID = "e-00000000000aa"

INSERT_EVENT = """
    INSERT INTO activity.shopper_events
        (event_id, event_time, event_type, category, quantity, unit_price_ghs,
         source_file, landed_at, run_id, batch_id)
    VALUES (%(event_id)s, %(event_time)s, %(event_type)s, %(category)s, %(quantity)s,
            %(unit_price_ghs)s, %(source_file)s, now(), %(run_id)s, 0)
    ON CONFLICT (event_id) DO NOTHING
"""
VALID_PURCHASE = {
    "event_id": TEST_EVENT_ID,
    "event_time": "2026-12-15 23:59:30+00",
    "event_type": "purchase",
    "category": "Fashion",
    "quantity": 2,
    "unit_price_ghs": "120.50",
    "source_file": TEST_FILE,
    "run_id": TEST_RUN_ID,
}
# The one-minute window that holds VALID_PURCHASE (scoreboard.SCOREBOARD_WINDOW).
TEST_WINDOW = ("Fashion", dt.datetime(2026, 12, 15, 23, 59, tzinfo=dt.timezone.utc))
INSERT_FILE_LOG = """
    INSERT INTO activity.file_ingestion_log
        (source_file, landed_at, data_rows, rows_inserted, rows_duplicate, rows_quarantined,
         run_id, batch_id, batch_started_at)
    VALUES (%(source_file)s, now(), %(data_rows)s, 70, 5, 5, %(run_id)s, 0, now())
    ON CONFLICT (source_file) DO NOTHING
"""


def _count(connection: psycopg.Connection, sql: str, params: dict | None = None) -> int:
    return connection.execute(sql, params).fetchone()[0]


def _rejected(connection: psycopg.Connection, sql: str, params: dict, expected: type[Exception]) -> bool:
    """True when the statement fails with the expected error; the failure is contained."""
    try:
        with connection.transaction():
            connection.execute(sql, params)
    except expected:
        return True
    return False


def check_event_inserted_once(connection: psycopg.Connection) -> bool:
    first = connection.execute(INSERT_EVENT, VALID_PURCHASE).rowcount
    second = connection.execute(INSERT_EVENT, VALID_PURCHASE).rowcount
    stored = _count(connection, "SELECT count(*) FROM activity.shopper_events WHERE event_id = %s", (TEST_EVENT_ID,))
    return (first, second, stored) == (1, 0, 1)


def check_generated_columns(connection: psycopg.Connection) -> bool:
    event_date, revenue = connection.execute(
        "SELECT event_date::text, revenue_ghs::text FROM activity.shopper_events WHERE event_id = %s",
        (TEST_EVENT_ID,),
    ).fetchone()
    return event_date == "2026-12-15" and revenue == "241.00"


def check_event_constraints(connection: psycopg.Connection) -> bool:
    bad_values = [
        ({"event_id": "e-00000000000ab", "event_type": "refund"}, errors.CheckViolation),
        ({"event_id": "e-00000000000ac", "category": "Toys"}, errors.CheckViolation),
        ({"event_id": "e-00000000000ad", "quantity": 0}, errors.CheckViolation),
        ({"event_id": "e-00000000000ae", "unit_price_ghs": "-1.00"}, errors.CheckViolation),
        ({"event_id": "not-an-event-id"}, errors.CheckViolation),
        ({"event_id": "e-00000000000af", "event_time": None}, errors.NotNullViolation),
    ]
    return all(
        _rejected(connection, INSERT_EVENT, {**VALID_PURCHASE, **override}, expected)
        for override, expected in bad_values
    )


def check_quarantine_once(connection: psycopg.Connection) -> bool:
    insert = """
        INSERT INTO activity.quarantined_rows
            (source_file, line_hash, raw_line, quarantine_reason, landed_at, run_id, batch_id)
        VALUES (%s, encode(sha256(%s::bytea), 'hex'), %s, 'truncated_row', now(), %s, 0)
        ON CONFLICT (line_hash) DO NOTHING
    """
    line = "e-00000000000aa,2026-12-15 10:00:00,s-1"
    # The same bad line replayed, then re-uploaded under another file name.
    for source_file in (TEST_FILE, TEST_FILE, TEST_FILE + ".reuploaded"):
        connection.execute(insert, (source_file, line, line, TEST_RUN_ID))
    unknown_reason = _rejected(
        connection,
        insert.replace("'truncated_row'", "'made_up_reason'"),
        (TEST_FILE, line + ",other", line + ",other", TEST_RUN_ID),
        errors.CheckViolation,
    )
    stored = _count(
        connection,
        "SELECT count(*) FROM activity.quarantined_rows WHERE line_hash = encode(sha256(%s::bytea), 'hex')",
        (line,),
    )
    return stored == 1 and unknown_reason


def check_scoreboard_recount(connection: psycopg.Connection) -> bool:
    """The pipeline's recount, run twice for the test event's window.

    Same absolute counts both times; the second run changes nothing.
    """
    category, window_start = TEST_WINDOW
    with connection.cursor() as cursor:
        refresh_windows(cursor, {TEST_WINDOW})
        changed_on_rerun = refresh_windows(cursor, {TEST_WINDOW})
    board = connection.execute(
        "SELECT view_count, cart_count, purchase_count FROM activity.category_scoreboard "
        "WHERE category = %s AND window_start = %s",
        (category, window_start),
    ).fetchone()
    recount = connection.execute(
        "SELECT count(*) FILTER (WHERE event_type = 'view'), count(*) FILTER (WHERE event_type = 'add_to_cart'), "
        "count(*) FILTER (WHERE event_type = 'purchase') FROM activity.shopper_events "
        "WHERE category = %s AND event_time >= %s AND event_time < %s + %s::interval",
        (category, window_start, window_start, SCOREBOARD_WINDOW),
    ).fetchone()
    return changed_on_rerun == 0 and board == recount and board[2] >= 1


def check_file_log(connection: psycopg.Connection) -> bool:
    params = {"source_file": TEST_FILE, "data_rows": 80, "run_id": TEST_RUN_ID}
    first = connection.execute(INSERT_FILE_LOG, params).rowcount
    replay = connection.execute(INSERT_FILE_LOG, params).rowcount
    unbalanced = _rejected(
        connection, INSERT_FILE_LOG, {**params, "source_file": TEST_FILE + ".x", "data_rows": 81}, errors.CheckViolation
    )
    return (first, replay) == (1, 0) and unbalanced


CHECKS: list[tuple[str, Callable[[psycopg.Connection], bool]]] = [
    ("an event inserted twice is stored once", check_event_inserted_once),
    ("event_date is the UTC date and revenue is quantity x price", check_generated_columns),
    ("invalid type, category, quantity, price, id and missing time are rejected", check_event_constraints),
    ("a quarantined line replayed or re-uploaded is stored once; unknown reasons are rejected", check_quarantine_once),
    ("a scoreboard window recounted twice keeps the same absolute counts", check_scoreboard_recount),
    ("a file logged twice keeps its first row; unbalanced counts are rejected", check_file_log),
]


def main() -> int:
    failures = 0
    with connect_database() as connection:
        apply_schema(connection)
        with connection.transaction(force_rollback=True):
            for description, check in CHECKS:
                passed = check(connection)
                failures += not passed
                print(f"{'PASS' if passed else 'FAIL'}  {description}")
    print(f"\n{len(CHECKS) - failures} of {len(CHECKS)} checks passed; all test rows rolled back.")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
