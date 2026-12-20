"""Reconcile what the pipeline stored against what the feed delivered.

Read-only. Prints a markdown report:
- the feed itself against the file ingestion log: every file in the landing
  folder and the archive, its data rows counted here in plain Python
  (independently of Spark), compared file by file with what the pipeline logged;
- the file ingestion log's row balance (data rows = inserted + duplicates +
  quarantined), summed over every file; a CHECK constraint on the table
  already enforces it per file, so this gate is a second line of defence;
- that the stored tables hold exactly what the log says was inserted;
- unique events by type, with purchase revenue, and by Finance day (UTC);
- that every scoreboard window equals an independent recount of the event
  table, and that scoreboard totals per category equal the event table's;
- late data against the 30-minute settling threshold (ADR-003): events by how
  late they landed, and how many came after the threshold.

It can run while the feed is live. A file still in the landing folder that
landed less than the freshness target (30 s) ago has not missed anything yet:
it is reported as waiting, not as missing. Any other file of the feed that is
not in the log fails the check. A file committed after the folder listing
started may have landed after it, so it is reported as landed during the check.
Compare "events stored" before and after a replay or a crash to prove nothing
was counted twice.

    docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
"""

from __future__ import annotations

import csv
import sys
import time
from collections.abc import Callable
from pathlib import Path

import psycopg

from database import connect_database
from scoreboard import WINDOW_PARAMS, WINDOW_START_SQL
from settings import (
    ARCHIVED_LANDING_DIR,
    FEED_FILE_GLOB,
    FRESHNESS_TARGET_SECONDS,
    HEADER_FIRST_FIELD,
    LANDING_DIR,
    LINE_BREAK,
    PROMPT_ARRIVAL_SECONDS,
    SETTLED_AFTER_SECONDS,
)

FEED_FOLDERS = [Path(LANDING_DIR), Path(ARCHIVED_LANDING_DIR)]

FILE_LOG_TOTALS = """
    SELECT count(*)                         AS files,
           coalesce(sum(data_rows), 0)        AS data_rows,
           coalesce(sum(rows_inserted), 0)    AS inserted,
           coalesce(sum(rows_duplicate), 0)   AS duplicates,
           coalesce(sum(rows_quarantined), 0) AS quarantined
    FROM activity.file_ingestion_log
"""
STORED_VS_LOGGED = """
    SELECT (SELECT count(*) FROM activity.shopper_events)                     AS events_stored,
           (SELECT coalesce(sum(rows_inserted), 0) FROM activity.file_ingestion_log) AS events_logged,
           (SELECT count(*) FROM activity.quarantined_rows)                   AS quarantine_lines_stored,
           (SELECT coalesce(sum(rows_quarantined), 0) FROM activity.file_ingestion_log) AS quarantine_rows_logged,
           (SELECT count(*) FROM activity.shopper_events events
             WHERE NOT EXISTS (SELECT 1 FROM activity.file_ingestion_log logged
                                WHERE logged.source_file = events.source_file)) AS events_without_file_log
"""
EVENTS_BY_TYPE = """
    SELECT event_type,
           count(*)                                 AS events,
           sum(revenue_ghs)                         AS revenue_ghs,
           count(*) FILTER (WHERE quality_flags IS NOT NULL) AS flagged
    FROM activity.shopper_events
    GROUP BY event_type
    ORDER BY event_type
"""
PURCHASES_BY_DAY = """
    SELECT event_date,
           count(*)          AS purchases,
           sum(revenue_ghs)  AS revenue_ghs,
           count(*) FILTER (WHERE revenue_ghs IS NULL) AS purchases_without_revenue
    FROM activity.shopper_events
    WHERE event_type = 'purchase'
    GROUP BY event_date
    ORDER BY event_date
"""
SCOREBOARD_TOTALS = """
    WITH board AS (
        SELECT category, sum(view_count) AS views, sum(cart_count) AS carts, sum(purchase_count) AS purchases
        FROM activity.category_scoreboard GROUP BY category
    ), events AS (
        SELECT category,
               count(*) FILTER (WHERE event_type = 'view')        AS views,
               count(*) FILTER (WHERE event_type = 'add_to_cart') AS carts,
               count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
        FROM activity.shopper_events GROUP BY category
    )
    SELECT coalesce(board.category, events.category) AS category,
           board.views AS board_views, events.views AS event_views,
           board.carts AS board_carts, events.carts AS event_carts,
           board.purchases AS board_purchases, events.purchases AS event_purchases
    FROM board FULL JOIN events ON board.category = events.category
    ORDER BY category
"""
# Recounted with the scoreboard's own window definition (scoreboard.py), so an
# empty or wrongly sized scoreboard shows up as mismatches, never as "0 of 0".
SCOREBOARD_MISMATCHES = f"""
    WITH recount AS (
        SELECT category,
               {WINDOW_START_SQL} AS window_start,
               count(*) FILTER (WHERE event_type = 'view')        AS views,
               count(*) FILTER (WHERE event_type = 'add_to_cart') AS carts,
               count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
        FROM activity.shopper_events
        GROUP BY category, window_start
    )
    SELECT count(*) AS windows_checked,
           count(*) FILTER (WHERE board.category IS NULL OR recount.category IS NULL
                               OR (board.view_count, board.cart_count, board.purchase_count)
                                  IS DISTINCT FROM (recount.views, recount.carts, recount.purchases)
                           ) AS windows_not_matching
    FROM activity.category_scoreboard AS board
    FULL JOIN recount ON board.category = recount.category AND board.window_start = recount.window_start
"""
FEED_AGAINST_LOG = """
    WITH feed AS (
        SELECT * FROM unnest(%(names)s::text[], %(rows)s::bigint[]) AS file(source_file, data_rows)
    )
    SELECT (SELECT count(*) FROM feed)                                   AS files_in_feed,
           (SELECT coalesce(sum(data_rows), 0) FROM feed)                AS data_rows_in_feed,
           (SELECT count(*) FROM activity.file_ingestion_log)            AS files_logged,
           (SELECT coalesce(sum(data_rows), 0) FROM activity.file_ingestion_log) AS data_rows_logged,
           (SELECT count(*) FROM feed WHERE NOT EXISTS (
                SELECT 1 FROM activity.file_ingestion_log logged
                 WHERE logged.source_file = feed.source_file)
               AND source_file <> ALL(%(waiting)s::text[]))                AS feed_files_not_logged,
           (SELECT count(*) FROM feed WHERE NOT EXISTS (
                SELECT 1 FROM activity.file_ingestion_log logged
                 WHERE logged.source_file = feed.source_file)
               AND source_file = ANY(%(waiting)s::text[]))                 AS files_waiting_within_target,
           (SELECT count(*) FROM activity.file_ingestion_log logged
             WHERE logged.committed_at < %(listed_at)s AND NOT EXISTS (
                SELECT 1 FROM feed WHERE feed.source_file = logged.source_file)) AS logged_files_not_in_feed,
           (SELECT count(*) FROM activity.file_ingestion_log logged
             WHERE logged.committed_at >= %(listed_at)s AND NOT EXISTS (
                SELECT 1 FROM feed WHERE feed.source_file = logged.source_file)) AS files_landed_during_check,
           (SELECT count(*) FROM feed JOIN activity.file_ingestion_log logged USING (source_file)
             WHERE logged.data_rows <> feed.data_rows)                     AS files_with_different_rows
"""
# Events by lateness against prompt arrival and the settling threshold
# (ADR-003): events after the threshold are still counted, and reported here.
EVENTS_BY_LATENESS = f"""
    SELECT CASE WHEN landed_at - event_time <= make_interval(secs => %(prompt_s)s)
                     THEN '1. within {PROMPT_ARRIVAL_SECONDS:g} s'
                WHEN landed_at - event_time <= make_interval(secs => %(settled_s)s)
                     THEN '2. within the settling threshold'
                ELSE '3. after the threshold: a late correction' END AS lateness,
           count(*)                                         AS events,
           count(*) FILTER (WHERE event_type = 'purchase')  AS purchases,
           coalesce(sum(revenue_ghs), 0)                    AS revenue_ghs,
           count(*) FILTER (WHERE (landed_at AT TIME ZONE 'UTC')::date > event_date) AS landed_on_a_later_day
    FROM activity.shopper_events
    GROUP BY lateness
    ORDER BY lateness
"""
QUARANTINE_BY_REASON = """
    SELECT quarantine_reason, count(*) AS lines
    FROM activity.quarantined_rows
    GROUP BY quarantine_reason
    ORDER BY lines DESC
"""

Rows = list[dict[str, object]]


def zero(*columns: str) -> Callable[[Rows], list[str]]:
    """Gate: each named column must be 0 in every row."""
    return lambda rows: [f"{column} = {row[column]}" for row in rows for column in columns if row[column] != 0]


def equal(*pairs: tuple[str, str]) -> Callable[[Rows], list[str]]:
    """Gate: each pair of columns must be equal in every row."""
    return lambda rows: [
        f"{row.get('category', '')} {left} = {row[left]} but {right} = {row[right]}".strip()
        for row in rows
        for left, right in pairs
        if row[left] != row[right]
    ]


def balanced(rows: Rows) -> list[str]:
    """Gate: every logged data row is inserted, a duplicate or quarantined."""
    return [
        f"data_rows {row['data_rows']} != inserted + duplicates + quarantined"
        for row in rows
        if row["data_rows"] != row["inserted"] + row["duplicates"] + row["quarantined"]
    ]


def report_only(rows: Rows) -> list[str]:
    return []


FEED_AGAINST_LOG_GATE = zero("feed_files_not_logged", "logged_files_not_in_feed", "files_with_different_rows")
# (title, query, gate). A gate returns what is wrong; any failure exits 1.
SECTIONS = [
    (
        "File ingestion log: data rows = inserted + duplicates + quarantined (also a CHECK on the table)",
        FILE_LOG_TOTALS,
        balanced,
    ),
    (
        "Stored tables against the log (a repeated quarantined line is stored once, logged per arrival)",
        STORED_VS_LOGGED,
        lambda rows: equal(("events_stored", "events_logged"))(rows) + zero("events_without_file_log")(rows),
    ),
    ("Unique events by type", EVENTS_BY_TYPE, report_only),
    ("Purchases by Finance day (UTC event date)", PURCHASES_BY_DAY, report_only),
    (
        "Scoreboard totals against the event table, per category",
        SCOREBOARD_TOTALS,
        equal(("board_views", "event_views"), ("board_carts", "event_carts"), ("board_purchases", "event_purchases")),
    ),
    (
        "Scoreboard windows that differ from a fresh recount of the event table",
        SCOREBOARD_MISMATCHES,
        zero("windows_not_matching"),
    ),
    ("Events by lateness (landed time minus event time)", EVENTS_BY_LATENESS, report_only),
    ("Quarantined lines by reason", QUARANTINE_BY_REASON, report_only),
]
QUERY_PARAMETERS = {
    **WINDOW_PARAMS,
    "prompt_s": PROMPT_ARRIVAL_SECONDS,
    "settled_s": SETTLED_AFTER_SECONDS,
}


def count_feed_rows() -> tuple[dict[str, int], list[str]]:
    """Data rows per feed file, counted the way the pipeline reads them, and the files still within the target.

    A data row is a non-blank line whose first CSV field is not the header's
    "event_id". The count does not depend on Spark or on the feed contract.
    The second result names the files in the landing folder that landed less
    than FRESHNESS_TARGET_SECONDS ago: the job may not have stored them yet
    without anything being wrong. The landing folder is listed before the
    archive, so a file the job archives during the listing is read there.
    """
    rows = {}
    within_target = []
    for folder in FEED_FOLDERS:
        for path in folder.glob(FEED_FILE_GLOB):
            try:
                text = path.read_text(encoding="utf-8")
                age_s = time.time() - path.stat().st_mtime
            except FileNotFoundError:
                continue  # archived by the job after the listing: counted from the archive
            lines = [line for line in LINE_BREAK.split(text) if line.strip(" ")]
            rows[path.name] = sum(1 for line in lines if next(csv.reader([line]), [""])[0] != HEADER_FIRST_FIELD)
            if folder == Path(LANDING_DIR) and age_s < FRESHNESS_TARGET_SECONDS:
                within_target.append(path.name)
    return rows, within_target


def print_table(
    connection: psycopg.Connection, title: str, sql: str, parameters: dict[str, object] | None = None
) -> Rows:
    """Run one read-only query, print its result as a markdown table, and return its rows."""
    cursor = connection.execute(sql, parameters)
    columns = [column.name for column in cursor.description]
    rows = cursor.fetchall()
    print(f"\n### {title}\n")
    print("| " + " | ".join(columns) + " |")
    print("|" + "---|" * len(columns))
    for row in rows:
        print("| " + " | ".join("" if value is None else str(value) for value in row) + " |")
    return [dict(zip(columns, row)) for row in rows]


def main() -> None:
    print("# Reconciliation")
    with connect_database() as connection:
        # The database's clock when the folder listing starts: a file the job
        # commits after this may have landed after the listing, so it is
        # reported, not failed (files_landed_during_check).
        listed_at = connection.execute("SELECT clock_timestamp()").fetchone()[0]
        feed, within_target = count_feed_rows()
        rows = print_table(
            connection,
            "The feed against the file ingestion log (files in landing and archive)",
            FEED_AGAINST_LOG,
            {"names": list(feed), "rows": list(feed.values()), "waiting": within_target, "listed_at": listed_at},
        )
        failures = FEED_AGAINST_LOG_GATE(rows)
        for title, sql, gate in SECTIONS:
            failures += gate(print_table(connection, title, sql, QUERY_PARAMETERS))
    print("\n### Result\n")
    if failures:
        print("FAILED: " + "; ".join(failures))
        sys.exit(1)
    print("PASSED: every gated check above matches.")


if __name__ == "__main__":
    main()
