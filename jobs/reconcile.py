"""Reconcile what the pipeline stored against what the feed delivered.

Read-only. Prints a markdown report:
- the feed itself against the file ingestion log: every file in the landing
  folder and the archive, its data rows counted here in plain Python
  (independently of Spark), compared file by file with what the pipeline logged;
- the file ingestion log's row balance (data rows = inserted + duplicates +
  quarantined), summed over every file;
- that the stored tables hold exactly what the log says was inserted;
- unique events by type, with purchase revenue, and by Finance day (UTC);
- that every scoreboard window equals an independent recount of the event
  table, and that scoreboard totals per category equal the event table's;
- late data against the 30-minute settling threshold (ADR-003): events by how
  late they landed, and how many came after the threshold.

Run it when the job has caught up (no file waiting), so that every file in the
feed should be in the log. Compare "events stored" before and after a replay or
a crash to prove nothing was counted twice.

    docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
"""

from __future__ import annotations

import csv
import os
import re
from pathlib import Path

import psycopg

from database import connect_database

LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", "/opt/kloudkart/archive")
# Spark archives a file under its full original path (stream_job.py, cleanSource).
FEED_FOLDERS = [Path(LANDING_DIR), Path(ARCHIVE_DIR + LANDING_DIR)]
FEED_FILE_GLOB = "events_*.csv"
HEADER_FIRST_FIELD = "event_id"
LINE_BREAK = re.compile(r"\r\n|\r|\n")  # the line breaks Spark's text reader splits on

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
SCOREBOARD_MISMATCHES = """
    WITH recount AS (
        SELECT category,
               date_bin(window_end - window_start, event_time, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS window_start,
               count(*) FILTER (WHERE event_type = 'view')        AS views,
               count(*) FILTER (WHERE event_type = 'add_to_cart') AS carts,
               count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
        FROM activity.shopper_events
        CROSS JOIN (SELECT window_start, window_end FROM activity.category_scoreboard LIMIT 1) AS size
        GROUP BY 1, 2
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
                 WHERE logged.source_file = feed.source_file))             AS feed_files_not_logged,
           (SELECT count(*) FROM activity.file_ingestion_log logged WHERE NOT EXISTS (
                SELECT 1 FROM feed WHERE feed.source_file = logged.source_file)) AS logged_files_not_in_feed,
           (SELECT count(*) FROM feed JOIN activity.file_ingestion_log logged USING (source_file)
             WHERE logged.data_rows <> feed.data_rows)                     AS files_with_different_rows
"""
# A scoreboard minute is settled 30 minutes after it ends (ADR-003). Events
# later than that are still counted; this query reports them.
SETTLED_AFTER = "30 minutes"
EVENTS_BY_LATENESS = """
    SELECT CASE WHEN landed_at - event_time <= interval '30 seconds' THEN '1. within 30 s'
                WHEN landed_at - event_time <= %(settled_after)s::interval THEN '2. within the settling threshold'
                ELSE '3. after the threshold: a late correction' END AS lateness,
           count(*)                                         AS events,
           count(*) FILTER (WHERE event_type = 'purchase')  AS purchases,
           coalesce(sum(revenue_ghs), 0)                    AS revenue_ghs,
           count(*) FILTER (WHERE event_date <> (landed_at AT TIME ZONE 'UTC')::date) AS landed_on_a_later_day
    FROM activity.shopper_events
    GROUP BY 1
    ORDER BY 1
"""
QUARANTINE_BY_REASON = """
    SELECT quarantine_reason, count(*) AS lines
    FROM activity.quarantined_rows
    GROUP BY quarantine_reason
    ORDER BY lines DESC
"""

SECTIONS = [
    ("File ingestion log: data rows = inserted + duplicates + quarantined", FILE_LOG_TOTALS),
    ("Stored tables against the log", STORED_VS_LOGGED),
    ("Unique events by type", EVENTS_BY_TYPE),
    ("Purchases by Finance day (UTC event date)", PURCHASES_BY_DAY),
    ("Scoreboard totals against the event table, per category", SCOREBOARD_TOTALS),
    ("Scoreboard windows that differ from a fresh recount of the event table", SCOREBOARD_MISMATCHES),
    ("Events by lateness (landed time minus event time)", EVENTS_BY_LATENESS),
    ("Quarantined lines by reason", QUARANTINE_BY_REASON),
]


def count_feed_rows() -> dict[str, int]:
    """Data rows per feed file, counted the way the pipeline reads them.

    A data row is a non-blank line whose first CSV field is not the header's
    "event_id". The count does not depend on Spark or on the feed contract.
    """
    rows = {}
    for folder in FEED_FOLDERS:
        for path in folder.glob(FEED_FILE_GLOB):
            lines = [line for line in LINE_BREAK.split(path.read_text(encoding="utf-8")) if line.strip(" ")]
            rows[path.name] = sum(1 for line in lines
                                  if next(csv.reader([line]), [""])[0] != HEADER_FIRST_FIELD)
    return rows


def print_table(connection: psycopg.Connection, title: str, sql: str,
                parameters: dict[str, object] | None = None) -> None:
    """Run one read-only query and print its result as a markdown table."""
    cursor = connection.execute(sql, parameters)
    columns = [column.name for column in cursor.description]
    print(f"\n### {title}\n")
    print("| " + " | ".join(columns) + " |")
    print("|" + "---|" * len(columns))
    for row in cursor.fetchall():
        print("| " + " | ".join("" if value is None else str(value) for value in row) + " |")


def main() -> None:
    print("# Reconciliation")
    feed = count_feed_rows()
    with connect_database() as connection:
        print_table(connection, "The feed against the file ingestion log (files in landing and archive)",
                    FEED_AGAINST_LOG, {"names": list(feed), "rows": list(feed.values())})
        for title, sql in SECTIONS:
            print_table(connection, title, sql, {"settled_after": SETTLED_AFTER})


if __name__ == "__main__":
    main()
