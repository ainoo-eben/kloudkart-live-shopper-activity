"""Reconcile what the pipeline stored against what the feed delivered.

Read-only. Prints a markdown report built from the database alone:
- the file ingestion log's row balance (data rows = inserted + duplicates +
  quarantined), summed over every file;
- that the stored tables hold exactly what the log says was inserted;
- unique events by type, with purchase revenue, and by Finance day (UTC);
- that every scoreboard window equals an independent recount of the event
  table, and that scoreboard totals per category equal the event table's.

Compare its "data rows" with the line count of the landing folder, or with the
generator's own total, to prove nothing was lost; compare "events stored" before
and after a replay or a crash to prove nothing was counted twice.

    docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
"""

from __future__ import annotations

import psycopg

from database import connect_database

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
    ("Quarantined lines by reason", QUARANTINE_BY_REASON),
]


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
    with connect_database() as connection:
        for title, sql in SECTIONS:
            print_table(connection, title, sql)


if __name__ == "__main__":
    main()
