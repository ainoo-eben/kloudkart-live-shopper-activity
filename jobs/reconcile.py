"""Reconcile what the pipeline stored against what the feed delivered.

Read-only. Prints a markdown report built from the database alone:
- the file ingestion log's row balance (data rows = inserted + duplicates +
  quarantined), summed over every file;
- that the stored tables hold exactly what the log says was inserted;
- unique events by type, with purchase revenue, and by Finance day (UTC).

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
    ("Quarantined lines by reason", QUARANTINE_BY_REASON),
]


def print_table(connection: psycopg.Connection, title: str, sql: str) -> None:
    cursor = connection.execute(sql)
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
