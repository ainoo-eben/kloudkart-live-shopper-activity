"""Measure landed-to-queryable latency for one run, from the file ingestion log.

Read-only. Prints a markdown report for one run id:
- latency per file = committed_at - landed_at, where landed_at is the file's
  modification time and committed_at is when the micro-batch that stored it
  wrote its log row, the last statement of that batch's transaction;
- the same figures without the first minute of the run (Spark warm-up);
- the split between waiting for a batch to start (landed_at to
  batch_started_at) and processing and writing it (batch_started_at to
  committed_at);
- batch sizes and the slowest files.

It is a report, not a gate: it exits 0 whether or not the target was met, and
says which in its target_met column.

    docker compose exec spark python3 /opt/kloudkart/jobs/measure_latency.py <run id>
"""

from __future__ import annotations

import sys

from database import connect_database
from reconcile import print_table
from settings import FRESHNESS_TARGET_SECONDS

WARM_UP_SECONDS = 60
SLOWEST_FILES_SHOWN = 5

# Every query takes %(run_id)s, %(target)s, %(warm_up)s and %(shown)s; unused ones are ignored.
FILES = """
    WITH files AS (
        SELECT source_file, landed_at, batch_id, batch_started_at, committed_at,
               extract(epoch FROM committed_at - landed_at)       AS latency_s,
               extract(epoch FROM batch_started_at - landed_at)   AS wait_s,
               extract(epoch FROM committed_at - batch_started_at) AS process_s,
               landed_at >= min(landed_at) OVER () + make_interval(secs => %(warm_up)s) AS after_warm_up
        FROM activity.file_ingestion_log
        WHERE run_id = %(run_id)s
    )
"""
SUMMARY = (
    FILES
    + """
    SELECT scenario, count(*) AS files,
           round(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_s)::numeric, 2) AS p50_s,
           round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s)::numeric, 2) AS p95_s,
           -- No p99: a run of a few hundred files leaves only a handful above it
           -- (docs/latency_report.md, Caveats); worst_s is the honest tail.
           round(max(latency_s)::numeric, 2) AS worst_s,
           count(*) FILTER (WHERE latency_s > %(target)s) AS files_over_target,
           CASE WHEN max(latency_s) <= %(target)s THEN 'yes' ELSE 'no' END AS target_met
    FROM (SELECT 'all files' AS scenario, * FROM files
          UNION ALL
          SELECT 'after first minute', * FROM files WHERE after_warm_up) scenarios
    GROUP BY scenario
    ORDER BY files DESC
"""
)
BREAKDOWN = (
    FILES
    + """
    SELECT stage,
           round(percentile_cont(0.50) WITHIN GROUP (ORDER BY seconds)::numeric, 2) AS p50_s,
           round(percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds)::numeric, 2) AS p95_s,
           round(max(seconds)::numeric, 2) AS worst_s,
           round(avg(seconds)::numeric, 2) AS mean_s
    FROM (SELECT 1 AS step, 'wait for batch to start' AS stage, wait_s AS seconds FROM files
          UNION ALL
          SELECT 2, 'process and write batch', process_s FROM files
          UNION ALL
          SELECT 3, 'total (landed to queryable)', latency_s FROM files) stages
    GROUP BY step, stage
    ORDER BY step
"""
)
BATCHES = """
    WITH batches AS (
        SELECT batch_id, count(*) AS files, sum(data_rows) AS data_rows
        FROM activity.file_ingestion_log
        WHERE run_id = %(run_id)s
        GROUP BY batch_id
    )
    SELECT count(*) AS batches,
           round(avg(files), 2) AS mean_files_per_batch, max(files) AS max_files_per_batch,
           round(avg(data_rows), 1) AS mean_rows_per_batch, max(data_rows) AS max_rows_per_batch
    FROM batches
"""
WINDOW = """
    SELECT min(landed_at) AS first_file_landed, max(landed_at) AS last_file_landed,
           max(committed_at) AS last_batch_committed, sum(data_rows) AS data_rows
    FROM activity.file_ingestion_log
    WHERE run_id = %(run_id)s
"""
SLOWEST = (
    FILES
    + """
    SELECT source_file, batch_id, landed_at,
           round(wait_s::numeric, 2) AS wait_s, round(process_s::numeric, 2) AS process_s,
           round(latency_s::numeric, 2) AS latency_s
    FROM files
    ORDER BY latency_s DESC
    LIMIT %(shown)s
"""
)

REPORT = [
    ("Run window", WINDOW),
    ("Landed-to-queryable latency per file", SUMMARY),
    ("Where the time goes (per file)", BREAKDOWN),
    ("Micro-batches", BATCHES),
    ("Slowest files", SLOWEST),
]


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit("usage: measure_latency.py <run id>")
    parameters = {
        "run_id": sys.argv[1],
        "target": FRESHNESS_TARGET_SECONDS,
        "warm_up": WARM_UP_SECONDS,
        "shown": SLOWEST_FILES_SHOWN,
    }
    print(f"# Latency for {parameters['run_id']}\n")
    print(
        f"Target: queryable within {FRESHNESS_TARGET_SECONDS:g} s of landing. "
        f"Warm-up excluded in the second row: first {WARM_UP_SECONDS} s of landings."
    )
    with connect_database() as connection:
        for title, sql in REPORT:
            print_table(connection, title, sql, parameters)


if __name__ == "__main__":
    main()
