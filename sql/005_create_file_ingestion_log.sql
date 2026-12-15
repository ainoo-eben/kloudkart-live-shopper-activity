-- Grain: one row per landed file, written once, when its rows are committed.
--
-- Three jobs in one table:
--   freshness:      committed_at - landed_at is the file's landed-to-queryable
--                   latency (the 30-second target), and the freshness alert
--                   compares the landing folder with this table;
--   reconciliation: data_rows = inserted + duplicates + quarantined, per file,
--                   which also detects a partly read file (F-12);
--   audit:          which run and micro-batch processed the file.
--
-- The row is written in the same transaction as the file's events, as its last
-- statement, so committed_at is within milliseconds of the commit and the row
-- exists only if the events do. Duplicate safety: source_file is the primary
-- key and the insert uses ON CONFLICT DO NOTHING, so a replayed micro-batch
-- keeps the first, true commit time. Idempotent: safe to rerun.

CREATE TABLE IF NOT EXISTS activity.file_ingestion_log (
    source_file       text        PRIMARY KEY,
    landed_at         timestamptz NOT NULL,
    data_rows         integer     NOT NULL CHECK (data_rows >= 0),
    rows_inserted     integer     NOT NULL CHECK (rows_inserted >= 0),
    rows_duplicate    integer     NOT NULL CHECK (rows_duplicate >= 0),
    rows_quarantined  integer     NOT NULL CHECK (rows_quarantined >= 0),
    run_id            text        NOT NULL,
    batch_id          bigint      NOT NULL,
    batch_started_at  timestamptz NOT NULL,
    committed_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (data_rows = rows_inserted + rows_duplicate + rows_quarantined),
    CHECK (committed_at >= batch_started_at)
);

CREATE INDEX IF NOT EXISTS file_ingestion_log_run_idx
    ON activity.file_ingestion_log (run_id, committed_at);

COMMENT ON TABLE activity.file_ingestion_log IS
    'One row per ingested file: latency, per-file reconciliation and audit.';
