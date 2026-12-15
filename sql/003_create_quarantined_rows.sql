-- Grain: one row per distinct rejected line.
--
-- A row lands here only when its event cannot be counted at all (truncated,
-- unusable event time, unknown type or category, invalid id). The original
-- line is kept verbatim so it can be investigated or reprocessed.
--
-- Duplicate safety: line_hash is the primary key, so a bad line is stored once
-- however many times it arrives: a replayed micro-batch or a re-uploaded file
-- adds nothing. source_file records the first file that brought it. Every
-- arrival is still counted per file in activity.file_ingestion_log.
--
-- The reason list matches feed_contract.apply_contract. Idempotent: safe to rerun.

CREATE TABLE IF NOT EXISTS activity.quarantined_rows (
    line_hash          text        PRIMARY KEY,  -- SHA-256 of raw_line, hex
    source_file        text        NOT NULL,
    raw_line           text        NOT NULL,
    quarantine_reason  text        NOT NULL
                                   CHECK (quarantine_reason IN (
                                       'truncated_row',
                                       'too_many_fields',
                                       'invalid_event_id',
                                       'invalid_event_time',
                                       'event_time_in_future',
                                       'unknown_event_type',
                                       'unknown_category'
                                   )),
    event_id           text,                  -- as sent, when one could be read
    landed_at          timestamptz NOT NULL,
    run_id             text        NOT NULL,
    batch_id           bigint      NOT NULL,
    quarantined_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS quarantined_rows_reason_idx
    ON activity.quarantined_rows (quarantine_reason);

COMMENT ON TABLE activity.quarantined_rows IS
    'Rows whose event cannot be counted, kept verbatim with the reason.';
