-- Grain: one row per distinct rejected line per source file.
--
-- A row lands here only when its event cannot be counted at all (truncated,
-- unusable event time, unknown type or category, invalid id). The original
-- line is kept verbatim so it can be investigated or reprocessed.
--
-- Duplicate safety: (source_file, line_hash) is the primary key, so replaying
-- a micro-batch never quarantines the same line twice. Limitation: two
-- byte-identical bad lines inside one file are stored once; a re-uploaded copy
-- of a file has a new name, so its bad lines are recorded again under it.
--
-- The reason list matches feed_contract.apply_contract. Idempotent: safe to rerun.

CREATE TABLE IF NOT EXISTS activity.quarantined_rows (
    source_file        text        NOT NULL,
    line_hash          text        NOT NULL,  -- SHA-256 of raw_line, hex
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
    quarantined_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_file, line_hash)
);

CREATE INDEX IF NOT EXISTS quarantined_rows_reason_idx
    ON activity.quarantined_rows (quarantine_reason);

COMMENT ON TABLE activity.quarantined_rows IS
    'Rows whose event cannot be counted, kept verbatim with the reason.';
