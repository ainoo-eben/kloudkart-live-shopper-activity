-- Grain: one row per unique shopper event (one event_id).
--
-- Duplicate safety: event_id is the primary key and the pipeline inserts with
-- ON CONFLICT (event_id) DO NOTHING, so a repeated row, a re-sent row under an
-- old id, a re-uploaded file or a replayed micro-batch can never add a second
-- row. The first copy of an event wins (docs/data_findings.md, F-03).
--
-- Field-level problems do not remove the event: the bad field is NULL and its
-- name is listed in quality_flags (F-07, F-08). Idempotent: safe to rerun.

CREATE TABLE IF NOT EXISTS activity.shopper_events (
    event_id        text          PRIMARY KEY
                                  CHECK (event_id ~ '^e-[0-9a-f]{13}$'),
    event_time      timestamptz   NOT NULL,
    -- Finance's day: the UTC calendar date of the event, not of its arrival (F-05).
    event_date      date          NOT NULL
                                  GENERATED ALWAYS AS ((event_time AT TIME ZONE 'UTC')::date) STORED,
    event_type      text          NOT NULL
                                  CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    category        text          NOT NULL
                                  CHECK (category IN ('Phones and Accessories', 'Appliances', 'Fashion', 'Groceries')),
    session_id      text,
    customer_id     text,
    product_id      text,
    quantity        integer       CHECK (quantity > 0),
    unit_price_ghs  numeric(12,2) CHECK (unit_price_ghs >= 0),
    -- NULL for views and cart adds, and for purchases with an unusable price or quantity.
    revenue_ghs     numeric(14,2)
                                  GENERATED ALWAYS AS (
                                      CASE WHEN event_type = 'purchase' THEN quantity * unit_price_ghs END
                                  ) STORED,
    device          text,
    city            text,
    quality_flags   text,
    -- Lineage: which file brought the event, when it landed, and which run stored it.
    source_file     text          NOT NULL,
    landed_at       timestamptz   NOT NULL,
    run_id          text          NOT NULL,
    batch_id        bigint        NOT NULL,
    ingested_at     timestamptz   NOT NULL DEFAULT clock_timestamp()
);

-- Daily Finance totals and reconciliation by day and type.
CREATE INDEX IF NOT EXISTS shopper_events_date_type_idx
    ON activity.shopper_events (event_date, event_type);

-- Scoreboard rebuilds and checks by time window.
CREATE INDEX IF NOT EXISTS shopper_events_time_idx
    ON activity.shopper_events (event_time);

-- Per-file reconciliation (F-12).
CREATE INDEX IF NOT EXISTS shopper_events_source_file_idx
    ON activity.shopper_events (source_file);

COMMENT ON TABLE activity.shopper_events IS
    'One row per unique shopper event; first copy of each event_id wins.';
