-- Grain: one row per category per one-minute event-time window.
--
-- Nana's live scoreboard: views, cart adds and purchases per category,
-- refreshed about once a minute during a promotion. Windows are by event time
-- (when the shopper acted), so a late event lands in the minute it happened.
--
-- Duplicate safety: (category, window_start) is the primary key, and the
-- pipeline writes absolute counts with ON CONFLICT ... DO UPDATE SET to the new
-- totals, never "count = count + new". Rewriting a window with the same totals
-- changes nothing, so a replayed micro-batch cannot double-count.
-- Idempotent: safe to rerun.

CREATE TABLE IF NOT EXISTS activity.category_scoreboard (
    category        text        NOT NULL
                                CHECK (category IN ('Phones and Accessories', 'Appliances', 'Fashion', 'Groceries')),
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    view_count      bigint      NOT NULL DEFAULT 0 CHECK (view_count >= 0),
    cart_count      bigint      NOT NULL DEFAULT 0 CHECK (cart_count >= 0),
    purchase_count  bigint      NOT NULL DEFAULT 0 CHECK (purchase_count >= 0),
    updated_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (category, window_start),
    CHECK (window_end > window_start)
);

COMMENT ON TABLE activity.category_scoreboard IS
    'Per-category view, cart and purchase counts per one-minute event-time window.';
