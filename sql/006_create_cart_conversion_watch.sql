-- Grain: one row per category, as of the latest minute on the scoreboard.
--
-- The improvement beyond the brief (docs/improvement.md): flags a category
-- whose shoppers keep adding to cart but stop buying, the signal Nana's team
-- missed in last month's phone-accessories flash sale. It compares purchases
-- per cart add in the last 30 minutes with the same category's previous two
-- hours, from the scoreboard, so it is exactly as duplicate-safe as the
-- scoreboard itself.
--
-- Thresholds, and why:
-- - 30-minute window: at today's real volume (about 96 cart adds per category
--   per 30 minutes), a normal half hour falls below half the usual rate by
--   chance in under 1% of checks; a 15-minute window would do so in about 4%
--   (Poisson estimate, docs/improvement.md).
-- - At least 80 cart adds in the window, otherwise "too few carts to judge":
--   with fewer, chance alone produces false signals.
-- - Signal when purchases per cart add fall below half the previous two hours'
--   rate: the usual rate is 0.225 in every category in the stored data, so
--   half is a drop no ordinary half hour produces, and big enough to act on.
-- Idempotent: safe to rerun.

CREATE OR REPLACE VIEW activity.cart_conversion_watch AS
WITH latest AS (
    SELECT max(window_end) AS as_of FROM activity.category_scoreboard
), by_period AS (
    SELECT board.category,
           latest.as_of,
           sum(board.cart_count)     FILTER (WHERE board.window_start >= latest.as_of - interval '30 minutes') AS carts_last_30_min,
           sum(board.purchase_count) FILTER (WHERE board.window_start >= latest.as_of - interval '30 minutes') AS purchases_last_30_min,
           sum(board.cart_count)     FILTER (WHERE board.window_start <  latest.as_of - interval '30 minutes') AS carts_previous_2_h,
           sum(board.purchase_count) FILTER (WHERE board.window_start <  latest.as_of - interval '30 minutes') AS purchases_previous_2_h
    FROM activity.category_scoreboard AS board
    CROSS JOIN latest
    WHERE board.window_start >= latest.as_of - interval '150 minutes'
    GROUP BY board.category, latest.as_of
), rates AS (
    SELECT *,
           round(purchases_last_30_min::numeric / nullif(carts_last_30_min, 0), 3)   AS purchases_per_cart_last_30_min,
           round(purchases_previous_2_h::numeric / nullif(carts_previous_2_h, 0), 3) AS purchases_per_cart_previous_2_h
    FROM by_period
)
SELECT category,
       as_of,
       coalesce(carts_last_30_min, 0)     AS carts_last_30_min,
       coalesce(purchases_last_30_min, 0) AS purchases_last_30_min,
       purchases_per_cart_last_30_min,
       purchases_per_cart_previous_2_h,
       CASE
           WHEN coalesce(carts_last_30_min, 0) < 80 OR purchases_per_cart_previous_2_h IS NULL
               THEN 'too few carts to judge'
           WHEN purchases_per_cart_last_30_min < 0.5 * purchases_per_cart_previous_2_h
               THEN 'carts not converting'
           ELSE 'normal'
       END AS signal
FROM rates;

COMMENT ON VIEW activity.cart_conversion_watch IS
    'Per category: purchases per cart add in the last 30 minutes against the previous 2 hours; flags carts not converting.';
