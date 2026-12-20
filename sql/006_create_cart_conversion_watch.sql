-- Grain: one row per category, as of the latest minute on the scoreboard.
--
-- The improvement beyond the brief (docs/improvement.md): flags a category
-- whose shoppers keep adding to cart but stop buying, the signal Nana's team
-- missed in last month's phone-accessories flash sale. It compares purchases
-- per cart add in the last 30 minutes with the same category's previous two
-- hours, from the scoreboard, so it is exactly as duplicate-safe as the
-- scoreboard itself.
--
-- Thresholds (the thresholds CTE), and why:
-- - recent_window, 30 minutes: at today's real volume (about 96 cart adds per
--   category per 30 minutes), a normal half hour falls below half the usual
--   rate by chance in 0.5% of checks; a 15-minute window would do so in about
--   4% (Poisson estimate, docs/improvement.md shows the arithmetic).
-- - baseline_window, 2 hours before that: the category's own usual rate,
--   recent enough to reflect the day.
-- - min_carts, 80: fewer cart adds in either period and chance alone produces
--   false signals, so the view says which period is too thin instead.
-- - alert_fraction, 0.5: signal when purchases per cart add fall below half
--   the usual rate. The usual rate is 0.225 in every category in the stored
--   data; half is a drop no ordinary half hour produces, and big enough to act
--   on.
-- Idempotent: safe to rerun.

CREATE OR REPLACE VIEW activity.cart_conversion_watch AS
WITH thresholds AS (
    SELECT interval '30 minutes' AS recent_window,
           interval '2 hours'    AS baseline_window,
           80                    AS min_carts,
           0.5                   AS alert_fraction
), latest AS (
    SELECT max(window_end)                                                AS as_of,
           max(window_end) - thresholds.recent_window                    AS recent_start,
           max(window_end) - thresholds.recent_window - thresholds.baseline_window AS baseline_start
    FROM activity.category_scoreboard
    CROSS JOIN thresholds
    GROUP BY thresholds.recent_window, thresholds.baseline_window
), by_period AS (
    SELECT board.category,
           latest.as_of,
           sum(board.cart_count)     FILTER (WHERE board.window_start >= latest.recent_start) AS carts_last_30_min,
           sum(board.purchase_count) FILTER (WHERE board.window_start >= latest.recent_start) AS purchases_last_30_min,
           sum(board.cart_count)     FILTER (WHERE board.window_start <  latest.recent_start) AS carts_previous_2_h,
           sum(board.purchase_count) FILTER (WHERE board.window_start <  latest.recent_start) AS purchases_previous_2_h
    FROM activity.category_scoreboard AS board
    CROSS JOIN latest
    WHERE board.window_start >= latest.baseline_start
    GROUP BY board.category, latest.as_of
), rates AS (
    SELECT by_period.*,
           round(purchases_last_30_min::numeric / nullif(carts_last_30_min, 0), 3)   AS purchases_per_cart_last_30_min,
           round(purchases_previous_2_h::numeric / nullif(carts_previous_2_h, 0), 3) AS purchases_per_cart_previous_2_h
    FROM by_period
)
SELECT rates.category,
       rates.as_of,
       coalesce(rates.carts_last_30_min, 0)     AS carts_last_30_min,
       coalesce(rates.purchases_last_30_min, 0) AS purchases_last_30_min,
       rates.purchases_per_cart_last_30_min,
       rates.purchases_per_cart_previous_2_h,
       CASE
           WHEN coalesce(rates.carts_last_30_min, 0) < thresholds.min_carts
               THEN 'too few carts to judge'
           WHEN coalesce(rates.carts_previous_2_h, 0) < thresholds.min_carts
               THEN 'no usual rate to compare yet'
           WHEN rates.purchases_per_cart_last_30_min < thresholds.alert_fraction * rates.purchases_per_cart_previous_2_h
               THEN 'carts not converting'
           ELSE 'normal'
       END AS signal
FROM rates
CROSS JOIN thresholds;

COMMENT ON VIEW activity.cart_conversion_watch IS
    'Per category: purchases per cart add in the last 30 minutes against the previous 2 hours; '
    'flags carts not converting.';
