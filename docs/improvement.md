# Improvement beyond the brief: a "carts not converting" watch per category

## The problem it solves

The scoreboard shows views, cart adds and purchases per category per minute.
It does not say when something is wrong. In last month's phone-accessories
flash sale, shoppers kept adding to cart without checking out: the discount
was not enough, and nobody saw it in time to act. On a minute-by-minute
scoreboard that signal is hard to spot. Each minute holds a handful of
purchases at real volume, and a drop looks like ordinary noise until it has
cost the sale.

## What I built

A view, `activity.cart_conversion_watch` (`sql/006_create_cart_conversion_watch.sql`).
The pipeline creates it on start, like every table. One row per category
answers one question: are cart adds turning into purchases at the usual
rate?

| Column | Meaning |
|---|---|
| `as_of` | The end of the latest minute on the scoreboard |
| `carts_last_30_min`, `purchases_last_30_min` | Cart adds and purchases in the last 30 minutes |
| `purchases_per_cart_last_30_min` | Purchases per cart add, last 30 minutes |
| `purchases_per_cart_previous_2_h` | The same rate over the two hours before that: the category's own usual |
| `signal` | `carts not converting`, `normal`, `too few carts to judge` (the last 30 minutes are too thin), or `no usual rate to compare yet` (the two hours before are too thin) |

It reads only the scoreboard, so it inherits the scoreboard's guarantees.
Re-sent files, late events and a crashed job cannot make it count anything
twice (ADR-002).

**Thresholds, and why** (the comments in the SQL file carry the same
reasons):

- **30-minute window.** At today's real volume, a category gets about 96
  cart adds in 30 minutes: 1.64 events per second (the feed's 26.2 divided
  by 16, `docs/data_findings.md`) × 1,800 seconds × 13.1% cart adds (section
  5 of the evidence file below) ÷ 4 categories. The smallest category,
  Groceries (23.0% of events), gets about 89. At the usual rate of 0.225
  purchases per cart add (the same in all four categories in the stored
  data), chance alone drops a normal half hour below half that rate in 0.5%
  of checks (1.1% for Groceries). A 15-minute window would raise a false
  signal in about 4% (Poisson estimate).
- **At least 80 cart adds in each period.** Below that, the view names the
  thin period instead of guessing: "too few carts to judge" for the last 30
  minutes, "no usual rate to compare yet" for the two hours before, as on a
  fresh database
  (`runs/run_20261215T2342Z_clean_reproduction/query_results/cart_conversion_watch.txt`).
  80 sits under the smallest category's 89, so every category is judged at
  today's volume.
- **Half the usual rate.** No ordinary half hour falls that far, and a drop
  that size is worth acting on during a sale.

**Shown working** (`runs/run_20261215T2328Z_cart_conversion_watch/query_results/watch_demo.txt`):

- On the stored data, all four categories are `normal`: 0.197 to 0.290
  purchases per cart add in the last 30 minutes, against 0.225 to 0.226 over
  the previous two hours.
- I then simulated the phone-accessories problem inside a transaction that
  was rolled back, cutting that category's last-30-minute purchases to a
  fifth. Its rate fell to 0.044 against 0.226, and the signal changed to
  `carts not converting`. The other three stayed `normal`. After the
  rollback, all four were `normal` again.

## What it is worth to Nana

- **The question she keeps raising, answered while the sale is still
  running.** Within 30 minutes of shoppers stopping buying, her analyst sees
  `carts not converting` against the category, and can deepen the discount
  or fix the checkout while there is still sale left to save. Last month the
  answer came the next morning.
- **No guessing from noisy minutes.** The rate is compared with the same
  category's own last two hours, so a category that always converts lower is
  not flagged for being itself.
- **It strengthens the case for her team keeping shopper analytics.** The
  trial is judged on the fashion sale, five weeks out, and the off-the-shelf
  dashboard it competes with would have to be set up to watch for this.

## What it cost

- **Build:** one SQL file of 75 lines, plus its demonstration.
- **Run:** nothing stored and no new process. The view computes on demand
  from the scoreboard in 0.65 ms (measured on the machine stated in the
  README, Measured on)
  (`EXPLAIN ANALYZE`, in the same evidence file).
- **Limits:**
  - It compares with the previous two hours. If a sale starts badly and
    stays bad for more than two hours, the usual rate itself becomes the bad
    rate.
  - It cannot say why shoppers stopped buying: price, stock or a broken
    checkout.
  - It is a view to query, not an alert. Adding it to the freshness
    checker's email is a small next step if Nana wants it pushed to her.
