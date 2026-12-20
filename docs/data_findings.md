# Data findings — Kloud Kart

## Summary

I profiled one full run of the shopper-event feed: 397 files and 31,428 rows
landed over 20 minutes (`run_20261215T0950Z_baseline_profile`, cohort
`cohort_1`). I found 12 problems. Four of them would badly distort Nana's
figures if the pipeline missed them:

- prices sent in pesewas would overstate revenue by 170%;
- eleven spellings of event types would hide 48% of purchases from a naive count;
- duplicate and re-sent rows would count purchases twice;
- four timestamp layouts would drop 20% of events from every time window.

Every row reconciles. 31,428 data rows become 30,931 unique events after
166 rows are quarantined and 331 duplicates are removed. Ten further
oddities look wrong but are valid shopper data, and I keep them.

All counts come from `jobs/profile_feed.py`, which applies the same rules
(`jobs/feed_contract.py`) as the pipeline. The full output is in
`runs/run_20261215T0950Z_baseline_profile/query_results/profile_report.md`.
A count marked "source review" comes from reading `event_generator.py`,
because it cannot be measured after the run.

Severity scale used below:

| Severity | Meaning |
|---|---|
| Critical | Would change revenue or purchase totals by more than 10% |
| High | Would change revenue or purchase totals, or lose events silently, by less than 10% |
| Medium | Would distort the scoreboard or individual records, not the revenue total |
| Low | No effect on Nana's figures; recorded for completeness |

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Lines in the landed files | 31,816 | | All non-blank lines in 397 files |
| Data rows | 31,428 | −388 | Header lines removed: 383 twelve-column headers, 5 with the extra `ab_variant` column. Matches the generator's own total ("31428 row(s) written") |
| Countable rows | 31,262 | −166 | Quarantined: 88 unusable event times (F-09), 78 truncated rows (F-10) |
| Unique events | 30,931 | −331 | Duplicates removed: 230 repeated copies inside the same file, 101 copies re-sent under an old event id (F-03) |
| — views | 26,022 | | |
| — cart adds | 4,035 | | |
| — purchases | 874 | | Revenue GHS 1,886,403.89 |

Field-level problems (F-07, F-08) remove no rows. I keep the event, set only
the bad field to empty, and flag it.

## Findings, ranked by risk

### F-01: Prices sent in pesewas instead of cedis — Severity: Critical

- **What it is:** 362 rows (1.2%) carry `currency = GHp` with the price in pesewas, for example `324000` for GHS 3,240.00.
- **How I detected it:** I counted the raw currency values, then checked that each product has a single price across the feed.
- **Scale:** 362 rows, 11 of them unique purchases.
- **Effect on the client's number:** read as cedis, those 11 purchases would add GHS 3,211,532.28 to revenue, which is 170% of the true revenue for the whole run.
- **What I did about it:** I convert pesewa prices to cedis by dividing by 100. After conversion, each of the 118 product ids has exactly one price across the feed, which confirms the conversion.
- **Residual risk:** a new currency code would leave the price empty and flagged (F-08), not wrong.

### F-02: Event types spelled eleven different ways — Severity: Critical

- **What it is:** 11 spellings for 3 event types: `view`, `View`, `PAGE_VIEW`, `product_view`; `add_to_cart`, `cart_add`, `AddToCart`; `purchase`, `Purchase`, `PURCHASE`, `checkout`.
- **How I detected it:** raw `event_type` value counts.
- **Scale:** 15,446 rows (49%) use a non-standard spelling.
- **Effect on the client's number:** counting only the literal `purchase` would miss 423 of 888 purchase rows (48%). Rejecting unknown spellings would quarantine half the feed.
- **What I did about it:** I lower-case and trim the value, then map each spelling to `view`, `add_to_cart` or `purchase`. I treat `checkout` as a purchase, because it is the storefront's other name for a completed purchase.
- **Residual risk:** a new spelling would be quarantined as `unknown_event_type`, visible but not counted, until the mapping is extended. None occurred in this run.

### F-03: Duplicate events and re-sent files — Severity: Critical

- **What it is:**
  - (a) Events repeated inside the same file.
  - (b) Rows re-sent in a later file under the id of an earlier, different event. Each one is a copy of another current event.
  - (c) The re-upload incident: an afternoon's files sent again with new names and identical content. I replayed it with `--replay` (198 files, 15,871 rows) against the running pipeline; it stored 0 new events and revenue did not change (`runs/run_20261215T1126Z_ingest_backlog`).
- **How I detected it:** I looked for event ids appearing more than once, and compared the copies on the eleven fields other than the id.
- **Scale:** (a) 225 events with 230 extra copies; (b) 101 rows; (c) up to half of a day's files.
- **Effect on the client's number:** 11 duplicate purchase rows worth GHS 7,418.07 in this run. A whole-afternoon re-upload could count up to half a day's events twice.
- **What I did about it:**
  - I deduplicate on `event_id` only, and keep the first copy.
  - Re-sent rows under an old id are skipped because that id is already stored.
  - I do not deduplicate on content. 36 groups of genuine events (72 event ids, none of them re-sent) share session, product, type and time, mostly because minute-precision timestamps make two real views in the same minute look identical. Deduplicating by content would delete real events.
- **Residual risk:** if the first copy of an id were quarantined, a later re-send under that id would be counted. This did not occur in this run (0 cases); I record it under "Could not verify".

### F-04: Event times in four layouts — Severity: Critical

- **What it is:**
  - `yyyy-MM-dd HH:mm:ss` (25,085 rows)
  - ISO 8601 with `+00:00` (4,072)
  - epoch milliseconds (1,719)
  - `dd/MM/yyyy HH:mm`, with no seconds (514)
- **How I detected it:** I classified each value's layout and counted parse results per layout.
- **Scale:** 6,305 rows (20%) are not in the first layout.
- **Effect on the client's number:** parsing only the first layout would drop 20% of events from every time window and every daily total. Reading the day-first layout month-first would put events on the wrong date.
- **What I did about it:** I parse all four layouts as UTC, since Ghana is on GMT all year. Minute-only times stay at minute precision.
- **Residual risk:** source review shows the generator converts epoch values using the host's local time zone. The host runs on GMT, so the values are correct here; a host in another zone would shift them (see "Could not verify").

### F-05: Late-arriving events and the day boundary — Severity: High

- **What it is:** the time from an event to its file landing varies widely.
  Counts in F-05 are countable rows from the profile, re-sent copies included
  (31,262 rows; 30,931 unique events in the reconciliation above):
  - 0–30 s: 29,810 rows
  - 30 s–2 min: 357
  - 2–30 min: 964
  - 30 min–24 h: 103
  - over 24 h: 28

  The median is 13.7 s, the 95th percentile 25.9 s, the 99th percentile 1,200 s (20 min) and the maximum 108,000 s (30 h).
- **How I detected it:** file landing time (the file's modification time) minus the parsed event time.
- **Scale:** 1,452 rows (4.6%) arrive more than 30 seconds after they happened; 131 (0.42%) more than 30 minutes after.
- **Effect on the client's number:**
  - 94 events, including 1 purchase worth GHS 2,458.68, belong to a different UTC day than the day they arrived. Counting by arrival puts them in the wrong day's Finance total.
  - A scoreboard that waited for no late data would miss 1,452 rows.
- **What I did about it:**
  - Daily totals use event time.
  - The scoreboard counts every event in the minute it happened, however late it lands; no event is dropped for lateness (`decisions/ADR-003-count-late-events-and-settle-minutes-after-30-minutes.md`).
  - A minute is settled 30 minutes after it ends; 99.58% of rows arrive within 30 minutes. The 131 later rows, including 3 purchases worth GHS 4,987.70, are late corrections: counted like any other event and reported by `jobs/reconcile.py`.
- **Residual risk:** a late correction changes a settled minute, and an event up to 30 hours late changes a closed Finance day. The reconcile report shows how many events did so and their value.

### F-06: Headerless files — Severity: High

- **What it is:** 9 of 397 files have no header line.
- **How I detected it:** a per-file check for a first field equal to `event_id`.
- **Scale:** 9 files.
- **Effect on the client's number:** a reader that assumes every file starts with a header treats the first real event of each such file as the header and silently discards it: 9 events lost in this run, with no error.
- **What I did about it:** I recognise header lines by their content and remove them wherever they appear. Every data line is kept.
- **Residual risk:** none found; a data row whose event id is literally `event_id` is impossible under the id format `e-` plus 13 hex digits.

### F-07: Zero or negative quantities — Severity: High

- **What it is:** quantity `0`, `-1` or `-2`.
- **How I detected it:** I parse quantity as a whole number and check that it is positive.
- **Scale:** 175 countable rows flagged, including 6 unique purchases.
- **Effect on the client's number:** purchases with zero or negative revenue, understating revenue.
- **What I did about it:** I count the event, because the purchase happened. I set the quantity to empty and flag it `invalid_quantity`, which excludes the row from revenue and keeps it visible for follow-up.
- **Residual risk:** revenue for these 6 purchases is unknown, and the revenue total is understated by their true value.

### F-08: Unusable prices — Severity: High

- **What it is:** price empty, `N/A`, `null`, `GHS 240.00` or `1,240.00`.
- **How I detected it:** I require a plain number, then compared the formatted values with each product's usual price.
- **Scale:** 200 countable rows flagged, including 7 unique purchases.
- **Effect on the client's number:** wrong or failed revenue figures. `GHS 240.00` and `1,240.00` look like formatting problems, but none of the 89 that could be compared matches the product's real price. They are corrupt values, so stripping the formatting would put wrong amounts into revenue.
- **What I did about it:** I set the price to empty and flag it `invalid_unit_price`. The event is counted and excluded from revenue.
- **Residual risk:** as F-07, revenue for these 7 purchases is unknown.

### F-09: Unusable event times — Severity: Medium

- **What it is:** an empty time, `0000-00-00 00:00:00`, `not_a_date` or `2026-13-45 99:99:99`.
- **How I detected it:** all four layouts fail to parse.
- **Scale:** 88 rows (0.28%).
- **Effect on the client's number:** the event cannot be placed in a window or a day. Including it with a made-up time would invent data.
- **What I did about it:** I quarantine the row with reason `invalid_event_time`, keeping the original line.
- **Residual risk:** these events are missing from every total. They can be recovered from the quarantine table if the source ever supplies the time.

### F-10: Truncated rows — Severity: Medium

- **What it is:** rows with 4 to 11 fields instead of 12.
- **How I detected it:** a quote-aware field count per line.
- **Scale:** 78 rows (0.25%).
- **Effect on the client's number:** shifted or missing fields; a strict reader would fail the whole batch.
- **What I did about it:** I quarantine the row with reason `truncated_row`, keeping the original line.
- **Residual risk:** as F-09, these events are missing from every total.

### F-11: Category spelling variants — Severity: Medium

- **What it is:** `phones & accessories` (37), `Phones and accessories` (33), `fashion` (32), `Groceries ` with a trailing space (29), `PHONES AND ACCESSORIES` (26).
- **How I detected it:** raw category value counts.
- **Scale:** 157 rows (0.5%).
- **Effect on the client's number:** the scoreboard would show extra, split categories and under-count the real ones.
- **What I did about it:** I lower-case and trim the value, read `&` as `and`, and map it to one of the four categories.
- **Residual risk:** a misspelling these rules do not cover is quarantined as `unknown_category`; none occurred.

### F-12: Files visible before they are fully written — Severity: Medium

- **What it is:** source review shows about 2% of files are copied into place instead of renamed, so for a moment a partly written file is visible in the folder.
- **How I detected it:** source review. It cannot be measured afterwards, because the files are complete by then.
- **Scale:** an estimate of 8 of 397 files (the generator's 2% rate applied to this run); not measured.
- **Effect on the client's number:** a reader that lists the folder at that moment can read part of a file, mark it done, and never read the rest. Those events would be lost silently.
- **What I did about it:** Spark's folder source has no "only read files older than N seconds" option. My control is a per-file reconciliation: rows stored per source file compared with the lines in that file.
- **Residual risk:** a partial read is detected after the fact, not prevented.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Blank `customer_id` on 13,201 rows (42.2%) | A missing identifier | Guest shoppers who have not signed in; every event still counts |
| City `Lagos` on 3,182 rows (10.2%) | Not a Ghanaian city | Shoppers in Nigeria. Assumption: Kloud Kart accepts their orders; the brief sets no location limit |
| 92 product ids seen exactly once (0.3%) | Not in the regular catalogue | Category and price are valid, so the event counts; none of Nana's figures is per product |
| Extra `ab_variant` column on 420 rows in 5 files | Thirteen columns where twelve are expected | An A/B test label; the twelve contract columns are unaffected |
| `, Greater Accra` appended to 71 cities | Wrong for cities outside Greater Accra | City is not used in any of Nana's figures, so I keep it as written |
| Comma inside a city value (`"Accra, Greater Accra"`) | Looks like an extra column | Correctly quoted CSV; a quote-aware reader parses it |
| Blank `session_id` on 127 countable rows | A missing identifier | Not needed to count the event; flagged `missing_session_id` |
| Blank `product_id` on 123 countable rows | A missing identifier | The category is present, so the event still counts; flagged `missing_product_id` |
| 36 groups of different event ids with identical content | Looks like duplicates | Genuine repeat events in the same minute (F-03); removing them would under-count |
| File numbers start at `000002` | Looks like a missing first file | The generator increments its counter before naming the first file; no file is missing |

## Could not verify

- **Agreement with Finance.** I have no Finance figures, so I can show that every row is accounted for, but not that the purchase totals equal Finance's.
- **Partial file reads (F-12).** The risk comes from source review; I could not observe a partial read in this run.
- **A re-send whose first copy was quarantined (F-03).** 0 cases in this cohort, so the behaviour is untested on real data.
- **`checkout` meaning a completed purchase (F-02).** It is an inference from the feed, not confirmed by the web team.
- **Epoch timestamps on a non-GMT host (F-04).** Correct on this host; not tested elsewhere.

## Normal feed volume

The run delivered 31,428 rows in 1,199 seconds between the first and last
file landing: **26.2 events per second**, measured on an Intel Core i7-1165G7
host (4 cores, 8 threads, 31.7 GB RAM) with the Spark container limited to 2
CPUs and 4 GB (`runs/run_log.md`). It contained 874 purchases in 20 minutes, about 63,000 a
day at that pace, against Kloud Kart's real 4,000 orders a day. The simulator
runs roughly 16 times faster than the business. ADR-004, "Is Spark justified
at this volume?" (`decisions/ADR-004-spark-not-justified-at-this-volume.md`),
uses both figures.
