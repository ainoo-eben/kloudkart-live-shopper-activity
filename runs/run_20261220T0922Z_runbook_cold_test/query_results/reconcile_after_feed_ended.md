# Reconciliation

### The feed against the file ingestion log (files in landing and archive)

| files_in_feed | data_rows_in_feed | files_logged | data_rows_logged | feed_files_not_logged | logged_files_not_in_feed | files_with_different_rows |
|---|---|---|---|---|---|---|
| 160 | 12600 | 160 | 12600 | 0 | 0 | 0 |

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 160 | 12600 | 12432 | 123 | 45 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 12432 | 12432 | 45 | 45 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 1591 |  | 19 |
| purchase | 365 | 757087.82 | 7 |
| view | 10476 |  | 204 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-19 | 1 |  | 1 |
| 2026-12-20 | 364 | 757087.82 | 5 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 2431 | 2431 | 346 | 346 | 79 | 79 |
| Fashion | 2450 | 2450 | 359 | 359 | 67 | 67 |
| Groceries | 2317 | 2317 | 360 | 360 | 79 | 79 |
| Phones and Accessories | 3278 | 3278 | 526 | 526 | 140 | 140 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 171 | 0 |

### Events by lateness (landed time minus event time)

| lateness | events | purchases | revenue_ghs | landed_on_a_later_day |
|---|---|---|---|---|
| 1. within 30 s | 11896 | 340 | 712615.11 | 0 |
| 2. within the settling threshold | 487 | 23 | 44292.68 | 0 |
| 3. after the threshold: a late correction | 49 | 2 | 180.03 | 38 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 23 |
| truncated_row | 22 |

### Result

PASSED: every gated check above matches.
