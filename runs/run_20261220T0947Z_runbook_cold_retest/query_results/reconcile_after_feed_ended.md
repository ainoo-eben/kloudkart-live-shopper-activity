# Reconciliation

### The feed against the file ingestion log (files in landing and archive)

| files_in_feed | data_rows_in_feed | files_logged | data_rows_logged | feed_files_not_logged | files_waiting_within_target | logged_files_not_in_feed | files_with_different_rows |
|---|---|---|---|---|---|---|---|
| 143 | 11790 | 143 | 11790 | 0 | 0 | 0 | 0 |

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 143 | 11790 | 11607 | 114 | 69 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 11607 | 11607 | 69 | 69 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 1502 |  | 29 |
| purchase | 383 | 617900.86 | 3 |
| view | 9722 |  | 199 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-20 | 383 | 617900.86 | 3 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 2320 | 2320 | 379 | 379 | 96 | 96 |
| Fashion | 2181 | 2181 | 329 | 329 | 81 | 81 |
| Groceries | 2120 | 2120 | 323 | 323 | 85 | 85 |
| Phones and Accessories | 3101 | 3101 | 471 | 471 | 121 | 121 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 159 | 0 |

### Events by lateness (landed time minus event time)

| lateness | events | purchases | revenue_ghs | landed_on_a_later_day |
|---|---|---|---|---|
| 1. within 30 s | 11096 | 367 | 585387.20 | 0 |
| 2. within the settling threshold | 477 | 16 | 32513.66 | 0 |
| 3. after the threshold: a late correction | 34 | 0 | 0 | 28 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 37 |
| truncated_row | 32 |

### Result

PASSED: every gated check above matches.
