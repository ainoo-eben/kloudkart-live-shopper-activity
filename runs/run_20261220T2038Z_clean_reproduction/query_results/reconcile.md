# Reconciliation

### The feed against the file ingestion log (files in landing and archive)

| files_in_feed | data_rows_in_feed | files_logged | data_rows_logged | feed_files_not_logged | files_waiting_within_target | logged_files_not_in_feed | files_landed_during_check | files_with_different_rows |
|---|---|---|---|---|---|---|---|---|
| 89 | 7011 | 89 | 7011 | 0 | 0 | 0 | 0 | 0 |

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 89 | 7011 | 4659 | 2320 | 32 |

### Stored tables against the log (a repeated quarantined line is stored once, logged per arrival)

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 4659 | 4659 | 22 | 32 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 582 |  | 16 |
| purchase | 126 | 288714.25 | 3 |
| view | 3951 |  | 98 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-20 | 126 | 288714.25 | 2 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 899 | 899 | 137 | 137 | 40 | 40 |
| Fashion | 899 | 899 | 127 | 127 | 19 | 19 |
| Groceries | 868 | 868 | 135 | 135 | 27 | 27 |
| Phones and Accessories | 1285 | 1285 | 183 | 183 | 40 | 40 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 103 | 0 |

### Events by lateness (landed time minus event time)

| lateness | events | purchases | revenue_ghs | landed_on_a_later_day |
|---|---|---|---|---|
| 1. within 30 s | 4435 | 121 | 267746.85 | 0 |
| 2. within the settling threshold | 202 | 5 | 20967.40 | 0 |
| 3. after the threshold: a late correction | 22 | 0 | 0 | 4 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 12 |
| truncated_row | 10 |

### Result

PASSED: every gated check above matches.
