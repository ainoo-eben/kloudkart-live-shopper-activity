# Reconciliation

### The feed against the file ingestion log (files in landing and archive)

| files_in_feed | data_rows_in_feed | files_logged | data_rows_logged | feed_files_not_logged | logged_files_not_in_feed | files_with_different_rows |
|---|---|---|---|---|---|---|
| 120 | 9501 | 120 | 9501 | 0 | 0 | 0 |

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 120 | 9501 | 9354 | 95 | 52 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 9354 | 9354 | 52 | 52 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 1198 |  | 27 |
| purchase | 275 | 656398.51 | 5 |
| view | 7881 |  | 173 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-14 | 1 | 2458.68 | 0 |
| 2026-12-15 | 274 | 653939.83 | 4 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 1799 | 1799 | 278 | 278 | 80 | 80 |
| Fashion | 1794 | 1794 | 269 | 269 | 53 | 53 |
| Groceries | 1795 | 1795 | 278 | 278 | 57 | 57 |
| Phones and Accessories | 2493 | 2493 | 373 | 373 | 85 | 85 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 148 | 0 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 28 |
| truncated_row | 24 |
