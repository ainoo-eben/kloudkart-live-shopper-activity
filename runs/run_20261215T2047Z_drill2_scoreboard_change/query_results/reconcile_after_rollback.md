# Reconciliation

### The feed against the file ingestion log (files in landing and archive)

| files_in_feed | data_rows_in_feed | files_logged | data_rows_logged | feed_files_not_logged | logged_files_not_in_feed | files_with_different_rows |
|---|---|---|---|---|---|---|
| 140 | 11117 | 140 | 11117 | 0 | 0 | 0 |

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 140 | 11117 | 10943 | 113 | 61 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 10943 | 10943 | 61 | 61 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 1409 |  | 34 |
| purchase | 325 | 752037.32 | 6 |
| view | 9209 |  | 198 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-14 | 1 | 2458.68 | 0 |
| 2026-12-15 | 324 | 749578.64 | 5 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 2089 | 2089 | 323 | 323 | 89 | 89 |
| Fashion | 2131 | 2131 | 323 | 323 | 67 | 67 |
| Groceries | 2102 | 2102 | 330 | 330 | 68 | 68 |
| Phones and Accessories | 2887 | 2887 | 433 | 433 | 101 | 101 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 159 | 0 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 34 |
| truncated_row | 27 |
