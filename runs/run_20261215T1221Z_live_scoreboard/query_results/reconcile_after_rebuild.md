# Reconciliation

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 145 | 11337 | 7516 | 3756 | 65 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 7516 | 7516 | 42 | 65 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 955 |  | 23 |
| purchase | 214 | 529240.69 | 3 |
| view | 6347 |  | 138 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-15 | 214 | 529240.69 | 2 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 1463 | 1463 | 220 | 220 | 63 | 63 |
| Fashion | 1423 | 1423 | 214 | 214 | 38 | 38 |
| Groceries | 1441 | 1441 | 221 | 221 | 39 | 39 |
| Phones and Accessories | 2020 | 2020 | 300 | 300 | 74 | 74 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 134 | 0 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 23 |
| truncated_row | 19 |
