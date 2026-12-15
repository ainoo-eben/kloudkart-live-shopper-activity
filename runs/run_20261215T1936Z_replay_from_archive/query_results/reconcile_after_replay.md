# Reconciliation

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 597 | 47409 | 31040 | 16124 | 245 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 31040 | 31040 | 167 | 245 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 4047 |  | 79 |
| purchase | 879 | 1893709.02 | 17 |
| view | 26114 |  | 520 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-14 | 1 | 2458.68 | 0 |
| 2026-12-15 | 878 | 1891250.34 | 13 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 6052 | 6052 | 950 | 950 | 216 | 216 |
| Fashion | 5965 | 5965 | 905 | 905 | 198 | 198 |
| Groceries | 6130 | 6130 | 956 | 956 | 188 | 188 |
| Phones and Accessories | 7967 | 7967 | 1236 | 1236 | 277 | 277 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 294 | 0 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 89 |
| truncated_row | 78 |
