# Reconciliation

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 160 | 12607 | 12407 | 134 | 66 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 12407 | 12407 | 66 | 66 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 1602 |  | 35 |
| purchase | 359 | 825199.82 | 6 |
| view | 10446 |  | 223 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-14 | 1 | 2458.68 | 0 |
| 2026-12-15 | 358 | 822741.14 | 5 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 2376 | 2376 | 359 | 359 | 96 | 96 |
| Fashion | 2414 | 2414 | 376 | 376 | 75 | 75 |
| Groceries | 2387 | 2387 | 377 | 377 | 74 | 74 |
| Phones and Accessories | 3269 | 3269 | 490 | 490 | 114 | 114 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 167 | 0 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 36 |
| truncated_row | 30 |
