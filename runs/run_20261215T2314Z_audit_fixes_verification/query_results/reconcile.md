# Reconciliation

### The feed against the file ingestion log (files in landing and archive)

| files_in_feed | data_rows_in_feed | files_logged | data_rows_logged | feed_files_not_logged | logged_files_not_in_feed | files_with_different_rows |
|---|---|---|---|---|---|---|
| 10634 | 1775949 | 10634 | 1775949 | 0 | 0 | 0 |

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 10634 | 1775949 | 1757685 | 8604 | 9660 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 1757685 | 1757685 | 9645 | 9660 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 229912 |  | 4402 |
| purchase | 51829 | 94597755.81 | 977 |
| view | 1475944 |  | 28035 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-14 | 40 | 81629.98 | 0 |
| 2026-12-15 | 51789 | 94516125.83 | 549 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 339571 | 339571 | 52911 | 52911 | 11921 | 11921 |
| Fashion | 340446 | 340446 | 52983 | 52983 | 11938 | 11938 |
| Groceries | 339343 | 339343 | 52728 | 52728 | 11885 | 11885 |
| Phones and Accessories | 456584 | 456584 | 71290 | 71290 | 16085 | 16085 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 2281 | 0 |

### Events by lateness (landed time minus event time)

| lateness | events | purchases | revenue_ghs | landed_on_a_later_day |
|---|---|---|---|---|
| 1. within 30 s | 1680395 | 49616 | 90628640.52 | 0 |
| 2. within the settling threshold | 70185 | 2011 | 3619157.29 | 0 |
| 3. after the threshold: a late correction | 7105 | 202 | 349958.00 | 1976 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 5296 |
| truncated_row | 4349 |

### Result

PASSED: every gated check above matches.
