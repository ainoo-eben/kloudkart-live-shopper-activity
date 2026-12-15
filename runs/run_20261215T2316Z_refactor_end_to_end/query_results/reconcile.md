# Reconciliation

### The feed against the file ingestion log (files in landing and archive)

| files_in_feed | data_rows_in_feed | files_logged | data_rows_logged | feed_files_not_logged | logged_files_not_in_feed | files_with_different_rows |
|---|---|---|---|---|---|---|
| 10694 | 1780895 | 10694 | 1780895 | 0 | 0 | 0 |

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 10694 | 1780895 | 1762571 | 8640 | 9684 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 1762571 | 1762571 | 9669 | 9684 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 230506 |  | 4417 |
| purchase | 51983 | 94862262.96 | 978 |
| view | 1480082 |  | 28108 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-14 | 40 | 81629.98 | 0 |
| 2026-12-15 | 51943 | 94780632.98 | 550 |

### Scoreboard totals against the event table, per category

| category | board_views | event_views | board_carts | event_carts | board_purchases | event_purchases |
|---|---|---|---|---|---|---|
| Appliances | 340588 | 340588 | 53039 | 53039 | 11954 | 11954 |
| Fashion | 341452 | 341452 | 53137 | 53137 | 11981 | 11981 |
| Groceries | 340220 | 340220 | 52856 | 52856 | 11910 | 11910 |
| Phones and Accessories | 457822 | 457822 | 71474 | 71474 | 16138 | 16138 |

### Scoreboard windows that differ from a fresh recount of the event table

| windows_checked | windows_not_matching |
|---|---|
| 2381 | 0 |

### Events by lateness (landed time minus event time)

| lateness | events | purchases | revenue_ghs | landed_on_a_later_day |
|---|---|---|---|---|
| 1. within 30 s | 1685043 | 49760 | 90871309.03 | 0 |
| 2. within the settling threshold | 70407 | 2021 | 3640995.93 | 0 |
| 3. after the threshold: a late correction | 7121 | 202 | 349958.00 | 1982 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 5308 |
| truncated_row | 4361 |

### Result

PASSED: every gated check above matches.
