# Reconciliation

### File ingestion log: data rows = inserted + duplicates + quarantined

| files | data_rows | inserted | duplicates | quarantined |
|---|---|---|---|---|
| 595 | 47299 | 30931 | 16124 | 244 |

### Stored tables against the log

| events_stored | events_logged | quarantine_lines_stored | quarantine_rows_logged | events_without_file_log |
|---|---|---|---|---|
| 30931 | 30931 | 244 | 244 | 0 |

### Unique events by type

| event_type | events | revenue_ghs | flagged |
|---|---|---|---|
| add_to_cart | 4035 |  | 79 |
| purchase | 874 | 1886403.89 | 17 |
| view | 26022 |  | 520 |

### Purchases by Finance day (UTC event date)

| event_date | purchases | revenue_ghs | purchases_without_revenue |
|---|---|---|---|
| 2026-12-14 | 1 | 2458.68 | 0 |
| 2026-12-15 | 873 | 1883945.21 | 13 |

### Quarantined lines by reason

| quarantine_reason | lines |
|---|---|
| invalid_event_time | 128 |
| truncated_row | 116 |
