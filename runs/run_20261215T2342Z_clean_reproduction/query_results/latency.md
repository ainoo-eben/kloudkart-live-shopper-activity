# Latency for run_20261215T2342Z_clean_reproduction

Target: queryable within 30 s of landing. Warm-up excluded in the second row: first 60 s of landings.

### Run window

| first_file_landed | last_file_landed | last_batch_committed | data_rows |
|---|---|---|---|
| 2026-12-15 23:44:59.148000+00:00 | 2026-12-15 23:47:56.366000+00:00 | 2026-12-15 23:48:00.658647+00:00 | 4718 |

### Landed-to-queryable latency per file

| scenario | files | p50_s | p95_s | p99_s | worst_s | files_over_target | target_met |
|---|---|---|---|---|---|---|---|
| all files | 60 | 3.43 | 5.64 | 6.06 | 6.49 | 0 | yes |
| after first minute | 40 | 3.41 | 5.40 | 5.62 | 5.76 | 0 | yes |

### Where the time goes (per file)

| stage | p50_s | p95_s | worst_s | mean_s |
|---|---|---|---|---|
| wait for batch to start | 2.84 | 4.88 | 4.97 | 2.83 |
| process and write batch | 0.58 | 0.93 | 4.55 | 0.70 |
| total (landed to queryable) | 3.43 | 5.64 | 6.49 | 3.53 |

### Micro-batches

| batches | mean_files_per_batch | max_files_per_batch | mean_rows_per_batch | max_rows_per_batch |
|---|---|---|---|---|
| 37 | 1.62 | 2 | 127.5 | 216 |

### Slowest files

| source_file | batch_id | landed_at | wait_s | process_s | latency_s |
|---|---|---|---|---|---|
| events_000002_20261215T234459.csv | 0 | 2026-12-15 23:44:59.148000+00:00 | 1.94 | 4.55 | 6.49 |
| events_000034_20261215T234635.csv | 20 | 2026-12-15 23:46:35.278000+00:00 | 4.87 | 0.90 | 5.76 |
| events_000009_20261215T234520.csv | 5 | 2026-12-15 23:45:20.173000+00:00 | 4.97 | 0.79 | 5.76 |
| events_000014_20261215T234535.csv | 8 | 2026-12-15 23:45:35.194000+00:00 | 4.92 | 0.71 | 5.63 |
| events_000019_20261215T234550.csv | 11 | 2026-12-15 23:45:50.214000+00:00 | 4.91 | 0.60 | 5.51 |
