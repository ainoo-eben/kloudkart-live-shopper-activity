# Latency for run_20261215T1915Z_latency_final

Target: queryable within 30 s of landing. Warm-up excluded in the second row: first 60 s of landings.

### Run window

| first_file_landed | last_file_landed | last_batch_committed | data_rows |
|---|---|---|---|
| 2026-12-15 19:15:50.898000+00:00 | 2026-12-15 19:35:48.617000+00:00 | 2026-12-15 19:35:50.514765+00:00 | 31538 |

### Landed-to-queryable latency per file

| scenario | files | p50_s | p95_s | p99_s | worst_s | files_over_target | target_met |
|---|---|---|---|---|---|---|---|
| all files | 399 | 3.11 | 5.36 | 5.60 | 11.09 | 0 | yes |
| after first minute | 379 | 3.05 | 5.32 | 5.50 | 5.60 | 0 | yes |

### Where the time goes (per file)

| stage | p50_s | p95_s | worst_s | mean_s |
|---|---|---|---|---|
| wait for batch to start | 2.61 | 4.90 | 5.60 | 2.64 |
| process and write batch | 0.44 | 0.59 | 5.81 | 0.49 |
| total (landed to queryable) | 3.11 | 5.36 | 11.09 | 3.13 |

### Micro-batches

| batches | mean_files_per_batch | max_files_per_batch | mean_rows_per_batch | max_rows_per_batch |
|---|---|---|---|---|
| 240 | 1.66 | 2 | 131.4 | 231 |

### Slowest files

| source_file | batch_id | landed_at | wait_s | process_s | latency_s |
|---|---|---|---|---|---|
| events_000002_20261215T191550.csv | 0 | 2026-12-15 19:15:50.898000+00:00 | 5.27 | 5.81 | 11.09 |
| events_000003_20261215T191553.csv | 0 | 2026-12-15 19:15:53.904000+00:00 | 2.27 | 5.81 | 8.08 |
| events_000004_20261215T191556.csv | 1 | 2026-12-15 19:15:56.909000+00:00 | 5.60 | 1.20 | 6.80 |
| events_000020_20261215T191645.csv | 11 | 2026-12-15 19:16:45.021000+00:00 | 5.09 | 0.57 | 5.66 |
| events_000025_20261215T191700.csv | 14 | 2026-12-15 19:17:00.059000+00:00 | 5.06 | 0.54 | 5.60 |
