# Latency for run_20261215T2316Z_refactor_end_to_end

Target: queryable within 30 s of landing. Warm-up excluded in the second row: first 60 s of landings.

### Run window

| first_file_landed | last_file_landed | last_batch_committed | data_rows |
|---|---|---|---|
| 2026-12-15 23:17:21.902000+00:00 | 2026-12-15 23:20:19.446000+00:00 | 2026-12-15 23:20:21.375689+00:00 | 4946 |

### Landed-to-queryable latency per file

| scenario | files | p50_s | p95_s | p99_s | worst_s | files_over_target | target_met |
|---|---|---|---|---|---|---|---|
| all files | 60 | 6.10 | 67.84 | 74.95 | 76.72 | 16 | no |
| after first minute | 40 | 18.07 | 70.86 | 75.55 | 76.72 | 16 | no |

### Where the time goes (per file)

| stage | p50_s | p95_s | worst_s | mean_s |
|---|---|---|---|---|
| wait for batch to start | 4.31 | 60.26 | 69.14 | 15.55 |
| process and write batch | 1.62 | 7.58 | 7.58 | 3.95 |
| total (landed to queryable) | 6.10 | 67.84 | 76.72 | 19.50 |

### Micro-batches

| batches | mean_files_per_batch | max_files_per_batch | mean_rows_per_batch | max_rows_per_batch |
|---|---|---|---|---|
| 23 | 2.61 | 23 | 215.0 | 1848 |

### Slowest files

| source_file | batch_id | landed_at | wait_s | process_s | latency_s |
|---|---|---|---|---|---|
| events_010665_20261215T231822.csv | 313 | 2026-12-15 23:18:22.046000+00:00 | 69.14 | 7.58 | 76.72 |
| events_010666_20261215T231825.csv | 313 | 2026-12-15 23:18:25.053000+00:00 | 66.13 | 7.58 | 73.71 |
| events_010667_20261215T231828.csv | 313 | 2026-12-15 23:18:28.061000+00:00 | 63.12 | 7.58 | 70.71 |
| events_010668_20261215T231831.csv | 313 | 2026-12-15 23:18:31.072000+00:00 | 60.11 | 7.58 | 67.69 |
| events_010669_20261215T231834.csv | 313 | 2026-12-15 23:18:34.080000+00:00 | 57.10 | 7.58 | 64.69 |
