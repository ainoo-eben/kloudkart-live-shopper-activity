# Latency for run_20261220T2038Z_clean_reproduction

Target: queryable within 30 s of landing. Warm-up excluded in the second row: first 60 s of landings.

### Run window

| first_file_landed | last_file_landed | last_batch_committed | data_rows |
|---|---|---|---|
| 2026-12-20 20:40:37.088000+00:00 | 2026-12-20 20:43:34.372000+00:00 | 2026-12-20 20:43:36.320536+00:00 | 4718 |

### Landed-to-queryable latency per file

| scenario | files | p50_s | p95_s | p99_s | worst_s | files_over_target | target_met |
|---|---|---|---|---|---|---|---|
| all files | 60 | 4.63 | 10.89 | 16.39 | 16.75 | 0 | yes |
| after first minute | 40 | 4.25 | 6.65 | 7.37 | 7.63 | 0 | yes |

### Where the time goes (per file)

| stage | p50_s | p95_s | worst_s | mean_s |
|---|---|---|---|---|
| wait for batch to start | 3.03 | 5.75 | 14.11 | 3.41 |
| process and write batch | 1.30 | 2.66 | 10.51 | 1.66 |
| total (landed to queryable) | 4.63 | 10.89 | 16.75 | 5.07 |

### Micro-batches

| batches | mean_files_per_batch | max_files_per_batch | mean_rows_per_batch | max_rows_per_batch |
|---|---|---|---|---|
| 35 | 1.71 | 5 | 134.8 | 395 |

### Slowest files

| source_file | batch_id | landed_at | wait_s | process_s | latency_s |
|---|---|---|---|---|---|
| events_000003_20261220T204040.csv | 1 | 2026-12-20 20:40:40.095000+00:00 | 14.11 | 2.64 | 16.75 |
| events_000002_20261220T204037.csv | 0 | 2026-12-20 20:40:37.088000+00:00 | 5.62 | 10.51 | 16.13 |
| events_000004_20261220T204043.csv | 1 | 2026-12-20 20:40:43.102000+00:00 | 11.10 | 2.64 | 13.75 |
| events_000005_20261220T204046.csv | 1 | 2026-12-20 20:40:46.107000+00:00 | 8.10 | 2.64 | 10.74 |
| events_000006_20261220T204049.csv | 1 | 2026-12-20 20:40:49.113000+00:00 | 5.09 | 2.64 | 7.73 |
