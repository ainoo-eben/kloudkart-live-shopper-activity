# Latency for run_20261215T1814Z_latency_normal

Target: queryable within 30 s of landing. Warm-up excluded in the second row: first 60 s of landings.

### Run window

| first_file_landed | last_file_landed | last_batch_committed | data_rows |
|---|---|---|---|
| 2026-12-15 18:16:13.607000+00:00 | 2026-12-15 18:36:12.167000+00:00 | 2026-12-15 18:36:19.562744+00:00 | 31538 |

### Landed-to-queryable latency per file

| scenario | files | p50_s | p95_s | p99_s | worst_s | files_over_target | target_met |
|---|---|---|---|---|---|---|---|
| all files | 399 | 4.86 | 7.93 | 8.80 | 10.14 | 0 | yes |
| after first minute | 379 | 4.97 | 7.96 | 8.82 | 10.14 | 0 | yes |

### Where the time goes (per file)

| stage | p50_s | p95_s | worst_s | mean_s |
|---|---|---|---|---|
| wait for batch to start | 4.41 | 7.44 | 9.66 | 4.41 |
| process and write batch | 0.45 | 0.70 | 4.76 | 0.49 |
| total (landed to queryable) | 4.86 | 7.93 | 10.14 | 4.90 |

### Micro-batches

| batches | mean_files_per_batch | max_files_per_batch | mean_rows_per_batch | max_rows_per_batch |
|---|---|---|---|---|
| 241 | 1.66 | 2 | 130.9 | 237 |

### Slowest files

| source_file | batch_id | landed_at | wait_s | process_s | latency_s |
|---|---|---|---|---|---|
| events_000391_20261215T183545.csv | 235 | 2026-12-15 18:35:45.103000+00:00 | 9.66 | 0.47 | 10.14 |
| events_000386_20261215T183530.csv | 232 | 2026-12-15 18:35:30.066000+00:00 | 8.84 | 0.45 | 9.29 |
| events_000340_20261215T183310.csv | 204 | 2026-12-15 18:33:10.939000+00:00 | 8.38 | 0.59 | 8.97 |
| events_000343_20261215T183320.csv | 206 | 2026-12-15 18:33:20.614000+00:00 | 8.44 | 0.47 | 8.91 |
| events_000396_20261215T183600.csv | 238 | 2026-12-15 18:36:00.136000+00:00 | 8.35 | 0.44 | 8.79 |
