# Latency for run_20261215T1936Z_replay_from_archive

Target: queryable within 30 s of landing. Warm-up excluded in the second row: first 60 s of landings.

### Run window

| first_file_landed | last_file_landed | last_batch_committed | data_rows |
|---|---|---|---|
| 2026-12-15 19:36:56.434000+00:00 | 2026-12-15 19:38:18.253000+00:00 | 2026-12-15 19:38:21.062116+00:00 | 15871 |

### Landed-to-queryable latency per file

| scenario | files | p50_s | p95_s | p99_s | worst_s | files_over_target | target_met |
|---|---|---|---|---|---|---|---|
| all files | 198 | 4.00 | 7.28 | 9.36 | 10.18 | 0 | yes |
| after first minute | 54 | 3.84 | 6.09 | 6.56 | 6.77 | 0 | yes |

### Where the time goes (per file)

| stage | p50_s | p95_s | worst_s | mean_s |
|---|---|---|---|---|
| wait for batch to start | 2.80 | 5.11 | 6.86 | 2.84 |
| process and write batch | 0.99 | 1.70 | 5.40 | 1.29 |
| total (landed to queryable) | 4.00 | 7.28 | 10.18 | 4.13 |

### Micro-batches

| batches | mean_files_per_batch | max_files_per_batch | mean_rows_per_batch | max_rows_per_batch |
|---|---|---|---|---|
| 17 | 11.65 | 16 | 933.6 | 1134 |

### Slowest files

| source_file | batch_id | landed_at | wait_s | process_s | latency_s |
|---|---|---|---|---|---|
| events_000399_20261215T193656.csv | 240 | 2026-12-15 19:36:56.434000+00:00 | 4.79 | 5.40 | 10.18 |
| events_000400_20261215T193656.csv | 240 | 2026-12-15 19:36:56.852000+00:00 | 4.37 | 5.40 | 9.77 |
| events_000401_20261215T193657.csv | 240 | 2026-12-15 19:36:57.276000+00:00 | 3.95 | 5.40 | 9.34 |
| events_000402_20261215T193657.csv | 240 | 2026-12-15 19:36:57.687000+00:00 | 3.53 | 5.40 | 8.93 |
| events_000403_20261215T193658.csv | 240 | 2026-12-15 19:36:58.118000+00:00 | 3.10 | 5.40 | 8.50 |
