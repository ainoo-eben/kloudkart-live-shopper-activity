# Latency for run_20261215T1846Z_latency_archive

Target: queryable within 30 s of landing. Warm-up excluded in the second row: first 60 s of landings.

### Run window

| first_file_landed | last_file_landed | last_batch_committed | data_rows |
|---|---|---|---|
| 2026-12-15 18:46:53.954000+00:00 | 2026-12-15 19:06:51.234000+00:00 | 2026-12-15 19:06:57.737898+00:00 | 31538 |

### Landed-to-queryable latency per file

| scenario | files | p50_s | p95_s | p99_s | worst_s | files_over_target | target_met |
|---|---|---|---|---|---|---|---|
| all files | 399 | 4.65 | 7.56 | 8.50 | 11.24 | 0 | yes |
| after first minute | 379 | 4.65 | 7.58 | 8.51 | 11.24 | 0 | yes |

### Where the time goes (per file)

| stage | p50_s | p95_s | worst_s | mean_s |
|---|---|---|---|---|
| wait for batch to start | 4.13 | 7.13 | 10.62 | 4.15 |
| process and write batch | 0.46 | 0.69 | 5.05 | 0.51 |
| total (landed to queryable) | 4.65 | 7.56 | 11.24 | 4.66 |

### Micro-batches

| batches | mean_files_per_batch | max_files_per_batch | mean_rows_per_batch | max_rows_per_batch |
|---|---|---|---|---|
| 241 | 1.66 | 2 | 130.9 | 237 |

### Slowest files

| source_file | batch_id | landed_at | wait_s | process_s | latency_s |
|---|---|---|---|---|---|
| events_000325_20261215T190305.csv | 195 | 2026-12-15 19:03:05.633000+00:00 | 10.62 | 0.63 | 11.24 |
| events_000327_20261215T190311.csv | 196 | 2026-12-15 19:03:11.642000+00:00 | 8.75 | 0.95 | 9.71 |
| events_000355_20261215T190435.csv | 213 | 2026-12-15 19:04:35.982000+00:00 | 8.62 | 0.47 | 9.09 |
| events_000320_20261215T190250.csv | 192 | 2026-12-15 19:02:50.586000+00:00 | 7.92 | 0.63 | 8.55 |
| events_000352_20261215T190426.csv | 211 | 2026-12-15 19:04:26.861000+00:00 | 7.87 | 0.63 | 8.50 |
