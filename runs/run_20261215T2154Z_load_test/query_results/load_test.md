# Load test run_20261215T2154Z_load_test

Each step: 3 min of feed at the rate asked, then wait until no landed file is waiting to be stored (catch-up: seconds after the feed stopped). Latency covers the files that landed during the step. Container CPU while the feed ran: mean / peak (100% = one CPU; Spark is limited to 2 CPUs), and peak memory.

| step | UTC | asked events/s | flash sale | achieved events/s | files | rows | batches | p50 s | p95 s | worst s | files over 30 s | catch-up after step s | Spark CPU / mem | PostgreSQL CPU / mem | alert emails |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 21:54:31–21:57:32 | 26.2 | no | 26 | 58 | 4737 | 37 | 3.78 | 5.79 | 9.44 | 0 | 5 | 25% / 186% / 1250 MiB | 2% / 12% / 80 MiB | none |
| 2 | 21:57:37–22:00:38 | 79 | no | 79 | 186 | 14252 | 37 | 3.52 | 5.86 | 6.51 | 0 | 3 | 39% / 161% / 1283 MiB | 2% / 10% / 80 MiB | none |
| 3 | 22:00:41–22:03:42 | 158 | yes | 158 | 168 | 28498 | 37 | 3.16 | 5.56 | 5.75 | 0 | 3 | 14% / 104% / 1286 MiB | 2% / 8% / 85 MiB | none |
| 4 | 22:03:46–22:06:47 | 400 | yes | 400 | 424 | 72100 | 37 | 3.66 | 5.84 | 6.48 | 0 | 3 | 22% / 91% / 1294 MiB | 4% / 36% / 108 MiB | none |
| 5 | 22:06:51–22:09:52 | 800 | yes | 800 | 856 | 144148 | 37 | 4.52 | 6.77 | 7.88 | 0 | 5 | 35% / 109% / 1312 MiB | 8% / 51% / 150 MiB | none |
| 6 | 22:09:57–22:12:57 | 1600 | yes | 1600 | 1704 | 288010 | 37 | 6.79 | 9.32 | 11.38 | 0 | 8 | 62% / 170% / 1616 MiB | 28% / 95% / 241 MiB | none |
| 7 | 22:19:40–22:22:40 | 2400 | yes | 2400 | 2569 | 432035 | 28 | 72.35 | 146.75 | 153.78 | 2149 | 153 | 62% / 173% / 2425 MiB | 39% / 106% / 466 MiB | [CLEARED], [FIRING] |
