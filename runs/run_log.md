# Run log

One row per deliberate run. Every number quoted in a document traces back to a row here.
Run IDs are `run_<UTC start, YYYYMMDDTHHMMZ>_<purpose>`.
Machine for every run unless a row says otherwise: Spark container limited to 2 CPUs and 4 GB
(`SPARK_CPUS`, `SPARK_MEM_LIMIT` in `.env`) on an Intel Core i7-1165G7 (4 cores, 8 threads),
31.7 GB RAM, Windows 11, Docker Desktop.

| Run ID | Purpose | Git commit | Generator options | Duration | Result | Cited in |
|---|---|---|---|---|---|---|
| `run_20261215T0950Z_baseline_profile` | Baseline feed and profiling for the data findings | Before first commit (working tree of 2026-12-15) | `--cohort cohort_1 --out ./landing` (defaults: 20 min, a file every 3 s) | 20 min (09:50:53Z–10:10:52Z) | 397 files, 31,428 rows, 26.2 events/s; reconciles to 30,931 unique events | `docs/data_findings.md` |
| `run_20261215T1105Z_schema_check` | Prove the schema's duplicate safety and constraints | Branch `feature/postgres-tables` (uncommitted working tree of 2026-12-15) | None (no feed) | Under 1 min | 6 of 6 checks passed; schema applied twice without change; reset refuses without confirmation | `README.md` (Database schema) |
| `run_20261215T1126Z_ingest_backlog` | First streaming run over the 397 baseline files, then the re-upload incident replayed (`--replay`, 198 files) while the job ran | Branch `feature/streaming-ingest` (uncommitted working tree of 2026-12-15) | Baseline files from `run_20261215T0950Z_baseline_profile`; then `--replay ./landing --out ./landing` | About 5 min | Backlog stored 30,931 events, matching profiling exactly; the replay inserted 0 events and left revenue unchanged. Quarantine stored replayed bad lines again, which led to keying quarantine on the line alone (superseded by the next run) | `README.md` (Streaming job) |
| `run_20261215T1131Z_ingest_rebuild` | Rebuild from empty tables over all 595 files, with the job killed (`kill -9`) while batch 2 was in flight, then restarted | Branch `feature/streaming-ingest` (uncommitted working tree of 2026-12-15) | No new feed: the 595 files already landed | About 3 min | Killed with offsets/2 written and commits/2 missing; batch 2 had not reached the database. After restart: 47,299 data rows = 30,931 inserted + 16,124 duplicates + 244 quarantine arrivals (166 distinct lines); events and revenue identical to the first run | `README.md` (Streaming job) |
