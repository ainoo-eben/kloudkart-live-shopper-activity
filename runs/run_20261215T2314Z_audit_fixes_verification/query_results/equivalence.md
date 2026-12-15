# Equivalence of the audited code, 2026-12-15

The code audit refactored shared settings, the reconciliation, the freshness
alert, the profile, the benchmark and the load test. Each script that reads
data was run on the same input before and after the change, and the outputs
compared with `diff`. Same machine as every run (`runs/run_log.md`).

| Script | Input | Before vs after |
|---|---|---|
| `measure_latency.py` | `run_20261215T2225Z_load_breakdown` in the file ingestion log | Identical |
| `profile_feed.py` | The first 397 archived files, copied to one folder | Identical (`profile_397_files.md`) |
| `benchmark_plain_python.py 397` | The first 397 archived files | Same fidelity counts: 44,973 data rows and 215 quarantined, equal to the pipeline's; exits 0 (`benchmark_397_files.txt`) |
| `reconcile.py` | The tables as the load test left them | Every table identical to `run_20261215T2245Z_late_data_report/query_results/reconcile.md`; new final line "PASSED" (`reconcile.md`) |
| `load_test.py` report | `run_20261215T2154Z_load_test/query_results/load_test_steps.jsonl` | `load_test.md` rebuilt identical |

New behaviour, tested on purpose:

- **Reconcile now fails when the numbers disagree.** Inside a transaction that
  was rolled back, removing three scoreboard windows gave 2,281 windows
  checked, 3 not matching. Emptying the scoreboard gave 2,281 checked, 2,281
  not matching; the old query reported 0 of 0 in that case. After the rollback,
  0 not matching. The gate functions return failures on unbalanced rows and
  none on balanced rows.
- **The benchmark exits 1** if its counts differ from the pipeline's.
- **The freshness alert's state machine**, with email stubbed out, on a scripted
  series of checks:
  - 5, 40, 35, 50, 10, 12, 45, 9, 8, 7 s gives exactly one FIRING and one CLEARED;
  - a failed FIRING email is retried at the next check;
  - a reminder is sent after the reminder interval;
  - an unreadable database is a breach.

  Against the live database, the first check sets the commit high-water mark
  and counts 0 committed files; the next check from that mark also counts 0.
- **Schema checks** (`schema_check.md`):
  - 6 of 6 pass, the scoreboard check now running the pipeline's own recount;
  - applying the schema twice changes nothing;
  - the reset refuses without `CONFIRM_RESET=yes`, exits 1 and leaves 1,757,685 events in place.
