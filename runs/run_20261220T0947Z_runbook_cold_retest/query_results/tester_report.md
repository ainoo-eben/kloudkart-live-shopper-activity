# Cold test of docs/runbook.md, second attempt (after the fixes)

**Set-up.** As the first attempt (`runs/run_20261220T0922Z_runbook_cold_test`):
a fresh clone, here of commit `5bfae38` with the fixed `docs/runbook.md`,
`jobs/reconcile.py`, `jobs/freshness_alert.py` and `README.md` copied over, run
as a separate compose project with new, empty volumes. Started with the
runbook's new section 2 commands (schema applied first), with an 8-minute feed
(`--cohort cohort_1-coldtest2 --minutes 8`, 143 files). The job was killed with
`pkill -KILL -f stream_job.py` at 09:48:34Z, after batch 12.

**Tester.** A second, separate AI agent that had not seen the first attempt,
the code or this project's history, with the same instructions: read only
`docs/runbook.md`, its logs and the alert inbox, and record every step and
every unclear point. It stands in for the teammate the brief asks for; it is
not a person.

## Timeline (UTC)

| Time | What happened | Evidence |
|---|---|---|
| 09:47:12 | Checker started after the schema was applied: no alert at start-up | `freshness_checker.txt`, `alert_inbox.txt` |
| 09:48:30 | Batch 12 committed: the job's last batch before the kill | `job_batches.txt` |
| 09:48:34 | Job killed | Test set-up |
| 09:49:02 | `[FIRING] Kloud Kart shopper data is 31 s behind (bar 30 s)`, 28 s after the kill | `alert_inbox.txt` |
| 09:49:20 | Tester starts reading the runbook | Tester's log |
| 09:49:29 | Checkpoint: last batch started 12, done 12: nothing in flight (the new branch in section 5) | Tester's log |
| 09:49:41 | Job restarted, 21 s after the tester started | Tester's log |
| 09:49:55 | Batch 13 stores the 26 waiting files (1,963 rows) | `job_batches.txt` |
| 09:50:12 | Checker lag back under 10 s (4.2 s) | `freshness_checker.txt` |
| 09:50:32 | `[CLEARED]` after three healthy checks | `alert_inbox.txt` |
| 09:52:18 | Reconciliation during the live feed: PASSED, with 1 file reported as waiting within the 30 s target | Tester's log |
| After 09:55 | Feed finished; reconciliation over all 143 files and 11,790 rows: PASSED | `reconcile_after_feed_ended.md` |

Between about 09:50:53 and 09:51:47 the job, the checker and the tester's own
commands all paused for about 55 s, then carried on by themselves. The tester
read it as the host or Docker freezing; nothing in the pipeline's logs shows
an error, and the reconciliation afterwards passed.

## Findings

No blocker: every command worked and every output matched the runbook.

| # | Finding | Severity | Change |
|---|---|---|---|
| 1 | Section 5 never asks why the job died | Confusing | Step 1 reads the end of the job's log: a traceback means a crash, a clean stop means it was killed |
| 2 | "Record the times for the post-mortem" does not say which | Confusing | Section 4 step 5 lists the six times and results to record |
| 3 | `docker compose port mailpit 8025` prints `0.0.0.0:8025`, not a bare port | Minor | Section 2 shows the output and the address to open |
| 4 | The checker says `state=FIRING` for 30 s after the lag is back to normal | Minor | Section 5 step 5 says so |
| 5 | Nothing names the bounds of the outage when nothing was in flight | Minor | Section 5 step 3 points to the last `batch=` line and the email's oldest waiting file |
| 6 | No row for a checker whose log stops updating | Minor | Section 3: no line for 30 s means the checker is stalled or dead |
| 7 | Sections 4 and 5 never say to confirm the checker still runs | Minor | Section 4 step 1 says to check it |
| 8 | The `MSYS_NO_PATHCONV=1` note could be one `export` per session | Minor | Not changed: the note at the top is clear and the tester followed it |
| 9 | The rehearsal evidence in `runs/` was out of bounds for the tester | Minor | Not changed: nothing in the procedure depends on it |
