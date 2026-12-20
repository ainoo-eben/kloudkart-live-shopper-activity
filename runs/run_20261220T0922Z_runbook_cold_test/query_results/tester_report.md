# Cold test of docs/runbook.md, first attempt

**Set-up.** A fresh clone of commit `5bfae38`, run as a separate compose project
with new, empty volumes. The job, the freshness checker and an 8-minute feed
(`--cohort cohort_1-coldtest --minutes 8`, 160 files) were started with the
runbook's section 2 commands. The job was killed with `pkill -KILL -f
stream_job.py` at 09:23:39Z, after batch 12.

**Tester.** A separate AI agent with no access to the code or to this
project's history, told to read only `docs/runbook.md`, its logs and the alert
inbox, and to record every step and every unclear point. It stands in for the
teammate the brief asks for; it is not a person.

## Timeline (UTC)

| Time | What happened | Evidence |
|---|---|---|
| 09:22:12 | Checker started on the brand-new database before the job had created its tables: `[FIRING] … inf s behind` (finding 2) | `alert_inbox.txt`, `freshness_checker.txt` |
| 09:22:42 | `[CLEARED]` once the tables existed | `alert_inbox.txt` |
| 09:23:35 | Batch 12 committed: the job's last batch before the kill | `job_batches.txt` |
| 09:23:39 | Job killed | Test set-up |
| 09:24:12 | `[FIRING] Kloud Kart shopper data is 36 s behind (bar 30 s)`, 33 s after the kill | `alert_inbox.txt` |
| 09:24:30 | Tester starts reading the runbook | Tester's log |
| 09:24:42 | Checkpoint: last batch started 12, done 12 (nothing in flight) | Tester's log |
| 09:24:59 | Job restarted with the section 2 command, 29 s after the tester started | Tester's log |
| 09:25:41 | Batch 13 stores the 35 waiting files (2,773 rows) | `job_batches.txt` |
| 09:26:12 | `[CLEARED]` | `alert_inbox.txt` |
| 09:26:36 | Reconciliation: `FAILED: feed_files_not_logged = 1`; every other check matched | Tester's log |
| 09:26:42 | Reconciliation again: the same failure | Tester's log |
| After 09:31 | Feed finished; reconciliation over all 160 files and 12,600 rows: PASSED | `reconcile_after_feed_ended.md` |

Nothing was lost or counted twice: once the feed had stopped, every file and
row was stored. The failure was the check, not the data. The reconciliation
counted a file that had landed seconds earlier as missing, so it could not
pass while the feed ran.

## Findings and what was changed

| # | Finding | Severity | Change |
|---|---|---|---|
| 1 | The reconciliation cannot pass while the feed runs: the newest file always waits up to one 5 s trigger | Blocker | `jobs/reconcile.py`: a file in `landing/` that landed less than 30 s ago is reported as `files_waiting_within_target`; any other unstored file still fails |
| 2 | On a brand-new database the checker fires `inf s behind` before the job creates the tables | Bug | Runbook section 2 applies the schema before starting the job and checker; the subject now reads `freshness is unknown: the database cannot be read` |
| 3 | The alert email points to the README, not the runbook, and uses `pgrep -f` | Confusing | The email points to runbook section 4 and uses `pgrep -af` |
| 4 | Section 5 has no branch for "started equals done" (nothing in flight) | Confusing | Branch added; step 4 says which batch number comes first in each case |
| 5 | "The first batch takes about 6 s"; it took 42 s with a 35-file backlog | Minor | Says 20 to 40 s, longer with a backlog |
| 6 | Section 5 titled "Drill 1" may not look like it applies to a real incident | Confusing | Retitled "The job is not running (rehearsed as Drill 1…)" |
| 7 | The inbox address needs `.env` | Minor | `docker compose port mailpit 8025` prints it |
| 8 | No step to check that the checker itself runs; the `inf s` alert unexplained | Minor | `pgrep -af freshness_alert.py` added; the unreadable-database alert explained in section 4 |
| 9 | "10 s per check" assumed the interval was known | Minor | Interval stated in sections 1 and 3 |
| 10 | The one-day filter in the in-flight query unexplained | Minor | Explained: batch numbers restart with a new checkpoint |
