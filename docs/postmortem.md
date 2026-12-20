# Post-mortem: the streaming job died mid-batch (Drill 1)

- **Date of incident:** 2026-12-15, 20:42:25Z to 20:44:14Z
- **Author:** Ebenezer Ainoo
- **Status:** Resolved; follow-up actions open
- **Evidence:** `runs/run_20261215T2039Z_drill1_job_killed/query_results/`
- **Drill:** my rehearsal of Drill 1, not the instructor's live drill, which
  had not taken place when this was written. I killed the job myself during
  a live feed while it was writing a batch, then recovered it with the runbook.

This post-mortem is blameless. It describes what the system allowed to happen
and what it did, not who did what.

## Summary

During a live feed, the streaming job was killed (`kill -9`) at the moment it
was writing a micro-batch to the database. For about 42 seconds, Nana's
dashboard showed data more than 30 seconds old; the oldest file waited
71.9 seconds. The freshness alert emailed the on-call engineer 39 seconds
after the kill. The job was restarted from the runbook and caught up in one
batch. Afterwards every file and every row the feed had delivered was stored
exactly once, and the scoreboard matched a recount of the events. No number
was lost or counted twice.

## Timeline

All times UTC, from the job's log, the freshness checker's log, the
generator's log, the database and the mail inbox (`timeline.txt`,
`job_and_checker_excerpt.txt`, `feed_and_check_lines.txt`,
`runbook_section5_steps.txt`, `mailpit_inbox.txt`). Measured with the Spark
container limited to 2 CPUs and 4 GB of memory, on an Intel Core i7-1165G7
laptop (README, Measured on).

| Time | What happened |
|---|---|
| 20:40:13 | Job started from the runbook (section 2); freshness checker running |
| 20:40:23 | Live feed starts: 120 files over 6 minutes |
| 20:42:20.687 | Batch 23 committed: 2 files, 184 events stored |
| 20:42:25.120 | Batch 24 starts: files `events_000041` and `events_000042` |
| 20:42:25.692 | Batch 24's database transaction open, writing the file log |
| 20:42:25.703 | Batch 24's last file-log row written; the database commits it |
| 20:42:25.728 | Job killed (`kill -9`). Spark had recorded batch 24 as started but not as done |
| 20:42:27 | First file that will wait lands (its age is 7.5 s at the 20:42:34 check) |
| 20:42:56 | Runbook section 5 started: job confirmed dead. In the drill the responder knew of the kill; in a real incident this step starts at the email |
| 20:42:57 | That file passes 30 s: freshness is now broken |
| 20:43:04.641 | **FIRING** email: "shopper data is 38 s behind"; 13 files waiting |
| 20:43:17 | In-flight batch 24 found (2 files, already in the database); job restarted (runbook section 5, step 4) |
| 20:43:36.038 | Batch 24 re-run with the same 2 files: 0 inserted, 104 duplicates, 1 quarantined |
| 20:43:39.061 | Batch 25: the 23 waiting files stored in one batch; worst file 71.9 s from landing to queryable |
| 20:43:54 | First check back under 30 s (5.8 s) |
| 20:44:14.699 | **CLEARED** email after three healthy checks |
| 20:46:24 | Feed ends |
| 20:46:42 | Reconciliation (runbook section 7): every check passes |

## Detection

- **How:** the freshness alert, by email to the on-call address. The
  checker runs as its own process, so the dead job could not silence it.
- **How long:** 39 seconds from the kill to the email, and 7.5 seconds after
  freshness actually broke (20:42:57). The alert cannot fire before a waiting
  file is 30 seconds old, and it checks every 10 seconds, so 30 to 40
  seconds after the first unstored file lands is its designed range.
- **One email each way:** one FIRING, one CLEARED; no repeats while the
  incident lasted.

## Impact on Nana's numbers

- **Freshness:** for about 42 seconds (20:42:57 to 20:43:39), the newest
  shopper activity was more than 30 seconds old. Between 13 and 16 of the
  120 files missed the 30-second bar (13 were waiting at the FIRING check, 16
  ten seconds later); the worst was queryable 71.9 seconds after it landed.
  From 20:43:54 on, every check was back under 6 seconds.
- **Correctness:** none.
  - The feed delivered 120 files and 9,501 rows; the database holds 120
    files and 9,501 rows, file by file, 0 differences.
  - The batch that was in flight had already committed; re-running it
    inserted nothing.
  - The scoreboard held 148 windows, 0 differing from a recount of the events.

  (`reconcile_after_recovery.md`)

## Contributing factors

1. **Nothing restarts the job automatically.** It runs as a command started
   by hand inside the Spark container. A dead process stays dead until a
   person acts, so the outage lasted as long as the human response: 51
   seconds from kill to restart in a drill where the responder was ready.
   At night it would last until someone reads the email.
2. **The database and Spark record "done" separately.** The database
   committed batch 24 at 20:42:25.703, and the kill came 25 milliseconds
   later, before Spark had recorded the batch as done. Spark therefore re-ran the
   batch on restart. The key on every table made the re-run harmless, but
   the gap exists by design and every restart re-runs at most one batch.
3. **The alert is bounded by its threshold.** It cannot speak before a file
   has waited 30 seconds, plus up to one check interval. That is the target
   itself, so it is correct, but it means every outage costs at least 30
   seconds of stale data before anyone hears of it.
4. **Found after the drill:** the runbook's "is the job running?" command
   matched any Spark program, not only the streaming job. During the drill
   nothing else was running, so it gave the right answer. A profiling or
   benchmark run would have made a dead job look alive. Fixed on 2026-12-15
   (`docs/runbook.md` now uses `pgrep -af stream_job.py`).

## What went well

- The alert fired once, 39 seconds after the kill, and cleared once.
- The runbook was enough on its own. It identified the in-flight batch and
  its 2 files from the checkpoint and the file ingestion log, and showed they
  were already stored.
- The restart caught up 23 waiting files in a single batch, 22 seconds after
  starting.
- Nothing was counted twice and nothing was lost, and a reconciliation
  against the feed itself proved it within 4 minutes of the restart.

## Follow-up actions

| # | Action | Owner | Due |
|---|---|---|---|
| 1 | Run the streaming job and the freshness checker as services that restart automatically when they die (a compose service with a restart policy), so a crash costs one restart, not a human response | Ebenezer Ainoo, data engineer | 2027-01-05 |
| 2 | Point the alert at a channel someone watches out of hours (the on-call phone or a team inbox, not a test mail catcher) | Nana Adjei to name the channel; Ebenezer Ainoo to configure `ALERT_TO` | 2027-01-05 |
| 3 | Rehearse a database outage, the one recovery path in the runbook not yet tested | Ebenezer Ainoo, data engineer | 2027-01-12 |
| 4 | Repeat this drill on the simpler single-process design before switching to it (ADR-004) | Ebenezer Ainoo, data engineer | Before the switch |
| 5 | Use `stream_job.py`, not any Spark program, to check and stop the job | Ebenezer Ainoo, data engineer | Done, 2026-12-15 |

The brief puts the fashion sale five weeks out; actions 1 to 3 are due before
it.
