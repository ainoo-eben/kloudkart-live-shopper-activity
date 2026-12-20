# Runbook: Kloud Kart live shopper activity

For the on-call engineer. You do not need to have read the code. Every step is
a command to copy, plus what you should see. Commands are run from the
project folder on the host.

Rehearsed on 2026-12-15 by following it word for word: Drill 1
(`runs/run_20261215T2039Z_drill1_job_killed`) and Drill 2 with its rollback
(`runs/run_20261215T2047Z_drill2_scoreboard_change`; section 6 was reordered
after that rehearsal to record the event table only once the job has stopped,
so that run's steps 3 and 4 are today's 4 and 3, and its steps 6 to 8 are
today's 7 to 9). Followed cold on
2026-12-20, for a killed job, by a tester with no access to the code (an AI
agent standing in for a teammate): the first attempt found a blocker and nine
smaller gaps (`runs/run_20261220T0922Z_runbook_cold_test`); after the fixes a
second tester restored service and proved the numbers with no blocker
(`runs/run_20261220T0947Z_runbook_cold_retest`). The second test raised nine
minor points; the seven acted on were fixed afterwards and have not been
re-tested.

> **Git Bash on Windows:** put `MSYS_NO_PATHCONV=1` in front of every
> `docker compose exec` command, or Git Bash rewrites the `/opt/...` paths.
> PowerShell, Linux and macOS need nothing extra.

## 1. What is running

```
event generator (the shop's feed)
   │  one CSV file about every 3 s
   ▼
landing/ ──► streaming job (Spark, in the "spark" container) ──► PostgreSQL ("db" container)
   │            │ every 5 s: reads new files, cleans them,         activity.shopper_events      raw events, one row per event
   │            │ writes one database transaction per batch        activity.category_scoreboard views/carts/purchases per category per minute
   │            │                                                  activity.quarantined_rows    lines that could not be counted
   │            ▼                                                  activity.file_ingestion_log  one row per file stored
   │         checkpoint (Docker volume spark_checkpoints):
   │         which files are done, and the batch in flight
   ▼
archive/opt/kloudkart/landing/   files already stored, moved there by the job

freshness checker (own process, checks every 10 s) ──► email to data-oncall@kloudkart.example (Mailpit inbox)
```

Three facts make recovery safe:

1. **A batch is all or nothing.** All rows from one batch are written in one
   database transaction. If the job dies mid-batch, the database keeps
   nothing from that batch.
2. **Storing twice changes nothing.** An event already stored, a re-sent file
   or a re-run batch inserts nothing new. Every event has a unique id.
3. **The scoreboard is always recounted from the event table,** never added
   to. So it can be rebuilt from scratch at any time and come out exactly
   right.

## 2. Start, stop, check

Start everything (the job and checker logs go to files inside the container).
The third line creates the tables if they do not exist yet, so the checker
never starts on a database without them; on an existing database it changes
nothing:

```bash
docker compose up -d
docker compose --profile alerts up -d mailpit
docker compose exec spark python3 /opt/kloudkart/jobs/apply_schema.py
docker compose exec -d spark sh -c "spark-submit /opt/kloudkart/jobs/stream_job.py >> /tmp/stream_job.log 2>&1"
docker compose exec -d spark sh -c "python3 /opt/kloudkart/jobs/freshness_alert.py >> /tmp/freshness_alert.log 2>&1"
```

The job resumes from its checkpoint. Expect 20 to 40 s before its first
`batch=` line while Spark starts, longer if files have piled up in
`landing/`: the first batch takes all of them (up to 100). Until then
`pgrep` (below) shows the job, and that is enough.

The alert inbox is a web page. This command prints where it listens, for
example `0.0.0.0:8025`; open `http://localhost:` followed by the number after
the colon (`http://localhost:8025` unless `.env` changes it):

```bash
docker compose port mailpit 8025
```

Stop the job. This is safe at any moment, for the reasons in section 1:

```bash
docker compose exec spark pkill -f stream_job.py
```

Check that it is running. You should see a `spark-submit … stream_job.py` line;
no output means it is not running:

```bash
docker compose exec spark pgrep -af stream_job.py
```

Check the freshness checker the same way; without it, no alert can reach you:

```bash
docker compose exec spark pgrep -af freshness_alert.py
```

Read its last batches:

```bash
docker compose exec spark sh -c "grep 'batch=' /tmp/stream_job.log | tail -n 6"
```

Each batch logs two lines:

- `batch=… files=… rows=… inserted=… duplicates=… quarantined=… windows=… seconds=… spark_seconds=… write_seconds=…`
  says what was stored, and how long Spark (reading and cleaning) and the
  PostgreSQL transaction took;
- `progress batch=… duration_ms=…` gives Spark's timing for that batch:
  - `latestOffset`: listing the landing folder;
  - `walCommit` and `commitOffsets`: writing the checkpoint;
  - `addBatch`: cleaning the rows and writing them to PostgreSQL.

How far behind the database is (names from `.env`; both default to
`kloudkart`):

```bash
docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT max(committed_at) AS last_commit, now() - max(committed_at) AS since FROM activity.file_ingestion_log;"
```

## 3. Healthy, slow, stuck or dead

| What you see | Healthy | Slow | Stuck | Dead |
|---|---|---|---|---|
| `pgrep -af stream_job.py` | A line | A line | A line | Nothing |
| New `batch=` lines while the feed runs | Every 5 s | Every 5 s or later | None | None |
| Files in `landing/` (`ls landing \| wc -l`) | 0–3 | Growing slowly | Growing by one every 3 s | Growing by one every 3 s |
| `triggerExecution` in `progress` lines | Under 1,000 ms | Several seconds | No new lines | No new lines |
| Freshness checker log (`/tmp/freshness_alert.log`, one line per check, every 10 s) | `state=OK`, lag under 10 s | Lag rising towards 30 s | Lag rising 10 s per check | Lag rising 10 s per check |

If the checker's log has no new line for more than 30 s, the checker itself is
stalled or dead and no alert can reach you: check it with `pgrep` (section 2)
and start it again with its line in section 2.

If the feed itself stops, no files land, nothing waits, and the checker stays
OK. That is a problem upstream of this pipeline. If the shop says it is
sending but `landing/` gets no new files, escalate to whoever runs the feed.

## 4. The freshness alert fired

An email `[FIRING] Kloud Kart shopper data is N s behind (bar 30 s)` means a
file landed more than 30 s ago and its rows are not yet queryable. You get
one email when it fires, one `[CLEARED]` email when it has been healthy for
30 s, and a reminder every 30 minutes in between. The email itself lists the
files waiting and the time of the last stored batch.

`[FIRING] Kloud Kart shopper data freshness is unknown: the database cannot be
read` means the checker could not query PostgreSQL: go straight to step 3.

1. **Is the job running?** (`pgrep`, section 2). If not, follow section 5.
   Check the freshness checker too (section 2): it must stay running to tell
   you when the incident is over.
2. **If it is running, read the last `progress` lines** (section 2) and find
   the large figure:
   - `latestOffset` in seconds: the landing folder is full. Count it with
     `ls landing | wc -l`. The job archives files after storing them, so more
     than a few dozen means it has fallen behind. It catches up in batches of
     up to 100 files.
   - `addBatch` in seconds: the database is slow or the batch is very large.
     Check that PostgreSQL is up with `docker compose ps db`.
   - `walCommit` or `commitOffsets` in seconds: the checkpoint storage is
     slow. Check that `CHECKPOINT_DIR=spark_checkpoints` is set in `.env`.
3. **Is PostgreSQL up?** `docker compose ps db` should say `healthy`. If it
   is not, see section 9, "PostgreSQL was down".
4. **If the lag is not falling within 15 minutes,** tell the Operations
   analyst the live dashboard is behind, and by how much.
5. **After it clears,** run the reconciliation (section 7) and record, for the
   post-mortem (`docs/postmortem.md` is the format): the `[FIRING]` time, the
   time of the last `batch=` line before the problem, when you restarted or
   fixed it, the first `batch=` line after, the `[CLEARED]` time, and the
   reconciliation's result line.

## 5. The job is not running (rehearsed as Drill 1: the job killed mid-batch)

**Goal:** bring the job back and prove that nothing was lost and nothing was
counted twice.

1. **Confirm it is dead.** `pgrep -af stream_job.py` prints nothing.
   **Find out why,** for the post-mortem: read the end of its log.

   ```bash
   docker compose exec spark sh -c "tail -n 30 /tmp/stream_job.log"
   ```

   A Python traceback or `ERROR` line means it crashed: note the error. A log
   that simply stops after a normal `batch=` or `progress` line means the
   process was killed from outside (a person, or the machine running out of
   memory; `docker compose ps` shows whether the container restarted).
2. **Do not touch** the checkpoint, the landing folder or the tables. The
   checkpoint is what lets the job finish the batch it was in.
3. **See what was in flight.** Spark records a batch's files before
   processing it (offsets) and marks the batch done after the database
   commit (commits):

   ```bash
   docker compose exec spark sh -c "cd /opt/kloudkart/checkpoints/shopper_events_ingest && echo last batch started: \$(ls offsets | sort -n | tail -1) && echo last batch done: \$(ls commits | sort -n | tail -1)"
   ```

   - **Started equals done:** nothing was in flight. The job died between
     batches. The files that arrived since are waiting in `landing/` and go
     into the next batch. The last `batch=` line and the alert email's
     "oldest … waiting" file mark when it died. Go to step 4.
   - **Started is one higher than done:** that batch, `N`, was in flight.
     Check what of it reached the database: replace `N` below with that
     number. Batch numbers restart when a checkpoint is replaced (section 8),
     so the query only looks at the last day:

   ```bash
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT count(*) FROM activity.file_ingestion_log WHERE batch_id = N AND committed_at > now() - interval '1 day';"
   ```

   It is `0` when the job died before or during its database transaction,
   because PostgreSQL rolled the transaction back. If it shows files, the job
   died after the database commit but before Spark marked the batch done. The
   gap is a few milliseconds, and a kill can land in it.
   Both cases are safe: on restart Spark re-runs batch `N` with exactly the
   same files, and anything already stored is skipped as a duplicate.
4. **Start the job** (the `spark-submit` line in section 2). If a batch was in
   flight, its first batch re-runs batch `N`; otherwise it starts at the next
   number. Allow 20 to 40 s before the first `batch=` line (section 2).
5. **Wait until it has caught up.** `landing/` should hold 0–3 files and the
   checker's lag should be under 10 s. The checker still says `state=FIRING`
   for 30 s after that (three healthy checks), then `state=OK`, and a
   `[CLEARED]` email arrives. Expect a `[FIRING]` email if the job was down
   more than 30 s.
6. **Reconcile** (section 7). All checks must pass. The feed can keep running.

## 6. Drill 2: a change to how the scoreboard is aggregated

Examples: 5-minute windows instead of 1-minute, a new count (sessions, revenue),
or another breakdown (category and device).

**What happens to the checkpoint: keep it.** The checkpoint only records
which files have been read. It holds no running totals: the scoreboard is
computed in PostgreSQL from the event table, not inside Spark. A change to
the aggregation does not touch the checkpoint, and the job restarts on it.
Spark allows the batch-processing code to change between restarts. Deleting
the checkpoint would only make the job re-read the landing folder for
nothing.

**Where correct history for the day comes from: the event table.** It holds
every stored event, each once. The rebuild recounts the whole scoreboard from
it in one transaction.

1. **Make the change in code.**
   - The window size is `SCOREBOARD_WINDOW` in `jobs/scoreboard.py`; the
     counting is the SQL in the same file.
   - If the table needs a new column or key, add a new numbered file in
     `sql/` (for example `007_alter_category_scoreboard.sql`). Never edit a
     file that has already been applied.
2. **Tell the Operations analyst** when the scoreboard will switch over. The
   job is stopped for under a minute; if that passes 30 s, a `[FIRING]` and a
   `[CLEARED]` email follow.
3. **Stop the job** (section 2). New files wait in `landing/`; nothing is
   lost.
4. **Record the event table** now that nothing is writing to it. Save the
   output:

   ```bash
   docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT count(*) AS events, sum(revenue_ghs) AS revenue, md5(string_agg(event_id, ',' ORDER BY event_id)) AS ids FROM activity.shopper_events;"
   ```

5. **Apply any new SQL file**, then rebuild the scoreboard from the event
   table (one transaction; readers see the old scoreboard until it commits).
   The last line says how many windows were rebuilt and their size:

   ```bash
   docker compose exec spark python3 /opt/kloudkart/jobs/apply_schema.py
   docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py
   ```

6. **Run step 4's query again.** It must be identical: the switch-over did
   not touch a single event.
7. **Start the job** (section 2). It picks up the waiting files and updates
   the scoreboard with the new rule.
8. **Prove the switch-over** once the job has caught up: reconcile (section 7).
   - **Scoreboard totals:** each category's totals equal its event counts.
     A double count or a gap would show here.
   - **Windows differing from a recount:** 0. Every window, in the new size,
     equals an independent recount of the event table.
   - **No window of the old size is left:**

     ```bash
     docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT count(*) AS windows, min(window_end - window_start) AS smallest, max(window_end - window_start) AS largest FROM activity.category_scoreboard;"
     ```

9. **To roll back,** undo the code change and repeat steps 3 to 8.

If the new rule needs a field the event table does not store (for example
`ab_variant`, which is not kept), the history cannot come from the event
table. It would have to be re-read from the archived files. That is a
backfill, not covered here: escalate before promising Operations a date.

## 7. Reconcile: prove the numbers are exactly right

Run it when the job has caught up. The feed can keep running: a file that
landed less than 30 s ago and is not stored yet is counted as waiting, not as
missing.

```bash
docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
```

| Section | Must show |
|---|---|
| The feed against the file ingestion log | `feed_files_not_logged` = 0, `logged_files_not_in_feed` = 0, `files_with_different_rows` = 0. Every file the feed delivered was stored with every one of its rows, counted independently of Spark. `files_waiting_within_target` (landed under 30 s ago, not stored yet) and `files_landed_during_check` (stored while the report was reading the folders) can be above 0 while the feed runs; neither is a failure. A file waiting longer fails the check |
| File ingestion log | `data_rows` = `inserted` + `duplicates` + `quarantined` |
| Stored tables against the log | `events_stored` = `events_logged`, `events_without_file_log` = 0 |
| Scoreboard totals against the event table | Each pair of columns equal |
| Scoreboard windows that differ from a fresh recount | `windows_not_matching` = 0 |

The report ends with `PASSED`, or with `FAILED:` and what disagrees, and then
exits with code 1.

`quarantine_lines_stored` can be lower than `quarantine_rows_logged`. A bad line
that arrives twice, re-sent or re-run, is logged twice but stored once.

## 8. The checkpoint: when you may delete it

The checkpoint lives in the Docker volume `spark_checkpoints`, at
`/opt/kloudkart/checkpoints/shopper_events_ingest` inside the `spark`
container.

**Never delete it:**

- after a crash: restarting on it is the recovery (section 5);
- to fix wrong counts: deleting it does not change the database. Rebuild the
  scoreboard instead (section 6, step 5);
- for a scoreboard change: section 6;
- while the job is running.

**It is safe to delete it** when the job is stopped and the change is to
where or how files are read. Examples: another landing folder, another file
pattern, or a switch to a message queue. Spark refuses to start on a
checkpoint that does not match such a change. With a new checkpoint the job
reads every file in `landing/` again. Those are only files not yet stored
plus the last batch's files, and the sink skips anything already stored.
Archived files are not re-read; they are already stored.

```bash
docker compose exec spark pkill -f stream_job.py
docker compose exec spark rm -rf /opt/kloudkart/checkpoints/shopper_events_ingest
```

**Never move files out of `landing/` by hand.** The job moves each file to the
archive once it is stored. A file moved by hand before that is never stored.

## 9. Other situations

- **The shop re-sends files** (the re-upload incident). Nothing to do: re-sent
  rows are counted as duplicates and nothing changes. The reconciliation's
  `duplicates` rises and the event and scoreboard totals do not.
- **Re-sending files on purpose** to re-test it:
  `python event_generator.py --replay ./archive/opt/kloudkart/landing --out ./landing`.
- **The archive grows** by about 260 MB a day at normal volume. Keep 35 days
  of it (one Finance month plus a margin for its close, about 9 GB): long
  enough to re-read any file Finance or a reconciliation questions within the
  month. Deleting archived files never changes the tables, but anything deleted
  can no longer be re-read for a backfill. Once a week, from the project folder
  (bash):
  `find archive/opt/kloudkart/landing -name 'events_*.csv' -mtime +35 -delete`.
- **PostgreSQL was down.** A batch that cannot reach the database fails, and
  the job stops. Start PostgreSQL (`docker compose up -d db`), then start the
  job: it re-runs the failed batch (section 5). Not rehearsed: the drills
  covered a killed job, not a lost database.
