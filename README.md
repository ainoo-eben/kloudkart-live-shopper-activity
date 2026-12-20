# Kloud Kart live shopper activity

A Spark Structured Streaming pipeline that turns Kloud Kart's shopper-event
feed (CSV micro-batches dropped into a folder) into PostgreSQL tables that
can be queried within 30 seconds, with a per-category scoreboard, safe
handling of duplicates and late data, and a freshness alert.

**Measured on.** Every throughput and latency figure in this repository was
measured on one machine: the Spark container limited to 2 CPUs and 4 GB
(2 GB driver), on an Intel Core i7-1165G7 host (4 cores, 8 threads, 31.7 GB
RAM), Windows 11, Docker Desktop, with PostgreSQL 16.16 in its own container
(`runs/run_log.md`).

## Reading order

In the brief's order of deliverables:

1. `docs/data_findings.md`: every problem in the feed, ranked by risk to revenue, with a row-by-row reconciliation.
2. The pipeline: this README (Setup, Database schema, Streaming job, Scoreboard), `jobs/` and `sql/`.
3. The decisions: `decisions/ADR-001-write-each-batch-in-one-postgresql-transaction.md` (writing to PostgreSQL), `decisions/ADR-002-duplicate-safety-by-key-and-scoreboard-recount.md` (duplicate safety), `decisions/ADR-003-count-late-events-and-settle-minutes-after-30-minutes.md` (late data), and `docs/latency_report.md`.
4. The load test (Load test, below) and `decisions/ADR-004-spark-not-justified-at-this-volume.md`, "Is Spark justified at this volume?".
5. The freshness alert (Freshness alert, below).
6. `docs/runbook.md` and the two drills (Operations, below), and `docs/postmortem.md` on drill 1.
7. `docs/client_memo.md`: the one-page memo to Nana.
8. `docs/improvement.md`: the improvement beyond the brief, the cart conversion watch.

## Assumptions

- The simulator runs about 16 times faster than the business (874 purchases in 20 minutes against 4,000 orders a day); load-test rates are at feed scale (`docs/data_findings.md`, Normal feed volume).
- A flash sale doubles the normal rate for two hours: my reading of the brief's "doubles a normal day's traffic in a two-hour window". Read instead as a whole extra day's traffic within two hours (13 times the normal rate), tripled traffic would peak at about 1,020 events/s at feed scale, still below the 1,600 the load test held (ADR-004).
- Finance's day is the UTC calendar date of the event, not of its arrival (F-05).
- `event_id` identifies one real event; the source system does not re-use ids for new events (ADR-002).
- A file's modification time is the moment it landed: host, container and database clocks agree within 0.3 s (`docs/latency_report.md`, Method).
- Rows from Lagos are genuine shoppers; the brief sets no location limit (`docs/data_findings.md`, Looked wrong, is not wrong).

## Known limitations

- The timings are specific to Docker Desktop's shared folders on Windows (`docs/latency_report.md`, Caveats).
- Both drills were rehearsed by me on 2026-12-15; the instructor's live drills have not taken place yet, so `docs/postmortem.md` covers my rehearsal of Drill 1.
- Recovery from a PostgreSQL outage is written down but not rehearsed (`docs/runbook.md`, section 9).
- The runbook was followed cold by AI agents standing in for a teammate, not by a person (`docs/runbook.md`, header).
- A file read while still being written is caught afterwards by the per-file reconciliation, not prevented (F-12).
- A late correction can change a settled scoreboard minute or a closed Finance day; it is counted and reported, never dropped (ADR-003).
- The Kafka stretch was not attempted. The provided Redpanda service and the Kafka jars in `spark/Dockerfile` are left in place, unused.
- What `docs/data_findings.md` lists under "Could not verify", including agreement with Finance's own figures.

## Prerequisites

- Docker Desktop with Docker Compose v2 (verified with Docker 29.9.2,
  Compose 5.6.1).
- Python 3.10 or later on the host, to run the event generator. The
  generator uses only the standard library.
- The cohort name given by the instructor (it seeds the feed).

All runtime components are pinned:

| Component | Version | Where it is pinned |
|---|---|---|
| PostgreSQL | 16.16 | `docker-compose.yml` |
| Spark (Scala 2.13, Java 17, Python 3.10.12) | 4.1.3 | `spark/Dockerfile` |
| PostgreSQL JDBC driver (provided, unused: the pipeline writes through psycopg) | 42.7.13 | `spark/Dockerfile` |
| psycopg, psycopg-binary (and its dependency typing_extensions) | 3.3.6 (4.16.0) | `spark/Dockerfile` |
| Mailpit (alert inbox) | v1.31.3 | `docker-compose.yml` |
| Redpanda (provided for the Kafka stretch; not used) | v26.2.3 | `docker-compose.yml` |
| spark-sql-kafka 4.1.3, kafka-clients 3.9.1, commons-pool2 2.12.1 (provided for the Kafka stretch; not used) | as listed | `spark/Dockerfile`, each checked against its Maven Central SHA-1 |

## Setup

1. Create `.env` from the template and set the same strong password for
   `POSTGRES_PASSWORD` and `PGPASSWORD`. `.env` is git-ignored and is the
   only place a password exists.

   ```bash
   cp .env.example .env
   ```

   ```powershell
   Copy-Item .env.example .env
   ```

2. Start PostgreSQL and the Spark runtime (the same command in bash and
   PowerShell):

   ```
   docker compose up -d --build
   docker compose ps
   ```

   Expected: `db` reports `healthy` and `spark` reports `Up`.

   If a host port is already taken by another process, change it in `.env`
   (`POSTGRES_PORT`, `SPARK_UI_PORT`, `MAILPIT_UI_PORT`, `MAILPIT_SMTP_PORT`)
   and run the command again. The container-side ports never change.

Git Bash on Windows rewrites arguments that look like Unix paths
(`/opt/...`) before Docker sees them. Prefix container commands with
`MSYS_NO_PATHCONV=1` in Git Bash; PowerShell and Linux or macOS shells
need nothing extra.

Reproduced from scratch on 2026-12-15 (commit `167b11e`, plus the revised
watch view) and again on
2026-12-20 (commit `a54ceff`; since then only the latency report's columns
changed): a fresh clone and a copy of `.env`, run as a separate compose
project with new, empty volumes, followed this README through a 3-minute
feed, a rerun on the same checkpoint and a re-upload. Both times nothing was counted twice, no file took over 30 s, the
reconciliation passed and the schema checks passed 6 of 6
(`runs/run_20261215T2342Z_clean_reproduction/query_results/`,
`runs/run_20261220T2038Z_clean_reproduction/query_results/`).

## Database schema

All tables live in the `activity` schema. The SQL is in `sql/`, one numbered
file per object, each idempotent, so it is safe to apply on every start.

| Table | Grain | How it stays duplicate-safe |
|---|---|---|
| `activity.shopper_events` | One row per unique event | Primary key `event_id`; inserts use `ON CONFLICT DO NOTHING`, so the first copy wins |
| `activity.quarantined_rows` | One row per distinct rejected line | Primary key `line_hash`, so a replayed or re-uploaded bad line is stored once; the original line is kept with its reason |
| `activity.category_scoreboard` | One row per category per one-minute event-time window | Primary key `(category, window_start)`; absolute counts are upserted, never added to |
| `activity.file_ingestion_log` | One row per ingested file | Primary key `source_file`; holds landed and committed times (latency) and a per-file row balance check |

One view reads the scoreboard: `activity.cart_conversion_watch` (one row per
category), the improvement beyond the brief, described in `docs/improvement.md`.

Apply the schema, prove its constraints, and empty the tables (the same
commands in bash and PowerShell; Git Bash needs `MSYS_NO_PATHCONV=1` in
front):

```
docker compose exec spark python3 /opt/kloudkart/jobs/apply_schema.py
docker compose exec spark python3 /opt/kloudkart/jobs/check_schema.py
docker compose exec -e CONFIRM_RESET=yes spark python3 /opt/kloudkart/jobs/reset_tables.py
```

`check_schema.py` runs six checks inside a transaction it rolls back, so it
leaves no data behind; the scoreboard check runs the pipeline's own recount.
Latest result: 6 of 6 passed; applying the schema twice changed nothing; the
reset refused without confirmation
(`runs/run_20261215T2314Z_audit_fixes_verification/query_results/schema_check.md`).
`reset_tables.py` is destructive and refuses to run without
`CONFIRM_RESET=yes`.

## Streaming job

`jobs/stream_job.py` watches `landing/`, picks up each file as it lands,
applies the feed contract, and stores every micro-batch in one PostgreSQL
transaction: countable events, quarantined lines, and one ingestion-log row
per file. It applies the schema itself on start and runs until stopped.
Once a file's batch has committed, Spark moves the file to
`archive/opt/kloudkart/landing/` (Spark keeps the file's full path under the
archive folder), so `landing/` only ever holds files not yet stored. Spark
lists the whole landing folder on every trigger, and on Docker Desktop's
shared folder that costs about 2.5 ms per file; without archiving, the
listing alone would use up the 24 s of the 30-second budget left after the
trigger wait and processing, after about 8 hours of feed
(`docs/latency_report.md`).

The checkpoint (which files are done, and the batch in flight) lives in the
Docker volume `spark_checkpoints` (`CHECKPOINT_DIR` in `.env.example`), not in
a folder on the host: on Docker Desktop's shared folder, Spark's checkpoint
bookkeeping added about 2 s to every trigger from batch 109 on. To start the
job from scratch, stop it and delete its checkpoint:

```bash
MSYS_NO_PATHCONV=1 docker compose exec spark rm -rf /opt/kloudkart/checkpoints/shopper_events_ingest
```

```bash
MSYS_NO_PATHCONV=1 docker compose exec -e RUN_ID=run_20261215T1131Z_ingest_rebuild spark \
    spark-submit /opt/kloudkart/jobs/stream_job.py
```

```powershell
docker compose exec -e RUN_ID=run_20261215T1131Z_ingest_rebuild spark `
    spark-submit /opt/kloudkart/jobs/stream_job.py
```

`RUN_ID` labels every row the run writes; without it, the job names the run
from its start time. Settings, all optional: set them in `.env` (compose passes
them into the container) or with `docker compose exec -e`:

| Variable | Default | Why |
|---|---|---|
| `TRIGGER_INTERVAL` | `5 seconds` | A file waits at most one interval before its batch starts; 5 s is a sixth of the 30-second budget |
| `MAX_FILES_PER_TRIGGER` | `100` | Bounds a catch-up batch after a restart or a re-upload, so freshness recovers in steps |

Every batch logs two lines:
- what it stored, and where the batch's time went: `batch=… files rows
  inserted duplicates quarantined windows seconds spark_seconds write_seconds`.
  `spark_seconds` is reading and cleaning; `write_seconds` is the PostgreSQL
  transaction;
- Spark's own timing of it: `progress batch=… duration_ms=…`. `latestOffset`
  is the folder listing, `walCommit` and `commitOffsets` are the checkpoint
  writes, and `addBatch` is the two together.

Measure landed-to-queryable latency for a run (read-only):

```
docker compose exec spark python3 /opt/kloudkart/jobs/measure_latency.py <run id>
```

Check what the pipeline stored against what the feed delivered (read-only; it
ends with `PASSED`, or with `FAILED: <what disagrees>` and exit code 1). It can
run while the feed is live: a file that landed under 30 s ago and is not stored
yet is reported as waiting, not as missing; one waiting longer fails the check:

```
docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
```

### What it survives (evidence)

| Test | Result | Evidence |
|---|---|---|
| Backlog of 397 files | 30,931 events, GHS 1,886,403.89 revenue: identical to the profiling report | `runs/run_20261215T1126Z_ingest_backlog/query_results/reconcile_after_backlog.md` |
| Re-upload of 198 files (`--replay`) while running | 0 events inserted; events and revenue unchanged | `runs/run_20261215T1126Z_ingest_backlog/query_results/reconcile_after_replay.md` |
| Killed with `kill -9` while batch 2 was in flight, then restarted | Batch 2 had not reached the database; on restart it re-ran with the same 100 files, and every count matched | `runs/run_20261215T1131Z_ingest_rebuild/query_results/` |
| Restarted on its checkpoint, then 198 files re-uploaded from the archive | Restart re-processed 0 files; re-upload inserted 0 events and touched 0 scoreboard windows; scoreboard fingerprint identical | `runs/run_20261215T1936Z_replay_from_archive/query_results/` |
| Rebuilt from empty over all 595 files | 47,299 data rows = 30,931 inserted + 16,124 duplicates + 244 quarantine arrivals (166 distinct lines); events and revenue identical to the first run | `runs/run_20261215T1131Z_ingest_rebuild/query_results/reconcile_after_crash_recovery.md` |

## Scoreboard

`activity.category_scoreboard` holds views, cart adds and purchases per
category per one-minute window of event time. It is never added to. In the
same transaction that stores a micro-batch, the windows that gained new events
are recounted from `activity.shopper_events` and overwritten with the absolute
totals (`jobs/scoreboard.py`). So the scoreboard is exactly as duplicate-safe
as the event table: a duplicate or re-sent row inserts no event and touches no
window, and a late event recounts the minute it happened in, however late it
arrives.

No event is dropped for lateness. A minute is settled 30 minutes after it
ends; an event that lands later is a late correction, counted like any other
and reported by `reconcile.py` (events, purchases and revenue by lateness).
Why 30 minutes, and why not a Spark watermark:
`decisions/ADR-003-count-late-events-and-settle-minutes-after-30-minutes.md`.

Rebuild it from history at any time, also while the job runs (one
transaction; readers never see a half-built scoreboard):

```
docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py
```

`reconcile.py` checks every window against an independent recount of the
event table.

| Test | Result | Evidence |
|---|---|---|
| Live run, 5-minute feed | Current minute updated every few seconds (snapshot at 12:24:39Z: window 12:24 last updated 12:24:33Z); 134 windows, 0 differing from a recount | `runs/run_20261215T1221Z_live_scoreboard/query_results/scoreboard_mid_run_snapshot.txt`, `reconcile_before_replay.md` |
| Re-upload of 48 files during the live run | 0 events inserted, 0 windows touched; scoreboard fingerprint (window count plus an MD5 of every row) identical before and after | `runs/run_20261215T1221Z_live_scoreboard/query_results/scoreboard_fingerprint_*_replay.txt`, `reconcile_after_replay.md` |
| Rebuilt from empty after the live run | Same 134 windows and same fingerprint as the scoreboard built batch by batch; 0 windows differing from a recount | `runs/run_20261215T1221Z_live_scoreboard/query_results/scoreboard_fingerprint_after_rebuild.txt`, `reconcile_after_rebuild.md` |

## Freshness alert

`jobs/freshness_alert.py` emails the on-call data engineer when landed shopper
data is not queryable within 30 seconds, and again when it recovers. It runs
as its own process, not inside the streaming job, so a dead job cannot
silence its own alert. Start Mailpit (the inbox is http://localhost:<MAILPIT_UI_PORT>, 8025 by default),
then the checker:

```
docker compose --profile alerts up -d mailpit
docker compose exec spark python3 /opt/kloudkart/jobs/freshness_alert.py
```

**What it measures.** Every check takes the worse of two figures:
- the age of the oldest file in `landing/` that is not yet in
  `activity.file_ingestion_log`. A stopped or stuck job shows up here: its
  files wait, and their age grows;
- the worst landed-to-queryable time of the files committed since the last
  check. A slow job shows up here even when it catches up between checks.

**Settings** (optional, in `.env` or with `docker compose exec -e`; the defaults are the values below):

| Variable | Default | Why |
|---|---|---|
| `FRESHNESS_THRESHOLD_SECONDS` | `30` | The freshness bar in the brief |
| `FRESHNESS_CHECK_INTERVAL_SECONDS` | `10` | A breach is noticed at most 10 s late, a third of the bar, for one small query and one folder listing per check |
| `FRESHNESS_HEALTHY_CHECKS_TO_CLEAR` | `3` | It fires on the first breach: a file older than 30 s has already missed the target. It clears only after 30 s of healthy checks, so a lag hovering around 30 s in a flash sale stays one incident and doesn't fire and clear every few checks |
| `FRESHNESS_REMINDER_INTERVAL_SECONDS` | `1800` | While firing, one reminder every 30 minutes instead of one email per check |
| `ALERT_SMTP_HOST`, `ALERT_SMTP_PORT` | `mailpit`, `1025` | The compose `alerts` profile |
| `ALERT_FROM`, `ALERT_TO` | `kloudkart-pipeline@kloudkart.example`, `data-oncall@kloudkart.example` | The on-call address; Mailpit accepts any address |

So one outage sends exactly one FIRING email and one CLEARED email, plus a
reminder every 30 minutes if it lasts that long. If an email cannot be sent,
the state is left unchanged and the next check tries again. If the database
cannot be read, that counts as a breach, and the email says freshness is
unknown and why. The runbook creates the tables before it starts the checker,
so a brand-new database does not raise this alarm.

**Who acts and what they do first.** The on-call data engineer. The email
points to `docs/runbook.md`, section 4, and lists the first steps: check that the streaming job is running and restart it
if not (it resumes from its checkpoint without double counting). Otherwise,
read its last `progress batch=` line to see which step is slow, then check
PostgreSQL. If the lag is not falling within 15 minutes, tell the Operations
analyst the live dashboard is behind.

| Test | Result | Evidence |
|---|---|---|
| Streaming job killed (`kill -9`) at 20:25:53Z during a live feed, restarted at 20:27:56Z | FIRING email at 20:26:25Z (oldest waiting file 34 s old); lag peaked at 147.5 s; the restarted job caught up on 46 files in one batch by 20:28:18Z (`restart_first_batches.txt`); CLEARED email at 20:28:55Z after three healthy checks; 2 emails in total for the outage; all 12,607 rows reconciled | `runs/run_20261215T2023Z_freshness_alert/query_results/mailpit_inbox.md`, `freshness_checker_log.txt`, `reconcile.md` |
| After the code audit: job stopped with the runbook's stop command at 23:18:22Z during a live feed, restarted at 23:19:22Z | FIRING email at 23:18:57Z (35 s behind); 23 waiting files stored in one batch at 23:19:38Z, 28 by the next check at 23:19:47Z; CLEARED email at 23:20:17Z after three healthy checks; 2 emails; reconcile PASSED over all 10,694 files and 1,780,895 rows | `runs/run_20261215T2316Z_refactor_end_to_end/query_results/timeline.txt`, `batches.txt`, `alert_transitions.txt`, `mailpit_inbox.txt`, `reconcile.md` |

## Operations

`docs/runbook.md` is for the on-call engineer: how to start, stop and check the
job; how to tell healthy from slow, stuck or dead; what to do when the
freshness alert fires; step-by-step recovery for a killed job (Drill 1) and for
a change to the scoreboard's aggregation (Drill 2); and when the checkpoint may
be deleted. Both drills were rehearsed by following it word for word (Drill 2's
steps were reordered afterwards; the runbook's header says how), and the
killed-job recovery was then followed cold, twice, by a tester with no access
to the code: an AI agent standing in for the teammate the brief asks for, not a
person.

| Drill | Result | Evidence |
|---|---|---|
| 1: job killed (`kill -9`) at the moment its database transaction was open | The in-flight batch had committed in PostgreSQL but not in Spark's checkpoint; on restart it re-ran with the same files and inserted nothing. All 120 files and 9,501 rows the feed delivered are stored, each file with its exact row count; scoreboard 0 mismatches | `runs/run_20261215T2039Z_drill1_job_killed/query_results/` |
| Runbook followed cold, first attempt: job killed during a live feed on a fresh copy | Job restarted 29 s after the tester started reading, but the reconciliation could not pass while the feed ran (it counted a file landed seconds earlier as missing); also a false alarm on a brand-new database and eight smaller gaps. All fixed. Nothing was lost: 160 files and 12,600 rows once the feed ended | `runs/run_20261220T0922Z_runbook_cold_test/query_results/tester_report.md` |
| Runbook followed cold, second attempt, after the fixes | No blocker. Restart 21 s after the tester started reading; `[CLEARED]` 72 s in; reconciliation PASSED during the live feed, and over all 143 files and 11,790 rows after it | `runs/run_20261220T0947Z_runbook_cold_retest/query_results/tester_report.md` |
| 2: scoreboard switched from 1-minute to 5-minute windows during a live feed, then rolled back | Checkpoint kept; history rebuilt from the event table in one transaction; events identical before and after; 0 windows of the old size left; totals equal the event table; 0 mismatches after the switch and after the rollback; no alert | `runs/run_20261215T2047Z_drill2_scoreboard_change/query_results/` |

## Load test

`tools/load_test.py` runs on the host with the streaming job and the freshness
checker already running (`docs/runbook.md`, section 2). It raises the feed
rate step by step: today's 26.2 events/s, tripling (79), tripling plus a
flash sale (158), then 400, 800 and 1,600 events/s, then 2,400 and on up to
12,800 if freshness still holds. Each step runs 3 minutes. The driver records the rate
achieved, landed-to-queryable time, container CPU and memory, and alert
emails, and stops at the first step where freshness breaks (any file over 30 s).

```
python tools/load_test.py <run id>
```

Result (`runs/run_20261215T2154Z_load_test/query_results/load_test.md`): the
30-second bar held up to 1,600 events/s (p95 9.32 s), about 61 times today's
feed, and broke at 2,400 (p95 146.75 s). The generator reached every rate
asked, and no alert fired until the breaking step. What that means for the
choice of Spark is in
`decisions/ADR-004-spark-not-justified-at-this-volume.md`.

## Run the feed

The generator runs on the host and writes CSV micro-batches into `landing/`.
The cohort name seeds the feed, so the same cohort always produces the same
sequence of events and defects. Event times and file names follow the clock,
and the generator paces itself with sleeps, so timestamps, latency and
throughput change from run to run; every figure in the documents names the
run it came from (`runs/run_log.md`). This project uses cohort `cohort_1`.

```
python event_generator.py --cohort cohort_1 --out ./landing
```

The default run writes one file about every 3 seconds for 20 minutes. Other
options (`--minutes`, `--flash-sale`, `--rate`, `--replay`) are described in
the generator's header. The files the job has stored are in the archive, so
replay the re-upload incident from there:

```
python event_generator.py --replay ./archive/opt/kloudkart/landing --out ./landing
```

## Profile the feed

The profiling job reads every file in one folder, `landing/` by default,
applies the same contract as the pipeline, and prints a markdown report. It
never writes or deletes. After the streaming job has run, its files are in
the archive: add `/opt/kloudkart/archive/opt/kloudkart/landing` to the command.

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark spark-submit /opt/kloudkart/jobs/profile_feed.py
```

```powershell
docker compose exec -T spark spark-submit /opt/kloudkart/jobs/profile_feed.py
```

## Repository layout

| Path | Contents |
|---|---|
| `docker-compose.yml`, `spark/Dockerfile` | Runtime: PostgreSQL and the Spark container (provided; every image pinned by tag and digest) |
| `.env.example` | Configuration template, no secrets |
| `.gitignore` | Keeps `.env`, runtime data (`landing/`, `checkpoints/`, `archive/`), raw run `.log` files, Python caches and local course material out of Git |
| `ruff.toml` | Lint and format settings for `jobs/` and `tools/` (Python 3.10, the Spark container's version) |
| `event_generator.py` | Feed simulator (provided, run as shipped) |
| `jobs/feed_contract.py` | The feed's data contract: parsing, normalisation, quarantine rules and quality flags, shared by every job |
| `jobs/settings.py` | Settings every job and tool shares: folders, the feed's file pattern, the freshness target, the settling threshold, the log format; no Spark needed |
| `jobs/runtime.py` | The Spark session (local mode sized to the CPU quota, UTC) |
| `jobs/database.py` | PostgreSQL connection from the standard `PG*` variables; no Spark needed |
| `jobs/apply_schema.py` | Applies `sql/` in order, in one transaction |
| `jobs/check_schema.py` | Proves duplicate safety and constraints; rolls back its test rows |
| `jobs/reset_tables.py` | Empties every pipeline table; guarded by `CONFIRM_RESET=yes` |
| `jobs/profile_feed.py` | Batch profiling report over one folder of feed files |
| `jobs/freshness_alert.py` | Freshness checker: emails the on-call engineer when landed data is over 30 s from queryable, and when it recovers |
| `jobs/measure_latency.py` | Landed-to-queryable latency for one run, from the file ingestion log |
| `jobs/stream_job.py` | The streaming pipeline: watches the landing folder and stores each micro-batch |
| `jobs/event_sink.py` | Writes one micro-batch to PostgreSQL in one transaction, duplicate-safely, and refreshes the scoreboard windows it touched |
| `jobs/scoreboard.py` | Scoreboard window rule and the SQL that recounts windows from the event table |
| `jobs/rebuild_scoreboard.py` | Rebuilds the whole scoreboard from the event table in one transaction |
| `jobs/benchmark_plain_python.py` | The feed contract in plain Python without Spark: the simpler design's cleaning speed, checked against the pipeline's results |
| `jobs/reconcile.py` | Read-only reconciliation: the feed's files and rows against the per-file log, stored data against the log, every scoreboard window against a recount, and events by lateness |
| `sql/` | One idempotent file per schema object (`001_create_schema.sql` … `006_create_cart_conversion_watch.sql`) |
| `runs/run_log.md` | Index of every deliberate run; each number in a document traces back to a row |
| `runs/<run id>/query_results/` | Saved outputs that documents cite (raw `.log` files stay local and are git-ignored) |
| `docs/data_findings.md` | Every feed problem, how it was detected, its effect on Nana's numbers, and how it is handled |
| `docs/latency_report.md` | Measured landed-to-queryable time, and the two fixes that keep it flat |
| `docs/runbook.md` | For the on-call engineer: operating the pipeline and recovering from both incident drills |
| `docs/postmortem.md` | Blameless post-mortem of drill 1, the job killed mid-batch |
| `docs/client_memo.md` | One-page memo to Nana, in business language |
| `docs/improvement.md` | The improvement beyond the brief: a per-category alert when cart adds stop turning into purchases |
| `decisions/` | Architecture decision records: ADR-001 how batches are written to PostgreSQL, ADR-002 duplicate safety, ADR-003 late data, ADR-004 whether Spark is justified |
| `tools/load_test.py` | Host-side load test driver: rising feed rates, latency, container CPU and alerts per step |

## Conventions

| Dimension | Convention |
|---|---|
| Document structure | The course house templates: ADR, data findings, client memo, improvement beyond the brief, and measurement report |
| File names | snake_case (`data_findings.md`, `client_memo.md`, `improvement.md`), except ADRs |
| ADR files | `decisions/ADR-00N-short-slug.md`, as the house template requires |
| Headings | Sentence case, using the template's headings exactly where a template applies |
| Document voice | First person ("I chose…"), as the templates are written |
| ADR alternatives | Alternative A / Alternative B / Alternative C |
| Finding ids and severity | `F-01`, `F-02`…; severity Critical, High, Medium or Low, defined in `docs/data_findings.md` |
| Timestamps | UTC throughout. In prose ISO 8601 with `Z` (`2026-12-15T09:09:24Z`, or `20:42:25Z` within one day); timelines whose heading says "All times UTC" and lines copied from logs keep the log's format |
| Run IDs | `run_<UTC start YYYYMMDDTHHMMZ>_<purpose>` |
| Python style | `ruff check jobs tools` and `ruff format jobs tools` (ruff 0.17.7) pass with `ruff.toml`; `event_generator.py` is kept as delivered |
| Commits | Conventional Commits, one logical change each, with a body when not trivial |

## Changes to the provided files

| File | Change | Reason |
|---|---|---|
| `docker-compose.yml` | `postgres:16` pinned to `postgres:16.16` and its digest | A floating tag can change between runs; the digest is the one `postgres:16` resolved to on 2026-12-15 |
| `docker-compose.yml`, `spark/Dockerfile` | Redpanda, Mailpit and the Spark base image pinned by digest as well as tag | A re-pushed tag cannot change the runtime under the measurements |
| `spark/Dockerfile` | `typing_extensions==4.16.0` pinned next to psycopg | psycopg installs it as a dependency; unpinned, a rebuild could pull a newer version (4.16.0 is the version the image already had) |
| `spark/Dockerfile` | Header comment marks the PostgreSQL JDBC driver as unused | The pipeline writes through psycopg (`jobs/event_sink.py`); the comment said the driver writes to the analytics database |
| `docker-compose.yml` | Optional tunables (`TRIGGER_INTERVAL`, `MAX_FILES_PER_TRIGGER`, `FRESHNESS_*`, `ALERT_*`) passed through from `.env` | Without this, a value set in `.env` never reached the container; unset, the code's default applies |
| `docker-compose.yml`, `.env.example` | Comments that addressed the student ("your job", "it is graded") or contradicted the checkpoint volume reworded; `.env.example` lists the optional tunables, commented out | The files describe this pipeline as it is |
| `docker-compose.yml` | Repaired a comment where two lines had been joined | Readability only |
| `docker-compose.yml` | `sql/` mounted read-only into the Spark container | The pipeline applies the schema itself at start, so the database reproduces from the feed and `.env` alone |
| `.env.example` | Optional `MAILPIT_HOST` (commented out; unset means `localhost`) | The load test reads the inbox to record alerts per step; the host comes from configuration like the port, not from code |
| `.env.example` | `CHECKPOINT_DIR=spark_checkpoints` instead of `./checkpoints` | The compose file's own option for slow shared folders: the checkpoint on a Docker volume keeps Spark's per-trigger overhead flat instead of adding about 2 s from batch 109 on (`docs/latency_report.md`) |
| `docker-compose.yml` | `archive/` mounted into the Spark container as `ARCHIVE_DIR` | The streaming job moves committed files there, so the landing folder it lists on every trigger stays small (`docs/latency_report.md`) |
| `docker-compose.yml` | `SPARK_CPUS` passed into the Spark container | The CPU quota does not hide the host's 8 hardware threads from the JVM; jobs run `local[SPARK_CPUS]` so Spark does not oversubscribe its 2-CPU quota |
