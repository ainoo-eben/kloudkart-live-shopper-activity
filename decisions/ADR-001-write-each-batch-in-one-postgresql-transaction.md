# ADR-001: Write each micro-batch to PostgreSQL in one transaction, from the driver, with COPY

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ebenezer Ainoo

Every throughput and timing figure here was measured on the Spark container limited to 2 CPUs and 4 GB (2 GB driver), on an Intel Core i7-1165G7 host (4 cores, 8 threads, 31.7 GB RAM), Windows 11, Docker Desktop, with PostgreSQL 16.16 in its own container.

## Context

Nana needs shopper events queryable in PostgreSQL within 30 seconds of a file
landing, and numbers that match Finance exactly. A micro-batch writes to four
tables:

- the event table;
- the quarantine table;
- the category scoreboard;
- the file ingestion log.

Two things make the write hard:

- **Crashes.** Spark records a micro-batch as done (its commit file) only
  after the sink returns. If the job dies between the database write and that
  record, Spark runs the same batch again on restart. If it dies during the
  write, a non-atomic sink leaves part of the batch stored.
- **Size.** A batch is small: about 80 rows per file, up to 100 files per
  batch, so at most a few thousand rows at today's 26.2 events per second.

Spark has no built-in transactional PostgreSQL sink. Its JDBC writer appends
rows, cannot express "insert unless the key exists", and commits per
partition, not per batch.

## Decision

I write each micro-batch from Spark's `foreachBatch` in **one PostgreSQL
transaction**, opened by the driver (`jobs/event_sink.py`):

1. I collect the batch's cleaned rows to the driver.
2. I `COPY` them into temporary staging tables that drop at commit.
3. From staging I insert events and quarantined lines, skipping keys that
   already exist (ADR-002).
4. I recount the scoreboard windows that gained events.
5. I write one file ingestion log row per file, last.
6. I commit.

Either all four tables change together or none do. A batch that Spark re-runs
after a crash meets keys already stored and changes nothing (ADR-002). The two
together give exactly-once results in PostgreSQL from at-least-once delivery.

## Alternatives considered

### Alternative A: Spark's JDBC writer (`df.write.jdbc`, mode append)

- **How it would work:** each micro-batch's DataFrame is appended to the event
  and quarantine tables by Spark's executors.
- **Why it is attractive:** no driver-side code; Spark parallelises the write.
- **Why rejected:**
  - it commits per partition, so a crash mid-batch leaves part of a batch
    stored;
  - append cannot skip existing keys: a re-run batch either fails on the
    primary key or, without one, stores every event twice;
  - it cannot recount the scoreboard or write the file log in the same
    transaction.

### Alternative B: Parallel transactional writes from executors

- **How it would work:** `foreachPartition`, with each task opening its own
  connection and running the same skip-if-present SQL.
- **Why it is attractive:** write throughput scales with tasks, which matters
  if volume grows past what one connection can write.
- **Why rejected:** one batch becomes several transactions. Recounting the
  scoreboard and writing the file log once all partitions are in needs a
  second coordination step, and a crash between partitions leaves a batch half
  stored until it is re-run. One connection writes 2,439 rows per second
  (`run_20261215T2225Z_load_breakdown`), about 93 times today's 26.2 events per
  second and 15 times tripled-with-flash-sale volume (158). The extra
  complexity buys nothing at this volume (ADR-004, Alternative C).

### Alternative C: Row-by-row `INSERT` statements from the driver

- **How it would work:** the same single transaction, with one `INSERT … ON
  CONFLICT DO NOTHING` per row instead of `COPY` into staging.
- **Why it is attractive:** simpler code; no staging tables.
- **Why rejected:** one round trip per row. `COPY` into staging followed by
  set-based inserts sends a batch in one stream. It also lets one statement
  return the windows to recount and the per-file counts for the log.

## Consequences

- **What this buys:**
  - a micro-batch is stored completely or not at all;
  - a re-run batch changes nothing;
  - the file log's commit time is within milliseconds of the commit that makes
    the rows queryable, so latency is measured exactly
    (`docs/latency_report.md`).
- **What this costs:**
  - every row passes through the driver: memory grows with batch size, capped
    by `maxFilesPerTrigger 100` (about 17,000 rows at load-test rates);
  - writes run on one connection: 6.98 s of an 11.48 s batch at 2,400 events
    per second. This is the write half of the ceiling in ADR-004.
- **What it costs the client if I am wrong:** if a batch were too large for
  the driver, the job would fail and retry the same batch. It would not lose
  or double-count data, but freshness would break until batch size was
  lowered. The alert fires within about 40 seconds (`docs/runbook.md`,
  section 4).
- **What would make me revisit this:**
  - sustained volume near the measured ceiling (about 1,600 events per second,
    61 times today);
  - a driver memory error on a full batch.

## What this survives

| Event | What happens | Evidence |
|---|---|---|
| Job killed (`kill -9`) before the batch reached the database | Nothing of the batch is stored; on restart Spark re-runs it with the same 100 files and every count matches | `runs/run_20261215T1131Z_ingest_rebuild/query_results/state_after_kill.txt`, `reconcile_after_crash_recovery.md` |
| Job killed after PostgreSQL committed but before Spark recorded the batch (Drill 1) | Batch 24 re-ran on restart: 0 inserted, 104 duplicates; feed against log 120 files, 9,501 rows, 0 differences | `runs/run_20261215T2039Z_drill1_job_killed/query_results/timeline.txt`, `reconcile_after_recovery.md` |
| PostgreSQL unreachable | The batch fails before anything is stored; Spark retries it on restart. Not rehearsed | `docs/runbook.md`, section 9 |
| The load test, up to 2,400 events per second | Freshness broke at 2,400 (p95 146.75 s), but no row was lost or doubled: the feed against the log afterwards shows 10,634 files and 1,775,949 data rows, 0 differences, and 2,281 scoreboard windows, 0 differing from a recount | `runs/run_20261215T2154Z_load_test/query_results/load_test.md`, `runs/run_20261215T2245Z_late_data_report/query_results/reconcile.md` |
