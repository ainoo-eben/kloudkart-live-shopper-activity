# ADR-002: Make duplicates harmless with keys in PostgreSQL, and recount the scoreboard from the event table

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ebenezer Ainoo

Every throughput and timing figure here was measured on the Spark container limited to 2 CPUs and 4 GB (2 GB driver), on an Intel Core i7-1165G7 host (4 cores, 8 threads, 31.7 GB RAM), Windows 11, Docker Desktop, with PostgreSQL 16.16 in its own container.

## Context

The feed repeats itself in three ways (`docs/data_findings.md`, F-03):

- the same event appears more than once in a file: 225 events with 230 extra
  copies;
- 101 rows are re-sent in later files under the id of an earlier event, each
  a copy of another current event;
- whole files are re-uploaded, as in the incident that made Finance's numbers
  disagree.

Spark adds a fourth: after a crash, it re-runs a micro-batch that PostgreSQL
may already have committed (ADR-001; Drill 1 shows exactly that).

Nana's two numbers must both stay exact through all four:

- **Raw events.** Each event is counted once, matching Finance.
- **The scoreboard.** Views, cart adds and purchases per category per minute
  equal a count of the event table.

Two facts constrain the key. The `event_id` identifies an event. Content does
not: 36 groups of genuine events (72 ids) share session, product, type and
minute-precision time (F-03), so deduplicating on content would remove real
events.

## Decision

**Raw events: the key decides, inside PostgreSQL.**

- `event_id` is the primary key of `activity.shopper_events`.
- Every insert is `INSERT … ON CONFLICT (event_id) DO NOTHING`.
- Within a batch, `DISTINCT ON (event_id)` keeps the copy from the
  earliest-landed file, so the first copy of an event wins and a re-send never
  replaces it.
- The same rule protects the other tables:
  - quarantined lines are keyed by a hash of the raw line;
  - the file ingestion log is keyed by file name.

**Scoreboard: recount, never add.**

- In the same transaction, I recount the (category, minute) windows that
  gained a new event, from the event table.
- I overwrite those windows with the absolute totals (`jobs/scoreboard.py`).
- A duplicate inserts no event, so it touches no window.
- A re-run batch recounts to the same totals.
- A `rebuild_all` recounts every window from history, with the same query.

## Alternatives considered

### Alternative A: Spark's `dropDuplicates` with a watermark

- **How it would work:** Spark keeps the event ids it has seen in its state
  store and drops repeats, forgetting ids older than the watermark.
- **Why it is attractive:** duplicates never leave Spark; the standard
  textbook answer.
- **Why rejected:**
  - It forgets. An id older than the watermark comes through again, and repeats
    can come any time later: the re-upload incident re-sent a whole
    afternoon's files.
  - Its state lives in the checkpoint. Deleting the checkpoint (a schema
    change, a rebuild) forgets every id, and PostgreSQL would then double
    count.
  - It does not cover the fourth source: a batch re-run after PostgreSQL
    committed it.
  - The database key covers all four sources, forever, with no state to keep.

### Alternative B: Incremental scoreboard upserts (`count = count + new`)

- **How it would work:** each batch adds its own per-window counts to the
  stored ones.
- **Why it is attractive:** no read of the event table; constant cost per
  batch.
- **Why rejected:** an addition is not idempotent. Counts would be correct
  only if each event were added exactly once, which requires every duplicate
  check to be right. A re-run batch whose events were already counted, or a
  bug in the filter, adds twice, with nothing to detect or repair it. A
  recount is correct by construction and checkable: `reconcile.py` compares
  every window with an independent count.

### Alternative C: Spark's stateful windowed aggregation, written in update mode

- **How it would work:** Spark keeps running counts per window in its state
  store and writes changed windows to PostgreSQL every trigger.
- **Why it is attractive:** the streaming-native design; no database reads.
- **Why rejected:**
  - Spark counts what it reads, before PostgreSQL's key has removed
    duplicates, so the scoreboard and the event table would disagree by
    exactly the duplicates.
  - Windows beyond the watermark are dropped (ADR-003).
  - A change to the window size means discarding state and the checkpoint.
    With a recount it is one SQL rebuild (`docs/runbook.md`, section 6).

## Consequences

- **What this buys:**
  - the event table and the scoreboard are exactly-once in effect, whatever
    the source of the repeat and however late it comes;
  - both can be rebuilt from history and checked against each other at any
    time.
- **What this costs:**
  - one index lookup per row on insert;
  - one recount query per batch, over the touched minutes only. Together these
    are part of the 6.98 s write time per batch at 2,400 events per second
    (ADR-001);
  - the event table grows by every unique event with no expiry.
- **What it costs the client if I am wrong:**
  - if the source system re-used an `event_id` for a genuinely new event, that
    event would be silently dropped. In this feed the 101 rows under an old id
    are copies of other events that are counted under their own ids, so
    skipping them loses nothing. I cannot verify that the real source system
    never re-uses ids;
  - if the first copy of an id were quarantined, a later copy under that id
    would be counted. This occurred 0 times in the profiled feed (F-03).
- **What would make me revisit this:**
  - the source system re-using event ids;
  - the recount query becoming a large share of batch time.

## What this survives

| Event | What happens | Evidence |
|---|---|---|
| Re-upload of 198 files (`--replay`) while running | 0 events inserted; events and revenue unchanged | `runs/run_20261215T1126Z_ingest_backlog/query_results/reconcile_after_replay.md` |
| Re-upload of 48 files during the live scoreboard run | 0 events inserted, 0 windows touched; scoreboard fingerprint identical | `runs/run_20261215T1221Z_live_scoreboard/query_results/` |
| Re-upload of 198 files from the archive | 0 inserted; scoreboard fingerprint `294|949f9db16f4ca34642bc6b10666900ee` identical before and after | `runs/run_20261215T1936Z_replay_from_archive/query_results/` |
| Batch re-run after PostgreSQL committed it (Drill 1) | 0 inserted, 104 duplicates; 148 windows, 0 differing from a recount | `runs/run_20261215T2039Z_drill1_job_killed/query_results/reconcile_after_recovery.md` |
| Scoreboard changed to 5-minute windows and back (Drill 2) | Rebuilt from the event table each time; event fingerprint identical; 0 windows differing from a recount | `runs/run_20261215T2047Z_drill2_scoreboard_change/query_results/` |
| Rebuild from empty over all 595 files | 30,931 events and GHS 1,886,403.89, identical to the first run | `runs/run_20261215T1131Z_ingest_rebuild/query_results/reconcile_after_crash_recovery.md` |
