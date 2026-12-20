# ADR-004: Is Spark justified at this volume? No: a single Python process is the right size

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ebenezer Ainoo

This ADR answers the brief's question "Is Spark justified at this volume?" from
measured numbers. Every measurement ran on the Spark container limited to 2 CPUs
and 4 GB, on an Intel Core i7-1165G7 host (4 cores, 8 threads, 31.7 GB RAM),
Windows 11, Docker Desktop, with PostgreSQL 16.16 in its own container.

## Context

**Volume today.** The normal feed delivers **26.2 events per second**
(`run_20261215T0950Z_baseline_profile`, `docs/data_findings.md`). The
simulator runs about 16 times faster than the business: 874 purchases in 20
minutes against Kloud Kart's real 4,000 orders a day. So real traffic is about
1.6 events per second. Volume is expected to triple within a year, and a flash
sale doubles traffic for two hours (my reading of the brief; README,
Assumptions). At feed scale, tripling is 79 events per second, and tripling
with a flash sale about 157 (158 in the load test, which doubled the rounded 79).

**The load test** (`tools/load_test.py`, `run_20261215T2154Z_load_test`).
Each step ran the generator at a set rate for 3 minutes while the pipeline
ran, then waited until no file was waiting. Each step used a seed of its own,
so every row was a new event. CPU is the mean and peak while the feed ran;
100% is one CPU.

| Step | Asked events/s | Achieved events/s | Rows | Median | p95 | Worst | Files over 30 s | Spark CPU mean / peak, memory | PostgreSQL CPU mean / peak | Alert emails |
|---|---|---|---|---|---|---|---|---|---|---|
| 1. Today | 26.2 | 26 | 4,737 | 3.78 s | 5.79 s | 9.44 s | 0 | 25% / 186%, 1,250 MiB | 2% / 12% | none |
| 2. Tripled | 79 | 79 | 14,252 | 3.52 s | 5.86 s | 6.51 s | 0 | 39% / 161%, 1,283 MiB | 2% / 10% | none |
| 3. Tripled plus flash sale | 158 | 158 | 28,498 | 3.16 s | 5.56 s | 5.75 s | 0 | 14% / 104%, 1,286 MiB | 2% / 8% | none |
| 4 | 400 | 400 | 72,100 | 3.66 s | 5.84 s | 6.48 s | 0 | 22% / 91%, 1,294 MiB | 4% / 36% | none |
| 5 | 800 | 800 | 144,148 | 4.52 s | 6.77 s | 7.88 s | 0 | 35% / 109%, 1,312 MiB | 8% / 51% | none |
| 6 | 1,600 | 1,600 | 288,010 | 6.79 s | 9.32 s | 11.38 s | 0 | 62% / 170%, 1,616 MiB | 28% / 95% | none |
| 7 | 2,400 | 2,400 | 432,035 | 72.35 s | 146.75 s | 153.78 s | 2,149 | 62% / 173%, 2,425 MiB | 39% / 106% | one FIRING, one CLEARED |

- **Breaking point.** Freshness held up to 1,600 events per second and broke
  at 2,400. An earlier attempt at 3,200 broke harder: p95 199.3 s
  (`query_results/step_3200_attempt1_interrupted.txt`).
- **Generator.** It reached every rate asked for, so the pipeline, not the
  generator, was the limit.
- **Alert.** It stayed silent through six busy but healthy steps and sent one
  pair of emails for the overload.

**Where the ceiling comes from** (`run_20261215T2225Z_load_breakdown`). In
full 100-file batches of about 17,000 rows at 2,400 events per second:

- Spark's share took 4.50 s (3,783 rows per second, on 2 cores): reading,
  cleaning and handing the rows to the writer.
- The PostgreSQL transaction took 6.98 s (2,439 rows per second): staging,
  inserts, scoreboard recount and file log.
- The two run one after the other, giving about 1,480 rows per second end to
  end.

That is below the 1,600 events per second that step 6 held. The breakdown
was measured after the load test, in full 100-file batches, on an event table
already holding over 1.5 million rows (1,757,685 after the breakdown, in
`run_20261215T2245Z_late_data_report`, less at most 216,000 from its own 1.5
minutes at 2,400 events per second); step 6 ran in smaller batches on a
smaller table. A likely reason, not one I measured separately, is that inserts
and the scoreboard recount slow as the table and its index grow. So in this
ADR "the measured ceiling" means what the load test showed: held at 1,600
events per second, broke at 2,400; the 1,480 figure is the conservative
end-to-end rate.

So the database write, not Spark, is the larger part of the ceiling. Every
row also passes through one Python process to reach PostgreSQL in one
transaction. That is what makes each batch all-or-nothing, and it means
Spark's parallelism is not what delivers the throughput.

**The simpler design, measured** (`jobs/benchmark_plain_python.py`). The
feed contract in plain Python, one process, no Spark, on the same container
cleaned **6,829 rows per second on one core**. It used the same rules, the
same constants and the same order of checks. Over all 10,589 archived files
(the load test's other 45 files were still in the landing folder: Spark
archives a batch's files when the next batch commits) it produced exactly the
pipeline's results: 1,768,022 data rows and 9,615 quarantined rows.

## Decision

Spark is not justified at Kloud Kart's volume. A single Python process that
polls the landing folder, applies the same feed contract and writes through
the same PostgreSQL transaction is the right size, and it is what I recommend
running in production. The Spark pipeline in this repository meets every
requirement and stays the reference build. Its feed rules and its SQL carry
over to the simpler design unchanged.

### The chosen design: one Python process

- **How it works:**
  - Every 5 s, list the landing folder for files not yet in
    `activity.file_ingestion_log`.
  - Read each file and apply the feed contract in plain Python, as the
    benchmark does.
  - Write the batch with the existing `event_sink.write_batch`: COPY to
    staging, `INSERT … ON CONFLICT DO NOTHING`, the scoreboard recount and
    the file log, all in one transaction.
  - Move each stored file to the archive.

  The file log, written in the same transaction as the events, records which
  files are done. That replaces Spark's checkpoint, with no gap between "in
  the database" and "marked done" (see Drill 1 in `docs/runbook.md`).
- **Why it is the right size:**
  - At today's volume, cleaning needs about 0.4% of one CPU (26.2 of 6,829
    rows per second). At tripling with a flash sale it needs about 2.3%.
  - The database write at 158 events per second uses about 6.5% of the
    measured write capacity.
  - No JVM, no warm-up, no checkpoint and no cluster.
  - Its ceiling is the same shared write path as Spark's, so it gives up
    nothing in throughput.

## Alternatives considered

### Alternative A: Keep Spark Structured Streaming in production (the build in this repository)

- **How it would work:** as built: a file-source stream with a 5-second
  trigger, `foreachBatch` into one PostgreSQL transaction per batch, and a
  checkpoint in a Docker volume.
- **Why it is attractive:** it is built and proven:
  - 30 s held up to 61 times today's feed (1,600 events per second);
  - crash recovery and re-uploads are rehearsed;
  - the same API reads from Kafka if the folder is ever replaced by a queue.
- **Why rejected:** its costs buy nothing at this volume.
  - At today's volume Spark used 1,250 MiB of memory and a quarter of a CPU on
    average. Most of that is per-trigger overhead: at step 3, bigger files
    meant fewer of them, and CPU fell from 39% to 14% while rows doubled.
  - It needs a JVM, 20 to 40 s from start to its first batch (the runbook,
    section 2), and a checkpoint to look after.
  - It brought two shared-folder problems that each would have broken
    freshness within hours (`docs/latency_report.md`).
  - On these 2 CPUs its share of the work, at 3,783 rows per second, was
    slower than one plain Python core at 6,829.

### Alternative B: PostgreSQL alone, loading files on a schedule

- **How it would work:** a scheduled job runs `COPY` from each new file into
  staging, and SQL applies the feed rules.
- **Why it is attractive:** one moving part fewer; everything is in the
  database.
- **Why rejected:**
  - Common schedulers run at most once a minute, against a 30-second bar.
  - The feed rules need quote-aware field counting, four time layouts and
    spelling maps. Those are harder to test and to read in SQL.
  - Something still has to find, move and archive files, which brings back
    the process this alternative was meant to remove.

### Alternative C: Spark with parallel writes from executors

- **How it would work:** each Spark task writes its own partition to
  PostgreSQL over JDBC, in parallel, to raise the ceiling.
- **Why it is attractive:** it uses Spark's parallelism, which the current
  design does not.
- **Why rejected:**
  - Parallel writers mean several transactions per batch. That gives up the
    all-or-nothing batch that duplicate safety, the scoreboard recount and
    crash recovery rely on.
  - It answers a volume problem Kloud Kart does not have: today's feed is
    1.6% of the measured ceiling.

## Consequences

- **What this buys:**
  - The same guarantees with one small process instead of a 2-CPU, 4 GB Spark
    container.
  - Freshness that is not exposed to JVM warm-up or checkpoint storage.
  - A pipeline an on-call engineer can read in one sitting.
- **What this costs:**
  - Rewriting the feed contract in Python. The benchmark is that rewrite in
    outline, and it already matches the pipeline exactly on 1,768,022 rows.
  - Wrapping the existing sink in a polling loop.
  - Repeating the drills and the latency run on the new process before
    switching.
  - Giving up Spark's built-in Kafka reader. A Python Kafka consumer would
    take its place if the folder is ever replaced.
- **What it costs the client if I am wrong:** if volume grows far beyond the
  forecast, or Nana asks for work that needs many machines, Spark would have
  to come back. That is the kind of rework Nana wants to avoid. It is limited
  because the feed rules, the sink SQL and the scoreboard live outside Spark,
  as `jobs/feed_contract.py`'s constants, `jobs/event_sink.py` and
  `jobs/scoreboard.py`, and this repository already runs them under Spark.
- **What would make me revisit this:**
  - Sustained feed volume above about 1,000 events per second, which is about
    40 times today's feed and 600 times today's business. There the shared
    write path nears its measured ceiling, and both designs need database
    work first.
  - The cleaning share of a batch outgrowing the write share.
  - A new requirement that needs distributed processing: joins against large
    reference data, several sources at once, or many queue partitions
    consumed in parallel.

  **Where the answer flips:**
  - **To Spark:** when cleaning, not writing, needs more than one machine.
    For plain Python that is around 6,800 rows per second per core, so a
    multi-core machine reaches tens of thousands of events per second before
    Spark wins. That is two to three orders of magnitude above today's feed.
  - **Before that:** the limit at 1,600 to 2,400 events per second on this
    machine is the database write, and Spark does not lift it.

## What this survives

| Event | With the single Python process |
|---|---|
| Tripling with a flash sale on top (158 events per second) | About 2.3% of one CPU for cleaning and 6.5% of the measured write capacity. The Spark build at this rate: p95 5.56 s, no alert |
| A crash mid-batch | The batch's transaction rolls back and the file is not in the file log, so the next poll takes it again. Without a separate checkpoint there is no gap between "in the database" and "marked done" |
| The re-upload incident | Same SQL as today: re-sent rows insert nothing, and the scoreboard is recounted from the event table |
| A change to the scoreboard's aggregation | Same procedure as today: rebuild from the event table (`docs/runbook.md`, section 6) |
| A swap to a queue | Survives with work: a Python consumer with the broker's consumer-group offsets in place of the folder listing |
