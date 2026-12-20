# Landed-to-queryable latency report

## Target

A shopper event must be queryable in PostgreSQL within 30 seconds of its
file landing, shown on a real run. Queryable means both the event row and the
category scoreboard: the pipeline writes them in the same transaction.

**Verdict: the target holds.** On the normal feed, every one of 399 files was
queryable within 11.09 s; after the first minute, within 5.60 s. A re-upload of
198 files on top of that stayed within 10.18 s. Holding it beyond a short run
needed two fixes, both found by measuring and described below. Without them
the job would have kept getting slower, and I estimate it would have missed
the target after about 8 hours.

## Method

- **Machine.** All runs: Spark container limited to 2 CPUs and 4 GB
  (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`, driver 2 GB). Host: Intel Core
  i7-1165G7 (4 cores, 8 threads), 31.7 GB RAM, Windows 11, Docker Desktop.
  PostgreSQL 16.16 in its own container. Spark 4.1.3 in local mode,
  `local[2]`, 5-second trigger.
- **What was timed.** For each file:
  - landed is the file's modification time, which Spark reads as
    `_metadata.file_modification_time`. The generator writes to a hidden file
    and renames it, so this is when the file appears.
  - queryable is `committed_at` in `activity.file_ingestion_log`, written by
    the last statement of the batch's transaction.
  - latency is queryable minus landed.
  - The split comes from `batch_started_at`, taken when the batch starts in
    `process_batch`.
  - The job also logs Spark's own timing of every batch (`duration_ms`) to show
    which step inside a trigger is slow.
- **Clocks.** Landed comes from the host's file system, `batch_started_at`
  from the Spark container and `committed_at` from PostgreSQL. I checked that
  they agree:
  - PostgreSQL's clock fell inside the host's before and after readings in all
    3 attempts, so they differ by under 0.3 s.
  - A file written on the host showed the host's time inside the container to
    1 ms.
  - The container sees a new host file within 20 ms (10 trials).

  Evidence: `runs/run_20261215T1814Z_latency_normal/query_results/clock_check.txt`
  and `folder_visibility_check.txt`.
- **Runs.** Each of the three configurations measured (as first built
  `run_20261215T1814Z_latency_normal`, with archiving
  `run_20261215T1846Z_latency_archive`, final `run_20261215T1915Z_latency_final`)
  ran once on the generator's default normal feed for cohort `cohort_1`:
  20 minutes, 399 files, 31,538 rows. Each of the three started from empty
  tables, an empty landing folder and a new checkpoint, and the job was already
  running when the feed began. The two diagnosis runs (1839Z, 1908Z) used short
  feeds and the replay (1936Z) restarted on existing state; each is described
  where it is used. I report all files and, separately,
  files after the first minute, when Spark is still warming up. Each of the
  three reconciled exactly: 31,538 data rows = 31,040 events + 331 duplicates + 167
  quarantined.
- **How to reproduce.** Follow `README.md` (Setup, then Streaming job), then:

  ```bash
  MSYS_NO_PATHCONV=1 docker compose exec -e RUN_ID=<run id> spark spark-submit /opt/kloudkart/jobs/stream_job.py
  python event_generator.py --cohort cohort_1 --out ./landing        # second terminal, 20 minutes
  docker compose exec spark python3 /opt/kloudkart/jobs/measure_latency.py <run id>
  ```

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Normal feed, final design, all 399 files | 1 | 3.11 s | 5.36 s | 11.09 s | Yes |
| Normal feed, final design, after the first minute (379 files) | 1 | 3.05 s | 5.32 s | 5.60 s | Yes |
| Re-upload of 198 files (`--replay`) after the normal feed, final design | 1 | 4.00 s | 7.28 s | 10.18 s | Yes |
| Normal feed, as first built, after the first minute (379 files) | 1 | 4.97 s | 7.96 s | 10.14 s | Yes, but slowing (see below) |

Runs: `run_20261215T1915Z_latency_final`,
`run_20261215T1936Z_replay_from_archive` and
`run_20261215T1814Z_latency_normal`. The full outputs are in each run's
`query_results/latency.md`.

Where the time goes in the final design (per file, all 399 files):

| Stage | Median | p95 | Worst |
|---|---|---|---|
| Waiting for the next trigger to pick the file up | 2.61 s | 4.90 s | 5.60 s |
| Processing and writing the batch (Spark, then one PostgreSQL transaction) | 0.44 s | 0.59 s | 5.81 s |
| Total | 3.11 s | 5.36 s | 11.09 s |

The trigger interval dominates. A file waits on average half of the 5-second
interval for the next trigger, then about half a second to be stored. The
worst file overall was in the first batch, which took 5.81 s to process while
Spark warmed up. The 30-second budget leaves a margin of more than 24 s after
the first minute.

## Before / after

As first built, every file met the target, but the job got slower the longer
it ran: the five slowest files of the first run all landed in its last four
minutes (files numbered 340 to 396; the run's 399 files are numbered 2 to
400). Spark's per-batch timing showed two separate causes. Both come from
keeping Spark's files on Docker Desktop's shared folder, a Windows folder
mounted into the Linux container, where every file operation is slow.

1. **The landing folder only grew.** On every trigger, Spark lists the whole
   landing folder, including files it stored long ago. I added 1,000 non-feed
   files to the folder mid-run. Listing went from 0.27 s to 2.80 s per trigger,
   about 2.5 ms per file in the folder
   (`run_20261215T1839Z_latency_breakdown`). The feed adds a file every 3 s,
   so listing alone would use up the 24 s left after the trigger wait and
   processing once the folder held about 9,600 files: about 8 hours of feed.
   **Fix:** Spark's `cleanSource=archive` moves each file to `archive/` once
   its batch has committed. The landing folder now holds only files not yet
   stored, and the raw files are kept for replay and audit.
2. **The checkpoint got slow from batch 109.** With archiving on, listing
   still jumped from about 0.2 s to about 2.3 s per trigger at batch 109, and
   stayed there (`run_20261215T1846Z_latency_archive`). It happened at batch
   109 regardless of time: a run with a 1-second trigger jumped at batch 109
   too, after 2.5 minutes. The same run with the checkpoint on the
   container's own disk stayed at about 50 ms through batch 169, the last of the run
   (`run_20261215T1908Z_checkpoint_diagnosis`). Batch 109 is one of the
   batches where Spark compacts its record of files seen. I did not trace the
   exact internal step, but moving the checkpoint off the shared folder
   removed the cost. Writing a small file there is not the cause: I timed it
   at 9 ms.
   **Fix:** the checkpoint lives in the Docker volume `spark_checkpoints`.
   This is the compose file's own option for slow shared folders, set in
   `.env.example`.

| Stage (Spark's own timing, mean per trigger) | Before | After | Change |
|---|---|---|---|
| Listing the landing folder, up to batch 108 | 192 ms | 42 ms | −78% |
| Listing the landing folder, from batch 109 | 2,288 ms | 48 ms | −98% |
| Recording the batch in the checkpoint (`walCommit`), from batch 109 | 144 ms | 20 ms | −86% |
| Whole trigger, from batch 109 | 3,112 ms | 558 ms | −82% |
| Latency after the first minute: median / p95 / worst | 4.97 / 7.96 / 10.14 s | 3.05 / 5.32 / 5.60 s | −39% / −33% / −45% |
| Hours of feed until listing alone uses up the 24 s left of the 30 s budget | About 8 | Does not grow | Bounded |

"Before" is `run_20261215T1846Z_latency_archive` for Spark's timings, which
is the first run that logged them, and `run_20261215T1814Z_latency_normal` for
latency. "After" is `run_20261215T1915Z_latency_final`. All before and after
pairs are the same feed on the same machine. Spark's timing for every batch
of every run from 1846Z on is in that run's `query_results/spark_progress_*.md`;
1814Z ran before the job logged it.

## Caveats

- One run per configuration. The report gives median, p95 and worst, each
  backed by the whole run; it gives no p99, which 399 files (about 4 above
  it) could not support.
- `committed_at` is written by the batch's last statement, a few milliseconds
  before the commit itself. Readers see the rows those milliseconds later.
- The first minute includes Spark's warm-up: batch 0 took 5.81 s to process.
  A restart pays this again, so a restart costs one slow batch, not a missed
  target.
- Spark archives a batch's files when it commits the following batch, so the
  files of the last batch before the feed stops stay in `landing/` until more
  arrive. That is one or two files, already stored, and they are not
  re-processed after a restart (`run_20261215T1936Z_replay_from_archive`
  re-processed none).
- The archive grows by the whole feed, about 260 MB a day at normal volume
  (measured: a file every 3 s averaging 9.0 KB; `run_20261220T2109Z_archive_size`). How long to keep it is set
  in `docs/runbook.md`, section 9.
- These costs are specific to Docker Desktop's shared folders on Windows. On a
  Linux host or a cloud file system the numbers would differ. Listing an
  ever-growing folder, though, is slow on any file system, so archiving is
  worth keeping anywhere.
- The 8-hour figure is a straight-line estimate from two measured points (60
  and 1,060 files in the folder). I did not run the job for 8 hours.
- The diagnosis runs used a 1-second trigger and a file every 0.5 s to reach
  batch 109 quickly. They show the cause, not normal-feed latency.
