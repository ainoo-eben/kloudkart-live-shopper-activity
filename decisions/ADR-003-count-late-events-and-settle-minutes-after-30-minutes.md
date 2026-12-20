# ADR-003: Count every late event in the minute it happened; treat a minute as settled 30 minutes after it ends, and report later corrections

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Ebenezer Ainoo

## Context

Events reach the landing folder well after they happen
(`docs/data_findings.md`, F-05; profiled feed, 31,262 countable rows):

| Time from event to file landing | Countable rows | Share |
|---|---|---|
| Within 30 s | 29,810 | 95.36% |
| 30 s to 2 min | 357 | 1.14% |
| 2 to 30 min | 964 | 3.08% |
| 30 min to 24 h | 103 | 0.33% |
| Over 24 h | 28 | 0.09% |

The median is 13.7 s, the 99th percentile 20 minutes and the maximum 30 hours.
Rows over 30 minutes late include 3 purchases worth GHS 4,987.70. 94 rows,
including 1 purchase worth GHS 2,458.68, land on a later UTC day than the one
they happened on.

Two needs pull against each other:

- Nana wants a per-minute scoreboard that is current. A number that keeps
  changing for a day is hard to act on.
- Finance needs exact totals by the day the event happened. Any event dropped
  for being late makes the scoreboard and Finance disagree.

The brief asks for late data handled per a defended threshold.

## Decision

**No event is dropped for lateness.**

- Every countable event is stored and counted in its own minute and its own
  UTC day (`event_date`), however late it lands.
- This costs no streaming state. The scoreboard is recounted from the event
  table (ADR-002), so a late event just recounts its own minute.

**The threshold is 30 minutes, and it decides when a number is final, not
what is counted.**

- A scoreboard minute is settled 30 minutes after it ends. Nana's team reads
  the last 30 minutes as still filling, and anything older as final.
- An event that lands more than 30 minutes after it happened is a late
  correction to a settled minute. It is counted like any other event and
  reported.
- `jobs/reconcile.py` reports events by lateness: within 30 s, within the
  threshold, and late corrections. For each it gives events, purchases,
  revenue, and how many landed on a later UTC day than the one they happened
  on.

**Why 30 minutes:**

- **Coverage.** It covers 99.58% of countable rows: everything but the 131 in the
  long tail.
- **It ends at the natural break.** Lateness falls off across 2 to 30 minutes
  (964 rows, the 99th percentile at 20 minutes). After that only a thin
  tail remains: 103 rows in the next 23.5 hours.
- **A shorter threshold** (2 minutes) would label 1,095 rows, 3.5%, as
  corrections, and settled minutes would keep moving.
- **A longer threshold** (24 hours) would settle 103 more rows, 0.33%, but
  no minute would be final for a day, which defeats a live scoreboard.

## Alternatives considered

### Alternative A: A Spark watermark of 30 minutes that drops later events

- **How it would work:** Spark's windowed aggregation keeps each window open
  until the watermark passes it, then finalises it and drops later events.
- **Why it is attractive:** the standard streaming design. Windows close for
  good, and Spark's state stays bounded.
- **Why rejected:**
  - It drops the 131 latest rows (0.42%), including 3 purchases worth
    GHS 4,987.70. The scoreboard and Finance would then disagree, which is the
    problem Nana hired me to fix.
  - The bounded-state benefit does not apply here: the recount design keeps
    no streaming state.

### Alternative B: Count by arrival time

- **How it would work:** each event is counted in the minute and day its file
  landed.
- **Why it is attractive:** a minute never changes once it has passed; no
  threshold is needed.
- **Why rejected:** it puts 94 events, including a GHS 2,458.68 purchase, on
  the wrong Finance day. It also smears every late event into the wrong
  minute. Finance counts by the time the event happened.

### Alternative C: No threshold: every minute stays open, with nothing reported

- **How it would work:** the current counting with no settling rule. Numbers
  just change when late events arrive.
- **Why it is attractive:** nothing to define or report.
- **Why rejected:** nobody can tell a final number from a moving one. When a
  settled minute or a closed day changes, there is no record of why or by how
  much.

## Consequences

- **What this buys:**
  - the scoreboard and the daily totals stay equal to Finance's count for any
    lateness;
  - Nana knows which numbers are final;
  - every change to a final number is counted and valued.
- **What this costs:**
  - a settled minute can still change, about 0.4% of events. In the load test
    7,105 of 1,757,685 events (0.40%) landed after the threshold, including
    202 purchases worth GHS 349,958.00
    (`runs/run_20261215T2245Z_late_data_report/query_results/reconcile.md`);
  - a closed Finance day can change when an event lands up to 30 hours late.
    In the load test 1,976 late corrections landed on a later day than they
    happened on.
- **What it costs the client if I am wrong:** if Nana's team treated the last
  30 minutes as final, they would act on numbers that are still filling; at
  about 5% of rows arrive more than 30 s late (4.6% in the profiled feed). The reconcile report shows
  how much changed afterwards.
- **What would make me revisit this:**
  - late corrections above 1% of events;
  - Finance needing a closed day to never change. That needs a separate
    adjustments line for the previous day, not dropped events.

## What this survives

| Event | What happens | Evidence |
|---|---|---|
| An event that lands 30 hours late | Stored, counted in its own minute and UTC day, reported as a late correction landed on a later day | `runs/run_20261215T2245Z_late_data_report/query_results/reconcile.md` |
| Late events at load-test volume (1,757,685 events) | 2,281 scoreboard windows, 0 differing from a recount of the event table, late events included | Same file |
| A re-sent copy of a late event | Skipped by its key; its minute is not recounted (ADR-002) | `runs/run_20261215T1936Z_replay_from_archive/query_results/` |
| A change to the threshold | Only a reporting setting (`SETTLED_AFTER_SECONDS` in `jobs/settings.py`); no data, scoreboard or checkpoint changes | `jobs/settings.py` |
