# Memo to Nana

**From:** Ebenezer Ainoo, data engineer
**Date:** 2026-12-20
**Subject:** Live shopper activity: what works, re-upload risk, and whether the system is the right size

## What I found

The activity feed is messier than it looks. Left alone, four problems would
have distorted your numbers:

- some prices arrive in pesewas, which would have overstated revenue by 170%;
- the kinds of activity are spelled eleven different ways, which would have hidden 48% of purchases;
- repeated and re-sent rows would have counted purchases twice;
- times arrive in four formats, which would have dropped 20% of events from the live view.

All four are handled, and every row the feed sends is accounted for.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Shopper activity you can query within 30 seconds | Met: typically 3 to 5 seconds; at worst about 17 seconds, in the first minute after starting | `docs/latency_report.md`, `runs/run_20261220T2038Z_clean_reproduction/` |
| Purchases counted once, every row accounted for | Met: every check of stored rows against the feed passed | `docs/data_findings.md`, `runs/run_20261215T2316Z_refactor_end_to_end/` |
| Copes with files late, out of order or re-sent | Met: late activity is counted in the minute it happened | `decisions/ADR-003-count-late-events-and-settle-minutes-after-30-minutes.md` |
| Per-category views, cart adds and purchases, about every minute | Met: updated within seconds of the activity arriving | `decisions/ADR-002-duplicate-safety-by-key-and-scoreboard-recount.md` |
| Hear about it when numbers go stale | Met: one email within about 40 seconds, one when it recovers | `docs/runbook.md`, `docs/postmortem.md` |
| A straight answer on whether you need a big-data engine | Answered below: no | ADR-004 in `decisions/`, `runs/run_20261215T2154Z_load_test/` |
| Beyond the brief: last month's flash-sale problem, carts that stop turning into purchases | Built: flagged per category within half an hour, not the next morning | `docs/improvement.md` |

Every time and volume in this memo was measured on a laptop, with the system
limited to 2 processor cores and 4 GB of memory.

**Is a re-upload like last month's a risk to your numbers? No.** Every
shopper event carries its own identity and is stored once, whichever file
brings it. When I re-sent an afternoon of files (198) on purpose, nothing was
added and revenue did not change. The per-category scoreboard is recounted
from those stored events, never added to, so its counts stayed identical too.

**Is the system the right size? No, it is bigger than you need.** It runs on
an engine built for data spread across many machines, yet in my tests it kept
the 30-second promise at about 1,000 times your real traffic. A single small
program with the same safeguards would do the job with fewer moving parts. It
must watch the feed continuously: checking once a minute, as was suggested,
would miss the 30-second promise. A message queue is not needed at today's
volume.

## What I recommend

1. Run the fashion sale on what is built and tested.
2. Before the sale, make the system restart itself after a crash, and send
   its alerts to an inbox or phone your team watches. Tell me which one.
3. After the sale, move to the single small program once it has passed the
   same tests.

## What I could not stand behind

- **Agreement with Finance's own figures.** I had none to compare with: every
  row is accounted for, but I cannot yet show the totals equal Finance's.
- **Real volume.** The test feed runs about 16 times faster than your
  business; your real traffic is inferred from 4,000 orders a day.
- **Your hardware.** I measured on one ordinary laptop, not on the machine
  this will run on.
- **A database outage.** Recovery is written down but not yet rehearsed.
- **"Checkout" as a purchase.** This is my reading of the feed; the web team
  has not confirmed it.
