# Mailpit inbox after run_20261215T2023Z_freshness_alert

Exported from the Mailpit API (http://localhost:8025/api/v1/messages): 2 message(s).

| received (UTC) | from | to | subject |
|---|---|---|---|
| 2026-12-15T20:26:25.032Z | kloudkart-pipeline@kloudkart.example | data-oncall@kloudkart.example | [FIRING] Kloud Kart shopper data is 34 s behind (bar 30 s) |
| 2026-12-15T20:28:55.143Z | kloudkart-pipeline@kloudkart.example | data-oncall@kloudkart.example | [CLEARED] Kloud Kart shopper data is fresh again (6 s behind) |

## [FIRING] Kloud Kart shopper data is 34 s behind (bar 30 s)

```
Shopper events are not queryable within the freshness bar.

Freshness lag: 34.2 s (threshold 30 s)
Files landed but not yet queryable: 12, oldest events_000041_20261215T202550.csv waiting 34.2 s
Files committed since the last check: 0, worst landed-to-queryable 0.0 s
Last batch committed at: 2026-12-15 20:25:50.726006+00:00
Checked at: 2026-12-15 20:26:25.010829+00:00

Who acts: the on-call data engineer for the shopper-activity pipeline.

First steps:
1. Is the streaming job running?
   docker compose exec spark pgrep -f stream_job.py
   If not, start it (README, Streaming job). It resumes from its checkpoint
   and catches up without double counting.
2. If it is running, read its last log lines. A "progress batch=" line shows
   which step is slow: latestOffset (listing the landing folder), addBatch
   (processing and the database write), walCommit/commitOffsets (checkpoint).
3. Is PostgreSQL up?  docker compose ps db
4. If the lag is not falling within 15 minutes, tell the Operations analyst
   that the live dashboard is behind, and by how much.
```

## [CLEARED] Kloud Kart shopper data is fresh again (6 s behind)

```
Freshness is back under 30 s for 3 checks in a row.
Firing since: 2026-12-15 20:26:25.010829+00:00
Worst lag while firing: 147.5 s

Freshness lag: 5.7 s (threshold 30 s)
Files landed but not yet queryable: 2, oldest events_000101_20261215T202851.csv waiting 3.9 s
Files committed since the last check: 3, worst landed-to-queryable 5.7 s
Last batch committed at: 2026-12-15 20:28:50.976674+00:00
Checked at: 2026-12-15 20:28:55.133694+00:00
```
