# Schema check, 2026-12-15T11:05:26Z, branch feature/postgres-tables

```
PASS  an event inserted twice is stored once
PASS  event_date is the UTC date and revenue is quantity x price
PASS  invalid type, category, quantity, price, id and missing time are rejected
PASS  a quarantined line replayed is stored once; unknown reasons are rejected
PASS  a scoreboard window upserted twice keeps the same absolute counts
PASS  a file logged twice keeps its first row; unbalanced counts are rejected

6 of 6 checks passed; all test rows rolled back.
```

## Tables

```
                                                                            List of relations
  Schema  |        Name         | Type  |   Owner   | Persistence | Access method | Size  |                                  Description                                  
----------+---------------------+-------+-----------+-------------+---------------+-------+-------------------------------------------------------------------------------
 activity | category_scoreboard | table | kloudkart | permanent   | heap          | 16 kB | Per-category view, cart and purchase counts per one-minute event-time window.
 activity | file_ingestion_log  | table | kloudkart | permanent   | heap          | 16 kB | One row per ingested file: latency, per-file reconciliation and audit.
 activity | quarantined_rows    | table | kloudkart | permanent   | heap          | 16 kB | Rows whose event cannot be counted, kept verbatim with the reason.
 activity | shopper_events      | table | kloudkart | permanent   | heap          | 16 kB | One row per unique shopper event; first copy of each event_id wins.
(4 rows)

```
