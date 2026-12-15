# Schema, apply and reset checks, 2026-12-15T23:14:22Z, working tree after the audit fixes

```
PASS  an event inserted twice is stored once
PASS  event_date is the UTC date and revenue is quantity x price
PASS  invalid type, category, quantity, price, id and missing time are rejected
PASS  a quarantined line replayed or re-uploaded is stored once; unknown reasons are rejected
PASS  a scoreboard window recounted twice keeps the same absolute counts
PASS  a file logged twice keeps its first row; unbalanced counts are rejected

6 of 6 checks passed; all test rows rolled back.

apply_schema.py, run twice (idempotent: same tables, no error):
INFO apply_schema applied 001_create_schema.sql
INFO apply_schema applied 002_create_shopper_events.sql
INFO apply_schema applied 003_create_quarantined_rows.sql
INFO apply_schema applied 004_create_category_scoreboard.sql
INFO apply_schema applied 005_create_file_ingestion_log.sql
INFO apply_schema applied 001_create_schema.sql
INFO apply_schema applied 002_create_shopper_events.sql
INFO apply_schema applied 003_create_quarantined_rows.sql
INFO apply_schema applied 004_create_category_scoreboard.sql
INFO apply_schema applied 005_create_file_ingestion_log.sql
events stored afterwards: 1757685

reset_tables.py without CONFIRM_RESET (must refuse and change nothing):
ERROR reset_tables refusing to empty tables: set CONFIRM_RESET=yes to confirm
exit code: 1
events stored afterwards: 1757685
```
