# Schema check after keying quarantine on line_hash, 2026-12-15T11:35:35Z

```
PASS  an event inserted twice is stored once
PASS  event_date is the UTC date and revenue is quantity x price
PASS  invalid type, category, quantity, price, id and missing time are rejected
PASS  a quarantined line replayed or re-uploaded is stored once; unknown reasons are rejected
PASS  a scoreboard window upserted twice keeps the same absolute counts
PASS  a file logged twice keeps its first row; unbalanced counts are rejected

6 of 6 checks passed; all test rows rolled back.
```
