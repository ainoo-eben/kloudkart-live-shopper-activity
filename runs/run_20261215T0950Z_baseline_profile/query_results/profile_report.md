# Feed profile
Landing folder: /opt/kloudkart/landing
### Files
| files | with_header | without_header | with_extra_column | content_groups_seen_twice_or_more | files_in_those_groups | first_seq | last_seq |
|---|---|---|---|---|---|---|---|
| 397 | 388 | 9 | 5 | 0 |  | 2 | 398 |
### Lines by field count
| is_header | field_count | count |
|---|---|---|
| False | 4 | 11 |
| False | 5 | 12 |
| False | 6 | 8 |
| False | 7 | 11 |
| False | 8 | 12 |
| False | 9 | 9 |
| False | 10 | 9 |
| False | 11 | 6 |
| False | 12 | 30930 |
| False | 13 | 420 |
| True | 12 | 383 |
| True | 13 | 5 |
### Raw event_type spellings
| event_type | count |
|---|---|
| view | 13068 |
| product_view | 4475 |
| View | 4454 |
| PAGE_VIEW | 4417 |
| add_to_cart | 2418 |
| cart_add | 873 |
| AddToCart | 804 |
| purchase | 465 |
| PURCHASE | 153 |
| Purchase | 140 |
| checkout | 130 |
|  | 31 |
### Raw category spellings
| category | count |
|---|---|
| Phones and Accessories | 9497 |
| Groceries | 7319 |
| Appliances | 7294 |
| Fashion | 7138 |
| phones & accessories | 37 |
| Phones and accessories | 33 |
| fashion | 32 |
| Groceries  | 29 |
| PHONES AND ACCESSORIES | 26 |
|  | 23 |
### Raw currency values
| currency | count |
|---|---|
| GHS | 31003 |
| GHp | 362 |
|  | 63 |
### Event time layouts (and how many parse)
| layout | rows | parsed |
|---|---|---|
| yyyy-MM-dd HH:mm:ss | 25085 | 25035 |
| ISO 8601 with offset | 4072 | 4072 |
| epoch millis | 1719 | 1719 |
| dd/MM/yyyy HH:mm | 514 | 514 |
| other | 38 | 0 |
### Quarantine reasons (first failing rule per row)
| quarantine_reason | count |
|---|---|
|  | 31262 |
| invalid_event_time | 88 |
| truncated_row | 78 |
### Field-level flags on countable events, by event type
| flag | add_to_cart | purchase | view |
|---|---|---|---|
| invalid_quantity | 22 | 8 | 145 |
| invalid_unit_price | 20 | 7 | 173 |
| missing_product_id | 17 | 3 | 103 |
| missing_session_id | 20 | 1 | 106 |
### Event ids that appear more than once
| kind | across_files | event_ids | rows | extra_rows |
|---|---|---|---|---|
| identical event | False | 225 | 455 | 230 |
| same id, different content | True | 101 | 202 | 101 |
### Same-id-different-content rows: is the content a copy of another event?
| payload_also_under_another_id | count |
|---|---|
| True | 102 |
| False | 100 |
### Identical content under different event ids (genuine repeat events vs re-sent copies)
| involves_reused_id | content_groups | event_ids |
|---|---|---|
| True | 98 | 201 |
| False | 36 | 72 |
### Repeated event ids (including quarantined copies): is the first copy quarantined?
| first_copy_quarantine_reason | count |
|---|---|
|  | 328 |
### Lateness: landing time minus event time
| bucket | count |
|---|---|
| 0-30 s | 29810 |
| 2-30 min | 964 |
| 30 min-24 h | 103 |
| 30 s-2 min | 357 |
| over 24 h | 28 |
### Lateness percentiles (seconds)
| rows | p50 | p95 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| 31262 | 13.671000003814697 | 25.88599991798401 | 1200.380000114441 | 79200.80900001526 | 108000.4200000763 |
### Events whose UTC event date differs from their landing date
| different_day | count |
|---|---|
| False | 31168 |
| True | 94 |
### Products: distinct valid prices per product
| distinct_prices | count |
|---|---|
| 1 | 118 |
### Formatted prices ('GHS 240.00', '1,240.00'): do they match the product's usual price?
| raw_price | matches_usual_price | count |
|---|---|---|
| 1,240.00 | False | 41 |
| GHS 240.00 | False | 48 |
| GHS 240.00 |  | 1 |
### Looks wrong but is valid shopper data
| observation | rows | pct_of_countable |
|---|---|---|
| blank customer_id (guest shopper) | 13201 | 42.23 |
| city carries a region suffix (', Greater Accra') | 71 | 0.23 |
| city outside Ghana (Lagos) | 3182 | 10.18 |
| product_id seen exactly once (not in the regular catalogue) | 92 | 0.29 |
### Effect on purchases if uncaught
| issue | purchase_rows | revenue_at_stake_ghs |
|---|---|---|
| duplicate purchase rows (would be counted again) | 11 | 7418.07 |
| purchases priced in pesewas (revenue x100 if read as cedis) | 11 | 3211532.28 |
| purchases with zero or negative quantity | 6 |  |
| purchases with an unusable price | 7 |  |
| purchases landing over 30 min after they happened | 3 | 4987.7 |
| purchases whose UTC event date differs from landing date | 1 | 2458.68 |
| quarantined rows that were purchases | 2 |  |
### Reconciliation: data rows = quarantined + unique countable + duplicates removed
| data_rows | quarantined_rows | countable_rows | unique_countable_events | duplicate_rows_removed |
|---|---|---|---|---|
| 31428 | 166 | 31262 | 30931 | 331 |
### Unique countable events by type
| event_type | events | revenue_ghs |
|---|---|---|
| add_to_cart | 4035 |  |
| purchase | 874 | 1886403.89 |
| view | 26022 |  |
