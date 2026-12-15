# Feed profile

Folder profiled: /opt/kloudkart/archive/equivalence_check

### Files

| files | with_header | without_header | with_extra_column | content_groups_seen_twice_or_more | files_in_those_groups | first_seq | last_seq |
|---|---|---|---|---|---|---|---|
| 397 | 395 | 2 | 3 | 0 |  | 2 | 400 |

### Lines by field count

| is_header | field_count | count |
|---|---|---|
| False | 4 | 15 |
| False | 5 | 19 |
| False | 6 | 10 |
| False | 7 | 8 |
| False | 8 | 14 |
| False | 9 | 6 |
| False | 10 | 16 |
| False | 11 | 10 |
| False | 12 | 44296 |
| False | 13 | 579 |
| True | 12 | 392 |
| True | 13 | 3 |

### Raw event_type spellings

| event_type | count |
|---|---|
| view | 18912 |
| product_view | 6348 |
| PAGE_VIEW | 6283 |
| View | 6246 |
| add_to_cart | 3430 |
| cart_add | 1222 |
| AddToCart | 1157 |
| purchase | 628 |
| Purchase | 254 |
| checkout | 235 |
| PURCHASE | 214 |
|  | 44 |

### Raw category spellings

| category | count |
|---|---|
| Phones and Accessories | 13771 |
| Appliances | 10663 |
| Groceries | 10273 |
| Fashion | 10011 |
| Phones and accessories | 48 |
| PHONES AND ACCESSORIES | 47 |
| phones & accessories | 46 |
| fashion | 41 |
| Groceries  | 39 |
|  | 34 |

### Raw currency values

| currency | count |
|---|---|
| GHS | 44414 |
| GHp | 487 |
|  | 72 |

### Event time layouts (and how many parse)

| layout | rows | parsed |
|---|---|---|
| yyyy-MM-dd HH:mm:ss | 36068 | 36018 |
| ISO 8601 with offset | 5716 | 5716 |
| epoch millis | 2466 | 2466 |
| dd/MM/yyyy HH:mm | 656 | 656 |
| other | 67 | 0 |

### Quarantine reasons (first failing rule per row)

| quarantine_reason | count |
|---|---|
|  | 44758 |
| invalid_event_time | 117 |
| truncated_row | 98 |

### Field-level flags on countable events, by event type

| flag | add_to_cart | purchase | view |
|---|---|---|---|
| invalid_quantity | 36 | 7 | 207 |
| invalid_unit_price | 43 | 14 | 228 |
| missing_product_id | 26 | 8 | 131 |
| missing_session_id | 27 | 2 | 145 |

### Event ids that appear more than once

| kind | across_files | event_ids | rows | extra_rows |
|---|---|---|---|---|
| identical event | False | 183 | 369 | 186 |
| same id, different content | True | 120 | 241 | 121 |

### Same-id-different-content rows: is the content a copy of another event?

| payload_also_under_another_id | count |
|---|---|
| False | 120 |
| True | 121 |

### Identical content under different event ids (genuine repeat events vs re-sent copies)

| involves_reused_id | content_groups | event_ids |
|---|---|---|
| False | 144 | 289 |
| True | 118 | 238 |

### Repeated event ids (including quarantined copies): is the first copy quarantined?

| first_copy_quarantine_reason | count |
|---|---|
|  | 304 |

### Lateness: landing time minus event time

| bucket | count |
|---|---|
| 30 min-24 h | 44720 |
| over 24 h | 38 |

### Lateness percentiles (seconds)

| rows | p50 | p95 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| 44758 | 3867.3929998874664 | 4204.2880001068115 | 5045.338999986649 | 79395.41400003433 | 112033.40100002289 |

### Events whose UTC event date differs from their landing date

| different_day | count |
|---|---|
| False | 44720 |
| True | 38 |

### Products: distinct valid prices per product

| distinct_prices | count |
|---|---|
| 3 | 26 |
| 1 | 152 |

### Formatted prices ('GHS 240.00', '1,240.00'): do they match the product's usual price?

| raw_price | matches_usual_price | count |
|---|---|---|
| 1,240.00 | False | 67 |
| GHS 240.00 | False | 56 |
| 1,240.00 |  | 1 |

### Looks wrong but is valid shopper data

| observation | rows | pct_of_countable |
|---|---|---|
| blank customer_id (guest shopper) | 18764 | 41.92 |
| city carries a region suffix (', Greater Accra') | 93 | 0.21 |
| city outside Ghana (Lagos) | 4494 | 10.04 |
| product_id seen exactly once (not in the regular catalogue) | 150 | 0.34 |

### Effect on purchases if uncaught

| issue | purchase_rows | revenue_at_stake_ghs |
|---|---|---|
| duplicate purchase rows (would be counted again) | 2 | 125.54 |
| purchases priced in pesewas (revenue x100 if read as cedis) | 21 | 5234794.29 |
| purchases with zero or negative quantity | 7 |  |
| purchases with an unusable price | 14 |  |
| purchases landing over 30 min after they happened | 1325 | 2252951.17 |
| purchases whose UTC event date differs from landing date | 1 | 5385.36 |
| quarantined rows that were purchases | 4 |  |

### Reconciliation: data rows = quarantined + unique countable + duplicates removed

| data_rows | quarantined_rows | countable_rows | unique_countable_events | duplicate_rows_removed |
|---|---|---|---|---|
| 44973 | 215 | 44758 | 44451 | 307 |

### Unique countable events by type

| event_type | events | revenue_ghs |
|---|---|---|
| add_to_cart | 5736 |  |
| purchase | 1320 | 2248932.83 |
| view | 37395 |  |
