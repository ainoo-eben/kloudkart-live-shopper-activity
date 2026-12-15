2,400 events/s with flash sale for 1.5 min (cohort seed cohort_1-load-breakdown), job restarted with spark_seconds and write_seconds logged per batch. achieved 2,400 events/s against a target of 2400, over 90.0s. Well short of the target means the generator itself is the bottleneck.

| batch | files | rows | seconds | spark_seconds | write_seconds |
|---|---|---|---|---|---|
| 286 | 4 | 713 | 9.37 | 7.02 | 2.36 |
| 287 | 100 | 17674 | 13.47 | 5.88 | 7.59 |
| 288 | 64 | 10957 | 11.73 | 4.20 | 7.53 |
| 289 | 100 | 15673 | 13.84 | 5.99 | 7.86 |
| 290 | 100 | 15712 | 12.16 | 4.65 | 7.52 |
| 291 | 100 | 16857 | 11.12 | 4.38 | 6.75 |
| 292 | 100 | 17758 | 11.30 | 4.81 | 6.48 |
| 293 | 56 | 9228 | 8.39 | 2.45 | 5.94 |
| 294 | 100 | 17210 | 10.31 | 4.03 | 6.28 |
| 295 | 100 | 17302 | 10.73 | 3.97 | 6.77 |
| 296 | 100 | 17164 | 10.28 | 4.09 | 6.19 |
| 297 | 100 | 17665 | 11.19 | 4.07 | 7.12 |
| 298 | 100 | 17186 | 11.30 | 3.73 | 7.56 |
| 299 | 100 | 17072 | 10.56 | 3.90 | 6.66 |

Full batches (100 files): 11; mean 17025 rows; 11.48 s in all = 4.50 s Spark (3783 rows/s) + 6.98 s PostgreSQL write (2439 rows/s); 1483 rows/s end to end.
