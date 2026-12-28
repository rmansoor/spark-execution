# Real-data test on Kubernetes (NYC taxi trips, S3 and Postgres)

Public data: NYC TLC yellow taxi trips, January to March 2024 (9,554,778 trips, 3 monthly CSVs, 513 MB), and the
taxi zone lookup (265 zones). The Parquet source files are converted to CSV, because the Parquet native operation was
removed (CWDI-276).

Services run as containers on kind's Docker network, so pods reach them by name: MinIO (`e2e-minio`, S3) and Postgres
(`e2e-postgres`). Test credentials are generated into `$RD/secrets.env` (owner-only) and are only written to
owner-only config files; the transformations use Kettle variables.

## Run it

```bash
tools/k8s-e2e/realdata/data.sh                                          # RD defaults to ~/k8s-realdata
EXTRA_JARS=$RD/jars MODE=cluster tools/k8s-e2e/setup.sh                 # image with hadoop-aws + AWS SDK bundle
tools/k8s-e2e/realdata/configure.sh                                     # s3a settings and connection variables
tools/k8s-e2e/realdata/make-ktrs.py $RD/ktr
tools/k8s-e2e/run.sh $RD/ktr/taxi-s3-summary.ktr                         # and taxi-pg-borough.ktr, taxi-pg-load.ktr
```

Remove the services with `docker rm -f e2e-minio e2e-postgres`.

## Transformations

| File | Steps | Output |
|---|---|---|
| `taxi-s3-summary.ktr` | Text file input `s3a://taxi/trips/*.csv` -> Filter rows (fare > 0 and distance > 0) -> Memory group by payment type -> Sort -> Text file output `s3a://results/payment-summary` | 5 rows in MinIO |
| `taxi-pg-borough.ktr` | same input and filter -> Stream lookup on pickup zone, lookup data from Table input (Postgres `zones`) -> Memory group by borough -> Table output (Postgres `borough_summary`) | 8 rows in Postgres |
| `taxi-pg-load.ktr` | Text file input (January) -> Table output (Postgres `trips_jan`) | 2,964,617 rows in Postgres |

## Result (2026-12-21, cluster mode, 1 driver pod + 2 executor pods, 1 core and 2 GB each, kind on a 12-core laptop)

| Transformation | Rows in | Wall time (Pan start to end) | Correct |
|---|---|---|---|
| taxi-s3-summary | 9,554,778 | 216 s | Yes: counts, sums and averages equal a plain Spark query on the same files (differences only in the last float digits) |
| taxi-pg-borough | 9,554,778 (+265 zones) | 250 s | Yes: all 8 boroughs equal the plain Spark join |
| taxi-pg-load | 2,964,617 | 105 s (JDBC write 50 s, 2 partitions) | Yes: row count and the sum of total_amount equal the CSV |

Rerun on the same setup after the bundle and client changes of 2026-12-23: 231 s, 176 s and 84 s, same results.

Wall time includes the daemon restart, pod start and Kettle start in each pod (about 40 to 60 s per run). The input is
read with Spark's CSV reader in 128 MB splits, so it is already distributed (2 to 4 partitions here).

## Result on PDI 3.0.0 (2026-12-27, cluster mode, same laptop and sizes, image with hadoop-aws 3.4.1 and the AWS SDK bundle)

| Transformation | Rows in | Wall time (Pan start to end) | Correct |
|---|---|---|---|
| taxi-s3-summary | 9,554,778 | 1,309 s | Yes: the 5 payment types equal a plain Spark query on the same files (9,211,232 filtered trips; counts, fare totals and averages identical, one last float digit differs) |
| taxi-pg-borough | 9,554,778 (+265 zones) | 2,348 s | Yes: all 8 boroughs equal the plain Spark join, trip counts and revenue to the cent |
| taxi-pg-load | 2,964,617 | 1,052 s | Yes: from an emptied table, 2,964,617 rows and a `total_amount` sum of 79,456,198.67, both equal to the CSV |

- **Rerun with #7, warm cluster (2026-12-27, afternoon):** taxi-s3-summary 679 s, taxi-pg-borough 855 s,
  taxi-pg-load 404 s, all correct again from emptied tables, each input read once. That is still about 3 to 4 times
  the 11.1 times (216 s, 250 s, 105 s) with the same pod sizes. The laptop ran about 15 other containers (another
  stack) during these runs; I have not measured how much that accounts for, so the cause of the rest is open.
- The first times below are 4 to 14 times those of 11.1 (216 s, 250 s, 105 s). Part of the difference was the triple read above
  (fixed in #7), part was waiting for pods: the driver pod took 4 to 5 minutes to start and the executors 4 to 9 more, because the cluster had just
  been restarted and unpacked a 4.75 GB image, and the laptop was busy with other builds. The Spark stages themselves
  were of the same order as on 11.1. This is not a throughput figure, and a run on a warm cluster should be repeated
  before the times are quoted anywhere.
- Pan's step summary for the S3 run said the input step processed 28,664,293 lines. The Spark event log shows why: the
  input **was** read from S3 three times. Debug-only `show()` (group by) and `count()` (sort) calls ran on every run,
  and nothing is cached, so each recomputed the input. The step counter summed the reads: 3 x 9,554,757 + 22 rows from
  a `show()`. Fixed in #7: one scan, a step count of 9,554,757, the same result, and 679 s instead of 2,017 s on a
  warm cluster. Earlier this note claimed the data was not read three times; that was wrong.
- `run.sh` stopped the previous daemon, waited 3 s and refused to start while port 53000 was still held. A daemon can
  take longer to exit, so a run sometimes did not start at all (Pan was not started). #7 makes `run.sh` wait up to 60 s.
- Cluster mode needs `LICENSE_FILE` for `setup.sh` (see the parent README).

## Findings

- Spark's image has no S3 connector. `assemblies/k8s-image/build-image.sh` now takes `EXTRA_JARS` (hadoop-aws 3.4.1
  and AWS SDK bundle 2.24.6 match Spark 4.0.1's Hadoop 3.4.1). The bundle adds about 560 MB; the image is 4.75 GB.
- The NYC files contain dirty rows (trips dated 2002, 2008 and 2009, negative fares); the filter removes the
  negative ones. Rows outside Jan to Mar 2024 are dropped during conversion.

## Benchmark: CSV file input, native vs generic (CWDI-282, CWDI-322)

`bench.sh` runs `taxi-csv-native.ktr` and `taxi-csv-generic.ktr`: CSV file input -> Filter rows -> Memory group by ->
Text file output. The generic variant adds a row number field, an option the native operation declines, so the step
runs as before: the Kettle step reads the whole file on the driver and the rows are handed to Spark from there. Both
read the same local file (mounted into all pods), because the Kettle step on the driver opens files through PDI VFS.
The driver's peak JVM heap comes from Spark's event log (`spark.eventLog.logStageExecutorMetrics`).

Cluster mode on kind, driver 3 GB (pod limit 3.4 GiB), 2 executors with 1 core and 2 GB each, 2026-12-22:

| Rows | Path | Result | Wall time | Driver peak heap |
|---|---|---|---|---|
| 1,000,000 | native | done | 76 s | 345 MB |
| 1,000,000 | generic | done | 118 s | 1,956 MB |
| 3,582,607 | native | done | 110 s | 362 MB |
| 3,582,607 | generic | **driver pod OOMKilled** after reading 3.55 million lines | - | over the limit |

The native path's driver heap stays flat as the input grows; the generic path grows with the row count and fails at
3.6 million rows. Both paths give the same trip counts per payment type; the sums differ only in the last floating
point digits (different summation order).

Run it with `RD=... E2E_DIR=... [ROWS=1000000] tools/k8s-e2e/realdata/bench.sh` after `setup.sh` (cluster mode),
`configure.sh` and `make-ktrs.py`.

### 10 GB, native path only (2026-12-23)

`COPIES=20 VARIANTS=native bench.sh` reads a folder with 20 hard links to each of the three monthly files: 60 files,
10.1 GB, 191,095,140 rows, with no extra disk used. Only the native operation reads a folder (Spark reads every file
in it); the Kettle step needs one file, and the generic path already fails at 3.6 million rows. Same cluster as above.

| Rows | Size | Path | Result | Wall time | Driver peak heap |
|---|---|---|---|---|---|
| 191,095,140 | 10.1 GB | native | done | 3,031 s (79 read tasks on 2 x 1 core) | 340 MB |

The trip counts per payment type are exactly 20 times the counts awk computes over the three files with the same
filter, and the fare sums match to the last digit awk prints. The driver heap is the same as for 1 million rows.
The time is bound by the 2 executor cores on one laptop; it is not a throughput figure for a real cluster.

`driver.session.timeout` is 3m in `daemon-k8s-cluster.properties`. The default of 30s expired before the driver pod
had started on a busy laptop. Before the daemon fix in the same commit, Pan then exited 0 although nothing ran.
