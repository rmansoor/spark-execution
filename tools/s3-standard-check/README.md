# S3 (CWDI-263): Kettle code in Dataset.mapPartitions on standard access mode

Databricks standard access mode has no `SparkContext`, no RDD API and, from Runtime 15.4, supports Java and Scala
`Dataset.map`/`mapPartitions`. Libraries must be on the Unity Catalog allowlist. This probe asks whether Kettle code
runs in that setup, and records which parts of today's engine are refused. Each probe catches its own error, so one
run answers all of them.

| Probe | What it does |
|---|---|
| `kettle-rows-in-mapPartitions` | CSV as `Dataset<Row>`; a Java `MapPartitionsFunction` converts to Kettle `RowMeta`/`ValueMeta*` and keeps `amount > 50` with Kettle's compare; Parquet out |
| `kettle-environment-on-executor` | the same after `KettleClientEnvironment.init()` in the task |
| `metrics-through-observe` | the output row count through `Dataset.observe` (public API, no accumulator) |
| `sparkContext`, `toJavaRDD`, `accumulator` | what today's engine uses |
| `isolated-loader-on-driver` | IsolatedDriverMain's approach: Kettle from a folder of jars, with only the platform loader as parent |

Output: `PASS name: ...` / `FAIL name: ...` lines on stdout, and the same as JSON under the report folder.

## Run it locally

```bash
export SPARK_HOME=<Spark 4.0.1 distribution> PDI_LIB=<PDI 3.x>/data-integration/lib LICENSE_FILE=<dev .helixact>
tools/s3-standard-check/run.sh classic   # local-cluster: separate executor JVMs, jars through spark.jars
tools/s3-standard-check/run.sh connect   # a local Spark Connect server; the client uploads the jars as artifacts
```

`connect` is the nearest local stand-in for standard access mode. The client has no SparkContext and the server runs
the functions from uploaded artifacts.

## What it needs on Databricks (from the local runs)

- Kettle as jars only: `kettle-core`, `kettle-engine`, `kettle-license`, `pdi-engine-api`, `pentaho-encryption-support`,
  and the commons, Guava and Jackson jars `run.sh` lists.
- `data-integration/classes` packed as a jar (`pdi-classes.jar`) with `kettle-password-encoder-plugins.xml` and
  `pdi-product.properties`. Without it, `KettleClientEnvironment.init()` fails with "Unable to find plugin with ID
  'Kettle'". PDI's `log4j2.xml` is left out so it can't replace the runtime's logging setup.
- The main class must be in a named package (`com.crosswalkdata.s3.S3Job`). On standard access mode Databricks starts
  a JAR task through its Scala kernel, which can't refer to a class in the default package: Databricks run 2 failed
  with "not found: value S3Job" and "Compilation Failed".
- On a Connect client, `SparkSession.builder().remote(...)` in Spark 4.0.1 set an auth token and so switched to TLS
  against a plaintext local server. The probe uses the Connect client's own builder for the local run only
  (`SPARK_REMOTE` set); on Databricks it takes the runtime's session.

## Result (2 Jan 2027, macOS arm64, JDK 17, Spark 4.0.1, PDI 3.0.0)

| Probe | classic | connect |
|---|---|---|
| kettle-rows-in-mapPartitions | PASS `2,bravo,75 / 4,delta,99 / 5,echo,51` | PASS, same rows |
| kettle-environment-on-executor | PASS, same rows | PASS, same rows |
| metrics-through-observe | PASS `rows_out=3` | PASS `rows_out=3` |
| sparkContext | PASS | FAIL `UNSUPPORTED_CONNECT_FEATURE.SESSION_SPARK_CONTEXT` |
| toJavaRDD | PASS | FAIL `UNSUPPORTED_CONNECT_FEATURE.RDD` |
| accumulator | PASS | FAIL `UNSUPPORTED_CONNECT_FEATURE.SESSION_SPARK_CONTEXT` |
| isolated-loader-on-driver | PASS | PASS |

## Result on Databricks (2 Jan 2027, DBR 17.3 LTS, standard access mode, single node, Spark 4.0.0 Connect session)

| Probe | m5d.large (8 GB), run 861461810784976 | m5d.xlarge (16 GB), run 22294122152983 |
|---|---|---|
| kettle-rows-in-mapPartitions | FAIL `SparkOutOfMemoryError: Not enough memory to start sandbox` | **PASS** `2,bravo,75 / 4,delta,99 / 5,echo,51` |
| kettle-environment-on-executor | FAIL (the same) | FAIL `UDF_USER_CODE_ERROR.GENERIC`; run 616424722834026's logs: `Unable to read file '?/.kettle/kettle.properties'` |
| metrics-through-observe | FAIL (the same) | **PASS** `rows_out=3` |
| sparkContext / toJavaRDD / accumulator | refused `UNSUPPORTED_CONNECT_FEATURE` | refused `UNSUPPORTED_CONNECT_FEATURE` |
| isolated-loader-on-driver | PASS (Kettle from the volume) | PASS |

Standard mode runs Java functions in a sandbox that needs more memory than an 8 GB node has left. The jars must be on
the Unity Catalog allowlist (one folder entry is enough), and the main class must be in a named package.

Why the environment failed: inside the sandbox `user.home` is `?`, and the cluster's environment variables (such as
`KETTLE_HOME`) don't arrive, so Kettle looks for `?/.kettle/kettle.properties`. The probe now sets the `KETTLE_HOME`
system property to a temporary folder in the task, and Kettle creates its home there (checked locally from an empty
folder). The Spark Connect client only gets the top error; the Kettle stack is in the driver's log4j log, delivered
with `cluster_log_conf`.
