# Work breakdown: Kettle on Spark and Databricks

Jira: all items below were created in project CWDI on 2026-12-16 (epics CWDI-251 to CWDI-260, items CWDI-261 to CWDI-324, except CWDI-289 which is not part of this work). The parked Kinesis and EMR epic (EP) was not created.

Source: `doc/design/databricks-and-lakehouse-design.md`. Story points are rough planning estimates by the author, not validated by the team. Phase numbers match section 12 of the design.

| Phase | Meaning |
|---|---|
| 0 | Spikes |
| 1 | Foundation (licensing, decoupling, hardening) |
| 2 | Databricks v1 and readiness plugin |
| 3 | Trust (parity, AMQP, Delta merge) |
| 4 | Differentiate |
| Future | Parked |


## E0 (CWDI-251): Spikes: validate Databricks, licensing and executor assumptions (phase 0)

Time-boxed spikes S1-S6 from doc/design/databricks-and-lakehouse-design.md section 13. Each ends with a written finding and a go/no-go.

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E0-1 (CWDI-261) | Spike | 0 | S1: run the current driver bundle as a JAR task on a Databricks dedicated job cluster | 5 |
| E0-2 (CWDI-262) | Spike | 0 | S2: audit RDD, JavaSparkContext, AccumulatorV2 and spark.jars use for standard access mode | 5 |
| E0-3 (CWDI-263) | Spike | 0 | S3: Dataset.mapPartitions with Kettle classes on standard compute (Runtime 15.4+) | 3 |
| E0-4 (CWDI-264) | Spike | 0 | S4: event and metric flow without inbound path to the daemon | 5 |
| E0-5 (CWDI-265) | Spike | 0 | S5: Databricks Jobs API details | 3 |
| E0-6 (CWDI-266) | Spike | 0 | S6: confirm executors run the license check (local multi-executor test) | 2 |

## E1 (CWDI-252): Spark licensing: entitlement IDs, application limit, executor roles, daemon counting (phase 1)

Design doc/design/databricks-and-lakehouse-design.md sections 15.2 and 15.3 (D1, D6, D7). Builds on CWDI-133 (extensible license entitlements); does not define a separate payload format. Spark-specific parts only: the generic payload, issuer and portal work stays in CWDI-134..CWDI-142.

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E1-1 (CWDI-267) | Task | 1 | Propose the Spark application limit policy for the v4 entitlement contract (with CWDI-134 and CWDI-135) | 3 |
| E1-2 (CWDI-268) | Story | 1 | Runtime roles PROCESS, SPARK_DRIVER, SPARK_EXECUTOR; executors verify and take no slot | 5 |
| E1-3 (CWDI-269) | Story | 1 | Register plugin.spark-engine, plugin.spark-readiness, plugin.databricks, plugin.delta, plugin.spark-streaming in the portal catalog | 2 |
| E1-4 (CWDI-270) | Story | 2 | Issuer and portal: issue and show the Spark application limit | 5 |
| E1-5 (CWDI-271) | Story | 1 | SystemManager: choose license role by driver or executor JVM; deliver the activation to cluster nodes | 5 |
| E1-6 (CWDI-272) | Story | 1 | Daemon: require plugin.spark-engine at startup; count running requests against the Spark limit | 8 |
| E1-7 (CWDI-273) | Story | 1 | Licensing tests: local cluster, limit 1, crash frees slot, soft limit | 5 |
| E1-8 (CWDI-274) | Story | 2 | requireEntitlement at each add-on entry point (databricks, delta, spark-streaming, spark-readiness) | 3 |

## E2 (CWDI-253): Engine decoupling and hardening (big-data removal, B1-B7) (phase 1)

Design doc/design/databricks-and-lakehouse-design.md sections 3.3 and 7 (D3, D5).

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E2-1 (CWDI-275) | Story | 1 | Remove HBase module and daemon assembly HBase client | 3 |
| E2-2 (CWDI-276) | Story | 1 | Remove Parquet, ORC and Kafka native operations and big-data/shim dependencies | 5 |
| E2-3 (CWDI-277) | Story | 1 | Remove Kinesis native operation and AMQP EE dependency (AMQP returns in E7) | 3 |
| E2-4 (CWDI-278) | Story | 1 | Remove HadoopFileInput/Output aliases and overridePlugin calls in SystemManager | 2 |
| E2-5 (CWDI-279) | Story | 1 | Remove Hive Warehouse Connector and Impala table action; review Hive table action | 3 |
| E2-6 (CWDI-280) | Story | 1 | Clean up shim-related AppBuilderContext globs and unused version properties | 1 |
| E2-7 (CWDI-281) | Story | 1 | B1: step capability registry (spark-step-capabilities jar) replacing FORCE_COALESCE_STEPS | 8 |
| E2-8 (CWDI-282) | Story | 1 | B2: distributed inputs (CSV, JSON, Excel, DataGrid, RowGenerator, Sequence) | 13 |
| E2-9 (CWDI-283) | Story | 1 | B4: error hops (putError side output, thresholds) | 8 |
| E2-10 (CWDI-284) | Story | 3 | B3: batched JDBC writers for InsertUpdate, Update, Delete | 8 |
| E2-11 (CWDI-285) | Story | 3 | B5: fuse consecutive row-local generic steps | 5 |
| E2-12 (CWDI-286) | Story | 4 | B6: expression pushdown (SelectValues, ConstantsAdd, Calculator, ValueMapper) | 13 |
| E2-13 (CWDI-287) | Story | 3 | B7: per-step run mode (DISTRIBUTED / DRIVER_ONLY) | 3 |
| E2-14 (CWDI-288) | Story | 1 | Check file steps resolve Spark file-system URIs without named clusters | 3 |

## E3 (CWDI-254): Databricks launch: run configuration, Jobs API, artifacts (phase 2)

Design doc/design/databricks-and-lakehouse-design.md section 6 (Pillar A).

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E3-1 (CWDI-290) | Story | 1 | Extract SparkLaunchStrategy from SparkRunner (no behavior change) | 5 |
| E3-2 (CWDI-291) | Story | 2 | DatabricksAppHandle implementing SparkAppHandle (poll, state map, kill) | 8 |
| E3-3 (CWDI-292) | Story | 2 | DatabricksLaunchStrategy and DatabricksResourceManagerService | 8 |
| E3-4 (CWDI-293) | Story | 2 | ArtifactStager: bundle build, hash cache, upload to Unity Catalog volume | 8 |
| E3-5 (CWDI-294) | Story | 2 | Daemon Databricks profiles: host, OAuth M2M or PAT, secret references | 5 |
| E3-6 (CWDI-295) | Story | 2 | DatabricksRunConfiguration and Spoon dialog | 8 |
| E3-7 (CWDI-296) | Story | 2 | Surface Databricks failure reasons through StopReasonInfo | 3 |
| E3-8 (CWDI-297) | Story | 2 | Databricks end-to-end test in a sandbox workspace | 5 |
| E3-9 (CWDI-298) | Story | 2 | Document network requirements for the driver callback | 2 |

## E4 (CWDI-255): Lakehouse steps: Delta, Spark data source, Unity Catalog (phase 2)

Design doc/design/databricks-and-lakehouse-design.md section 8 (Pillar C).

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E4-1 (CWDI-299) | Story | 2 | Delta Table Input step and operation | 8 |
| E4-2 (CWDI-300) | Story | 2 | Delta Table Output step and operation | 8 |
| E4-3 (CWDI-301) | Story | 2 | Spark Data Source Input and Output steps (parquet, orc, avro, csv, json, text) | 13 |
| E4-4 (CWDI-302) | Story | 3 | Delta Table Merge step with source dedupe on key | 8 |
| E4-5 (CWDI-303) | Story | 3 | Unity Catalog browsing in Spoon through the daemon | 8 |
| E4-6 (CWDI-304) | Story | 4 | Delta maintenance (OPTIMIZE, VACUUM) step or job entry | 3 |
| E4-7 (CWDI-305) | Story | 4 | Lineage: transformation to table (stretch) | 5 |

## E5 (CWDI-256): Spark readiness plugin (licensed add-on) (phase 2)

Design doc/design/databricks-and-lakehouse-design.md section 9 (D2). No Spark or Hadoop dependency.

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E5-1 (CWDI-306) | Story | 2 | Plugin skeleton and packaging (spark-readiness-plugin) on the plugin-assembly pattern | 3 |
| E5-2 (CWDI-307) | Story | 2 | Analyzer core: classify steps NATIVE, PARALLEL, SINGLE_PARTITION, DRIVER_BOUND, BLOCKED, Spark-only | 8 |
| E5-3 (CWDI-308) | Story | 2 | Transformation-level checks (local paths, variables, sub-transformations, error hops, multiple hops) | 8 |
| E5-4 (CWDI-309) | Story | 2 | Spoon UI: canvas badges and readiness panel | 8 |
| E5-5 (CWDI-310) | Story | 2 | CLI batch scan with JSON and HTML report | 5 |
| E5-6 (CWDI-311) | Story | 3 | Effort estimate and migration backlog report | 5 |
| E5-7 (CWDI-312) | Story | 3 | Convert streaming steps action (AmqpConsumer to SparkAmqpInput; report KinesisConsumer as deferred) | 5 |

## E6 (CWDI-257): Parity checker (phase 3)

Design doc/design/databricks-and-lakehouse-design.md section 10 (Pillar E).

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E6-1 (CWDI-313) | Story | 3 | Clone TransMeta and inject capture sinks; sample inputs | 8 |
| E6-2 (CWDI-314) | Story | 3 | Run on Kettle engine and Spark engine locally; collect outputs | 8 |
| E6-3 (CWDI-315) | Story | 3 | Type-aware comparison rules and report (expected-difference warnings) | 8 |
| E6-4 (CWDI-316) | Story | 3 | Parity corpus of 50 transformations with expected outputs, run in CI | 13 |

## E7 (CWDI-258): AMQP step on our own definition (phase 3)

Design doc/design/databricks-and-lakehouse-design.md section 8.4 (D4).

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E7-1 (CWDI-317) | Story | 3 | SparkAmqpInput meta (BaseStreamStepMeta) and dialog | 8 |
| E7-2 (CWDI-318) | Story | 3 | SparkAmqpOperation using own meta and AmqpSparkReceiver | 5 |
| E7-3 (CWDI-319) | Story | 3 | AMQP tests and documentation | 3 |

## E8 (CWDI-259): Data-quality expectations step (phase 4)

Design doc/design/databricks-and-lakehouse-design.md section 11 (Pillar F). Depends on E2-9.

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E8-1 (CWDI-320) | Story | 4 | Expectations step: rules, actions warn/drop/quarantine/fail | 13 |
| E8-2 (CWDI-321) | Story | 4 | Expectation metrics through the metrics channel; optional Delta table | 5 |

## E9 (CWDI-260): Cross-cutting: tests, benchmarks, documentation (phase 1)

Design doc/design/databricks-and-lakehouse-design.md section 14.

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| E9-1 (CWDI-322) | Story | 1 | Benchmarks for B1 and B2 (rows per second, driver memory) | 5 |
| E9-2 (CWDI-323) | Story | 2 | User documentation: Databricks setup, steps, licensing | 5 |
| E9-3 (CWDI-324) | Story | 1 | Decision record: standard access mode (from S2 and S3) | 2 |

## EP: Parked: Kinesis and EMR (phase Future)

Appendix B of doc/design/databricks-and-lakehouse-design.md. Deferred by the team (D8). Do not schedule.

| ID | Type | Phase | Summary | Points |
|---|---|---|---|---|
| EP-1 | Story | Future | Kinesis step stage 1 (DStream, continuous) on own step | 8 |
| EP-2 | Story | Future | Kinesis stage 2 (Structured Streaming, AWS connector; Databricks source) | 13 |
| EP-3 | Story | Future | EMR on EC2 validation (YARN) and EMR Serverless launch strategy | 8 |

## Totals by epic (story points)

| Epic | Points |
|---|---|
| E0 | 23 |
| E1 | 36 |
| E2 | 78 |
| E3 | 52 |
| E4 | 53 |
| E5 | 42 |
| E6 | 37 |
| E7 | 16 |
| E8 | 18 |
| E9 | 12 |
| EP | 29 |
| **All** | **396** |
| All except parked (EP) | 367 |
