# Design: Kettle on Spark and Databricks (Visual ETL for the Lakehouse)

| | |
|---|---|
| Status | Draft for review |
| Scope | `spark-execution` (AEL), Kettle client (`pentaho-kettle-10.1`) |
| Related code | `pdi-engine-spark`, `pdi-spark-app`, `daemon/pdi-websocket-daemon`, `core` |
| Comparison baseline | Apache Hop: `plugins/engines/beam`, `plugins/engines/spark` |
| Commercial model | All components are licensed. The readiness analyzer is a separate plugin (section 9.4). No Hadoop or big-data plugins (section 2.1) |

## 1. Summary

`spark-execution` already runs any Kettle transformation on Spark. Native operations cover 39 steps, and every other step runs through a generic wrapper. Apache Hop's native Spark engine uses the same wrapper pattern, so engine parity alone will not differentiate Kettle.

This document proposes making Kettle the visual designer and migration path for Spark and Databricks. It has three parts:

1. **Engine hardening.** Remove the scalability and correctness gaps that make "runs on Spark" misleading today.
2. **Databricks as a first-class target.** A Databricks run configuration, Delta and Unity Catalog steps, and data-quality expectations.
3. **Trust tooling.** A Spark readiness analyzer and a parity checker, so customers can migrate existing `.ktr` estates with evidence that results match.

Team decisions since the first draft (section 2.1): everything is licensed (through the entitlement model of Jira CWDI-133, with five new `plugin.*` entitlement IDs and one new Spark limit policy), the readiness analyzer ships as its own plugin, no Hadoop or big-data plugins are used, AMQP is rebuilt on our own step (Kinesis is deferred), and the Hive Warehouse Connector is dropped. The big-data decision removes 7 native operations and several dependencies (section 3.3). Kinesis is deferred; its research is kept in Appendix B. How a Spark job counts against an instance limit is still open (section 15.3).

The most important finding from the Databricks research: **the current engine can run on Databricks classic compute with dedicated access mode, but not on standard access mode or serverless without a significant redesign.** The engine depends on `JavaSparkContext`, `AccumulatorV2` and `spark.jars`, which those modes restrict (section 4).

## 2. Goals and non-goals

### Goals
- G1. A user selects a Databricks run configuration in Spoon and runs an existing transformation on a Databricks job cluster, with status, metrics and logs in Spoon.
- G2. Steps that write to or read from lakehouse tables (Delta, Unity Catalog) exist as native, distributed Spark operations.
- G3. Before running, the user sees which steps are native, parallel, single-partition, driver-bound or unsupported, and why.
- G4. A customer can verify that a transformation produces equivalent output on Spark and on the Kettle engine.
- G5. No regression for the existing YARN, Kubernetes and standalone paths.

### Non-goals (this document)
- Serverless compute support (needs a Spark Connect re-architecture; see 4.3).
- Beam, Flink or other engines. The `Engine` API permits them later.
- Replacing Databricks notebooks or Lakeflow pipelines. We generate compatible artifacts and do not compete with the platform.
- Kettle job (`.kjb`) to Databricks Workflow conversion (listed as future work, section 12).

### 2.1 Decisions taken

| # | Decision | Consequence | Where |
|---|---|---|---|
| D1 | Everything in this design is licensed. | Each add-on checks a license entitlement. Add-ons use the entitlement model being built in Jira CWDI-133 (signed grants per plugin). Spark drivers and executors are ephemeral, so licensing a cluster run needs its own rules (15.3). | 15 |
| D2 | The readiness analyzer is delivered as a plugin (add-on), installable on designer machines with no Spark dependency. | It is packaged and entitled separately from the engine add-on. The step-capability metadata it reads lives in a small shared library used by both. | 9.4 |
| D3 | No Hadoop or big-data plugins. Only what ships in PDI is used. | Several native operations lose their dependencies and are removed or replaced. The bundle shrinks. Parquet, ORC and Kafka need a different home (Spark-only steps from our own plugin). | 3.3, 8 |

| D4 | AMQP keeps working, built on our own step definition instead of the EE plugin. Kinesis was in scope but is deferred (D8). | One new Spark step in our plugin, with migration of existing `.ktr` files (section 8.4). | 8.4 |
| D5 | The Hive Warehouse Connector is dropped. | It is an HDP 3.x reflection wrapper and not a differentiator (section 3.3). | 3.3 |
| D6 | Add-ons are licensed through the **existing entitlement work in Jira CWDI-133** (payload v4 with signed grants, `requireEntitlement`, portal catalog). This design adds five entitlement IDs and one new policy, the Spark application limit. It does **not** define a competing payload format. | Specified in section 15.2. The Spark limit needs a policy field that CWDI-133 does not have yet (section 15.2, "What this design needs from CWDI-133"). | 15.2 |
| D7 | The Spark limit is **separate** from the PDI process limit. **One Spark application is one instance, counted by the daemon** (option B). Drivers and executors verify the license and take no slot. | Roles in `LicenseEnforcement`, daemon-side counting, a Spark application limit policy in the entitlement contract. | 15.3 |
| D8 | **Kinesis is deferred** (decided after the team's Kinesis and EMR answers). The research is kept in Appendix B. | The Kinesis native operation leaves the build now. EMR is no longer a Phase 2 gate; it stays a supported launch option (6.6). | App. B, 6.6 |

D3 does not remove Hadoop **libraries** that Apache Spark itself ships (the Hadoop client Spark uses for S3A, ABFS and local file systems). It removes the Pentaho big-data plugin, the shims and the named-cluster concept.

## 3. Current state (evidence from code)

### 3.1 Architecture

```mermaid
flowchart LR
  Spoon[Spoon / Pentaho Server<br/>SparkRunConfiguration] -- websocket /execution --> Daemon
  subgraph Daemon[Daemon: Spring Boot]
    RSE[RequestServerEndpoint]
    SR[SparkRunner<br/>SparkLauncher.startApplication]
    RMS[SparkResourceManagerService<br/>YARN / K8s / Default]
  end
  SR -- spark-submit --> Cluster[(YARN / K8s / Standalone)]
  Cluster --> Driver[pdi-spark-driver<br/>SparkContextDriver<br/>EngineLoader / SystemManager<br/>Kettle plugin registry, no OSGi]
  Driver -- websocket back to daemon<br/>ExecutionFetchRequest --> RSE
  Driver --> Engine[SparkEngine<br/>ExecutionPlan, OperationResolver]
  Engine --> Native[39 native SparkOperations]
  Engine --> Generic[GenericSparkOperation<br/>KettleStepFunction.mapPartitions]
```

Key facts, each verified in source:

- The driver opens the websocket connection **to** the daemon and fetches the execution by request ID (`SparkContextDriver.sendFirstRequestToServer`, `ExecutionFetchRequest`). Metrics and logs flow back over the same socket (`TransWebSocketEngineAdapter`, accumulators in `impl/accumulators`).
- The daemon launches Spark with `org.apache.spark.launcher.SparkLauncher` (`SparkRunner.execute`) and tracks the result as a `SparkAppHandle`. `RequestServerEndpoint` uses `SparkAppHandle` for state listeners and `kill()`.
- `SparkResourceManagerFactory` selects a `SparkResourceManagerService` from the `spark.master` URL (`ResourceManagerType`: LOCAL, YARN, KUBERNETES, SPARK, UNKNOWN). The interface covers post-launch setup, extra Spark properties, and cancel.
- Plugin jars are passed through `spark.jars` and `spark.{driver,executor}.extraJavaOptions` (`SparkConfigGenerator`).
- Step resolution is in `PluginRegistryResolver`: a native `SparkOperationFactory` if registered by `@SparkOperationMapping`, otherwise `GenericSparkOperation`.
- Spark 4.0.1, Scala 2.13.16, Java 17 (root `pom.xml`).
- **No Karaf or OSGi in the code.** `SparkContextDriver` calls `EngineLoader.load()`, which calls `SystemManager.loadEngine("spark")`. `SystemManager` initializes the Kettle environment (client ID, `DI_HOME`, plugin base folders, metastore and shared-objects locations) and loads the engine from the Kettle plugin registry. A search of the repository finds no OSGi API use. Karaf appears only in two stale places: a sentence in `pdi-spark-app/README.md` and the `system/karaf/...` exclusion globs in `AppBuilderContext`. Both should be cleaned up.

### 3.2 Gaps this design addresses

| # | Gap | Evidence |
|---|---|---|
| 1 | 72 steps are forced to a single partition | `SparkStepsCategory.FORCE_COALESCE_STEPS`; `GenericSparkOperation.apply` calls `coalesce(1)` |
| 2 | Generic input steps run on the driver and materialize all rows in memory | `GenericSparkOperation.apply` uses `runOnDriver` then `spark().createDataset(list)` |
| 3 | Step error handling is unsupported | `KettleStepFunction.RowIterator.putError` throws; TODO in source |
| 4 | Per-step Row to `Object[]` conversion in chains of generic steps | `KettleStepFunction`, `StructTypeMapper` |
| 5 | Nothing tells the user before the run which steps are slow or unsafe | Only an icon painter exists (`SparkStepCategoryIconPainterExtensionPoint`) |
| 6 | Submission is bound to `SparkLauncher`, so Databricks cannot be targeted | `SparkRunner.execute` |
| 7 | No lakehouse steps (Delta, Unity Catalog, Iceberg) | none in `@SparkOperationMapping` list |
| 8 | Native operations depend on big-data plugin, shim and non-PDI plugin artifacts (conflicts with D3) | `pdi-spark-engine-operations/pom.xml`, `pdi-spark-hbase/pom.xml` (section 3.3) |

### 3.3 Impact of "PDI only, no Hadoop or big-data plugins" (D3)

I compared `pdi-spark-engine-operations` and `pdi-spark-hbase` with the plugins in `pentaho-kettle-10.1/plugins` (it has `avro-format` and `streaming` with only `jms` and `mqtt`; it has no parquet, orc, kafka, hbase or hadoop plugin).

| Native operation (step ID) | Depends on | Under D3 |
|---|---|---|
| HBaseInput, HBaseOutput (`pdi-spark-hbase` module) | `pdi-hbase-core`, big-data hbase meta, `shim-api`, HBase client | **Remove** the module, its assembly entry and the HBase client in the daemon assembly |
| ParquetInput, ParquetOutput, OrcInput, OrcOutput | big-data `formats-meta`, `org.pentaho.hadoop.shim.api.format` (type mappers) | **Remove**; replace with Spark-only data source steps (section 8.2) |
| KafkaConsumerInput | `org.pentaho.big.data.kettle.plugins.kafka`, `kafka-plugin-core`, named cluster | **Remove** for now; Kafka as a Spark-only step later |
| HadoopFileInputPlugin and HadoopFileOutputPlugin aliases | big-data plugin step IDs. `SystemManager` overrides them to TextFileInput and TextFileOutput | **Remove** the aliases and the `Util.overridePlugin` calls |
| KinesisConsumer | `kinesis-plugin-impl` (not in PDI) | **Remove for now** (D8). Remove `KinesisConsumer` from `SparkStepsCategory.SPARK_AWARE_STEPS`. Rebuild later (Appendix B) |
| AmqpConsumer | `pentaho-ee-streaming-amqp-plugin` (EE, not in PDI): `AmqpConsumerMeta`, `AmqpClient` | **Rewrite** on our own step and operation (D4, section 8.4) |
| AvroInputNew, AvroOutput | `plugins/avro-format` (in PDI) | Keep |
| MQTTConsumer | `plugins/streaming/impls/mqtt` (in PDI) | `SparkStepsCategory.SPARK_AWARE_STEPS` lists it, but I found no `@SparkOperationMapping` for it. Either implement it or remove it from the list |
| All other mapped steps (Table, TextFile, Group, Sort, Join, Mapping family, MetaInject, TransExecutor and so on) | PDI core and PDI plugins | Keep |

Result: 7 of the 39 mapped native step IDs are removed (HBase 2, Parquet 2, ORC 2, Kafka 1). Kinesis is removed until it is rebuilt (D8), and AMQP is re-homed (D4). That leaves 31 native operations, 30 of them untouched. In all, 8 of the 39 leave the build now.

Other effects:
- Dependencies to remove from `pdi-spark-engine-operations/pom.xml`: `shim-api`, `pentaho-big-data-impl-cluster`, `pentaho-big-data-kettle-plugins-formats-meta`, `kafka-plugin-core`, `kinesis-plugin-impl`, `spark-streaming-kinesis-asl` (with `KinesisSparkOperation`, `KinesisMessageHandler` and the `jackson-dataformat-cbor` entry that exists only for Kinesis) and `pentaho-ee-streaming-amqp-plugin`. This also removes the Amazon Software License code from the bundle for now. Remove the `pentaho-hadoop-shims.version` property when nothing uses it.
- `AppBuilderContext` exclusions for Hadoop shims, `*shim*.kar` and the big-data `pentaho-mapreduce-libraries.zip` become dead and can go (together with the `system/karaf/...` globs). The app bundle gets smaller, which helps spike S1.
- **Hive Warehouse Connector: dropped (D5).** `HiveWarehouseConnectorHelper` loads `com.hortonworks.hwc.HiveWarehouseSession` and `com.hortonworks.spark.sql.hive.llap.*` by reflection, and its own comment says it needs HDP 3.x or later with the HWC assembly jar. It is used by `TableInputSparkOperation.applyHiveWarehouseActions` and `TableOutputWarehouseActionImpl`. It is not a differentiator: it only helps customers on Hortonworks-lineage Hive ACID tables, it is irrelevant on Databricks, and Delta covers the transactional-table use case. Remove the helper, `TableOutputWarehouseActionImpl` and the branches that call them. Review `HiveTableOutputActionImpl` and `ImpalaTableOutputActionImpl` in Phase 1: keep a Hive action only if it uses plain Spark SQL (for example `saveAsTable`), and drop the Impala action (Cloudera-specific). Keep `spark-hive` only if that review finds a use for it.
- File paths such as `hdfs://` still work if Spark's Hadoop client is on the classpath, but named clusters do not exist. File steps resolve paths as Spark file-system URIs (`s3a://`, `abfss://`, `/Volumes/...`). I did not trace `FileInputResolver` end to end; verify this in Phase 1.
- Test-scope `hadoop-minicluster` and `hadoop-hdfs` dependencies are only needed by the HBase, Parquet and ORC tests; remove with them.

### 3.4 Related work already in Jira (project CWDI)

Found while preparing the Jira items. These overlap with, or should be coordinated with, this design.

| Jira | What it is | Relationship |
|---|---|---|
| CWDI-133 (epic, in progress), stories 134 to 142 | Extensible license entitlements: payload v4, signed grants, `requireEntitlement`, portal catalog | **Licensing for this design builds on it** (section 15.2). Do not create a parallel format |
| CWDI-158 (epic, in review) | Plugin licensing: try before you buy (free design, 100-row preview, licensed runs, trial) | Same model can apply to the Spark add-ons (design free, run licensed). Product decision |
| CWDI-145 (epic) "Crosswalk PDI enterprise plugin suite" | Standalone plugins, including `parquet-plugin` (DuckDB Parquet Input and Output for Parquet, Delta Lake and Iceberg), `data-quality-plugin` (Data Quality Rules, Schema Drift Guard), `cdc-plugin` | **Overlaps** with section 8 (Delta, Spark data source steps) and section 11 (expectations). The DuckDB steps run on the Kettle engine, ours on Spark. They can also serve as the Kettle-engine counterpart for the parity checker (section 10), which would make Spark-only Delta and Parquet steps comparable. Open question 6 |
| CWDI-194 (epic) Studio Pipelines | Web designer for transformations as a Pentaho Server plugin | The readiness view could later appear there. Not in scope now |

## 4. Databricks constraints that shape the design

Sources are Databricks documentation pages, fetched during this research (docs.databricks.com/aws/en: *compute/access-mode-limitations*, *compute/dedicated-limitations*, *compute/serverless/limitations*, *jobs/how-to/use-jars-in-workflows*, *compute/configure*, *delta/merge*, *ldp/expectations*). Re-verify before implementation because these pages change.

### 4.1 Compute modes versus what the engine needs

| Engine dependency | Classic, dedicated | Classic, standard | Serverless |
|---|---|---|---|
| `JavaSparkContext` / RDD API (63 files import `JavaSparkContext`) | Supported | **Not supported** | **Not supported** (Spark Connect) |
| `AccumulatorV2` (`org.apache.spark.util`), used for metrics and logging | Supported (inferred; dedicated page lists no restriction) | Likely unavailable (RDD and `sc` are blocked; accumulators not explicitly documented, verify in S2) | **Blocked** (`org.apache.spark.util.*` is an internal API) |
| `spark.jars`, `extraJavaOptions`, `executorEnv.*` (how plugins and Kettle config reach executors) | Supported | **Restricted on Runtime 19+** | Most Spark configs unsupported |
| Kettle plugin registry loaded from the bundle (no OSGi after Karaf removal) and any native libraries | Supported (inferred) | Unverified; JARs must be allowlisted by an admin (verify in S2/S3) | Native libs not permitted |
| `Dataset.mapPartitions` closure (`KettleStepFunction`) | Supported | Supported on Runtime 15.4 LTS+ | Via Spark Connect client |
| spark-submit style launch | Supported | **Spark-submit job tasks not supported; use JAR task** | JAR task only |
| Spark UI and logs | Yes | Yes | **No** (client-side logs only) |
| Max runtime | none | none | 7 days |

### 4.2 Other facts we rely on
- A JAR task requires matching Scala (2.13) and JDK (17) versions. Our build already targets both. Spark dependencies must be `provided` (Databricks supplies them).
- On standard compute, an admin must allowlist JAR paths and Maven coordinates.
- Delta Lake `MERGE` supports matched update/delete, not-matched insert and not-matched-by-source clauses. It fails if multiple source rows match one target row, so the source must be deduplicated first. This directly constrains the Delta Merge step design.
- Lakeflow expectations use SQL boolean constraints with three actions: warn (keep), drop, fail. Constraints cannot call custom Python functions or external services. Quarantine of invalid rows is a documented pattern, not a built-in action.

### 4.3 Decision: target dedicated classic compute first

**Decision.** Phase 1 targets Databricks **classic job compute with dedicated access mode**. That is the only mode where the existing engine architecture works with limited changes.

**Alternatives considered.**

| Option | Pros | Cons | Verdict |
|---|---|---|---|
| A. Dedicated classic compute | Engine works nearly as-is; fastest to ship | Not the Databricks default; some customers will only allow standard | **Chosen for v1** |
| B. Standard access mode | Databricks default and recommended | Requires removing RDD and accumulator use (63 files import `JavaSparkContext`), a new metrics channel, a new plugin delivery path, and JAR allowlisting | Spike S2, decide after v1 |
| C. Serverless | Zero cluster management; best commercial story | Requires full Spark Connect rewrite; no RDD or internals; no Spark UI; native libs forbidden | Not now |

Option B and C share one prerequisite: replace accumulators and `JavaSparkContext` with public-API alternatives. Gap items 1 to 3 (section 3.2) should be designed so the refactor is a subset of that work.

## 5. Proposed architecture

```mermaid
flowchart LR
  Spoon[Spoon<br/>Databricks run config<br/>Readiness view, Parity checker] --> Daemon
  subgraph Daemon
    RSE[RequestServerEndpoint]
    LS[SparkLaunchStrategy<br/>NEW abstraction]
    LS --> SL[SparkLauncherStrategy<br/>existing]
    LS --> DB[DatabricksLaunchStrategy<br/>NEW: Jobs API]
    ART[ArtifactStager<br/>NEW: UC Volume upload, hash cache]
  end
  DB --> ART --> Vol[(UC Volume<br/>app + plugin bundle)]
  DB -- runs/submit, get, cancel --> WS[Databricks workspace]
  WS --> Job[Job cluster dedicated<br/>JAR task: pdi-spark-driver]
  Job -- websocket to daemon --> RSE
  Job --> Delta[(Delta / Unity Catalog)]
```

### 5.1 Principles
- **Do not touch the engine for submission work.** `DatabricksAppHandle` implements the public `SparkAppHandle` interface, so `RequestServerEndpoint`, cancellation windows and listeners keep working.
- **Daemon holds credentials.** Spoon only references a named Databricks profile (section 6.3).
- **Native first for lakehouse.** Delta steps are `SparkOperation`s, not generic wrappers.

## 6. Pillar A: Databricks run configuration and submission

### 6.1 Components

| Component | Module | Change |
|---|---|---|
| `DatabricksRunConfiguration` + UI | `core` (next to `SparkRunConfiguration`) | New run-configuration type: profile name, compute mode (new job cluster, existing cluster ID, cluster policy), node type, workers or autoscale range, runtime version, Spark conf overrides, UC volume path, timeout |
| `SparkLaunchStrategy` | daemon | Extract from `SparkRunner.execute`. Existing code becomes `SparkLauncherStrategy`. No behavior change |
| `DatabricksLaunchStrategy` | daemon | Submits via Jobs API, returns `DatabricksAppHandle` |
| `DatabricksAppHandle` | daemon | Implements `SparkAppHandle`; background poll maps run state to handle state; `kill()` calls cancel run |
| `DatabricksResourceManagerService` | daemon | Implements `SparkResourceManagerService` (`resolveSparkAppInfo`, `cancelRequest`, `cleanupRequest`) |
| `ArtifactStager` | daemon | Builds and uploads the app bundle; content-hash cache |
| Profile store | daemon `ApplicationProperties` | Named workspace profiles |

`ResourceManagerType` is derived from `spark.master`, which does not exist for Databricks. Selection must move to the run configuration's launch strategy for this path, and the existing master-based detection stays for YARN and Kubernetes.

### 6.2 Run lifecycle

1. Spoon sends `ExecutionRequest` with the Databricks run-config name (existing channel).
2. Daemon resolves the profile and stages the bundle if the content hash is not already in the volume.
3. Daemon calls the Jobs API one-time run submission (`runs/submit`) with a JAR task, the main class of the existing driver, and the same app arguments `SparkRunner` builds today (request ID, websocket URL, timeouts).
4. A poller updates `DatabricksAppHandle` state. Mapping (to confirm against the API reference):

| Databricks run state | `SparkAppHandle.State` |
|---|---|
| `PENDING`, `QUEUED` | `SUBMITTED` |
| `RUNNING` | `RUNNING` |
| `TERMINATED` + `SUCCESS` | `FINISHED` |
| `TERMINATED` + `FAILED` / `TIMEDOUT` | `FAILED` |
| `TERMINATED` + `CANCELED`, or cancel requested | `KILLED` |
| `INTERNAL_ERROR`, poll failures beyond a threshold | `LOST` or `FAILED` |

5. The driver connects back over websocket exactly as today. Execution events and metrics reach Spoon unchanged.
6. On failure before the driver connects, the daemon surfaces the Databricks `state_message` through `StopReasonInfo`/`RequestData` (this extends BACKLOG-49589, which already propagates stop reasons).

I could not retrieve the Jobs API reference page (it is script-rendered), so field names and state values above come from general knowledge and must be checked against the API reference before implementation.

### 6.3 Authentication and secrets
- Recommended: **daemon-side profiles** (host, auth type, and secret reference), configured by an administrator. Spoon users pick a profile name. This keeps tokens out of `.ktr`, run-config exports and Spoon machines.
- Supported auth: OAuth machine-to-machine (service principal) preferred; personal access token as fallback.
- Secrets use the daemon's existing secret handling (there is a `secrets-manager-plugin` workspace to align with). Never log tokens; redact in `SparkConfigGenerator` style blacklists (`SparkPropertyBlacklistEnum` is the existing pattern).
- Least privilege: the service principal needs permission to submit runs, use the cluster policy, and write only to the designated volume path.

### 6.4 Artifact delivery
- Today `spark.jars` lists plugin jars from local directories. On Databricks, upload once to a Unity Catalog volume and reference as task libraries.
- Content-hash the bundle (Kettle version + plugin set + driver app) so unchanged bundles are not re-uploaded. Remove stale hashes by age.
- Bundle size is a risk (Kettle plus plugins). Check library size and count limits in spike S1.

### 6.5 Callback networking
The driver must reach the daemon websocket. Options:

| Option | Notes |
|---|---|
| Daemon on a reachable endpoint (VPC peering, PrivateLink, or public TLS with OAuth) | Matches current design; the daemon already has TLS and OAuth config (`SslConnectorConfig`, `OAuth2Config`) |
| Poll-based fallback: driver writes events to a volume or Delta table; daemon reads | No inbound path needed; higher latency; new code |

v1 uses the first option and documents the network requirement. The poll-based fallback is Spike S4 and is needed for locked-down customers.

### 6.6 Amazon EMR (optional launch target)

Customers who run Spark on EMR can be served by the launch-strategy abstraction (6.1). EMR is not a Phase 2 gate since Kinesis was deferred (D8). Validate it when a customer needs it:

| EMR flavor | How it is launched | Status in `spark-execution` |
|---|---|---|
| EMR on EC2 | YARN. `YarnSparkResourceManagerService` and `SparkLauncher` already exist | Needs validation and hardening on EMR (spike S8), not new code |
| EMR on EKS | Kubernetes. `KubernetesSparkResourceManagerService` already exists | Needs validation (later) |
| EMR Serverless | `StartJobRun` API: `jobDriver.sparkSubmit` with an S3 `entryPoint`, `sparkSubmitParameters`, an `executionRoleArn` (job runtime role) and S3 log settings | New `EmrServerlessLaunchStrategy`, same pattern as `DatabricksLaunchStrategy`. Later phase |

Points to check (spike S8, now optional) for EMR on EC2:
- **Spark version.** The engine is built on Spark 4.0.1, Scala 2.13 and Java 17. EMR's own Spark is whatever the chosen EMR release ships. With the daemon launching through `SparkLauncher`, the Spark distribution in the daemon's `SPARK_HOME` is what spark-submit uploads to YARN, so the cluster does not have to run Spark 4. Confirm this works on EMR (including the Hadoop client version that Spark 4 brings). I did not verify which EMR release ships which Spark version.
- **Connectors.** Connectors that EMR includes in its image belong to EMR's Spark. With our own Spark distribution, any connector must be added to the application bundle.
- **Storage and identity.** Use the EMR instance profile or role for S3 and other AWS access. No access keys in steps or run configurations.
- **License delivery.** On YARN, `spark.executorEnv.*` and `spark.yarn.appMasterEnv.*` are available (they are restricted only on Databricks standard compute). The value shows up in the Spark and YARN UIs and history server unless redacted, so set `spark.redaction.regex` to cover it, or fetch the activation from AWS Secrets Manager at driver start.
- **Callback networking.** The driver on an EMR node must reach the daemon's websocket. Run the daemon in the same VPC or peered network, or on the EMR primary node.

## 7. Pillar B: Engine hardening (prerequisite for credibility)

These changes help every target (YARN, K8s, Databricks), not only Databricks.

| ID | Change | Approach |
|---|---|---|
| B1 | Replace the static coalesce list with step capability metadata | Annotation or registry per step type: `ROW_LOCAL`, `KEYED` (repartition by key), `GLOBAL_ORDER`, `INPUT`, `SIDE_EFFECT`. `isParallelSafe` derives from it. Keep the current list as the seed and as an override file |
| B2 | Distributed generic inputs | Replace `runOnDriver` for CSV, JSON and Excel inputs with Spark file sources; DataGrid and RowGenerator with `spark.range` or a small driver dataset; Sequence with `row_number`/partition-aware numbering |
| B3 | Batched JDBC writers | InsertUpdate, Update, Delete via `foreachPartition` with batching; partition count capped to protect the target database |
| B4 | Error hops | Implement `putError` as a side output (second dataset or tagged column), apply a per-step error threshold, wire to the step's error target. Needed for migration credibility |
| B5 | Fuse row-local generic steps | Consecutive `ROW_LOCAL` generic steps compile to a single `mapPartitions` to avoid Row/`Object[]` conversions between steps |
| B6 | Expression pushdown | Translate SelectValues, ConstantsAdd, simple Calculator and ValueMapper to Spark column expressions, so Catalyst can optimize. Fall back to generic when an unsupported function is used |
| B7 | Per-step run mode | `DISTRIBUTED` or `DRIVER_ONLY` override on the step (Hop's approach). Builds on `SparkTuningInjector` and the existing tuning popup menu |

**Type-fidelity rules to document and test** (from `StructTypeMapper`): Number to Double, BigNumber to `decimal(18,4)` unless length and precision are set, Date and Timestamp both to Timestamp (Date loses its "date only" meaning), Serializable and InetAddress to Binary. Parity checking (Pillar E) must classify these as expected differences.

## 8. Pillar C: Delta, Unity Catalog and Spark data source steps

### 8.1 Delta steps

| Step | Behavior |
|---|---|
| Delta Table Input | Read by three-part name or path; optional version or timestamp (time travel); column and filter pushdown |
| Delta Table Output | Append, overwrite, overwrite-by-condition (replaceWhere); schema evolution option; partition columns |
| Delta Table Merge | Key columns, matched action (update, delete, none), not-matched insert, optional not-matched-by-source delete or update. **Pre-flight dedupe of source on key** (a Delta `MERGE` fails when several source rows match one target row), with an option to fail instead of dedupe |
| Delta Maintenance | OPTIMIZE and VACUUM as a step or job entry (low priority) |

### 8.2 Spark data source steps (replace Parquet and ORC steps)

Because the big-data plugin is out (D3), Parquet and ORC steps no longer exist for Kettle. Spark reads and writes these formats natively, so add two Spark-only steps in our plugin, in the style of Hop's `SparkFileInput` and `SparkFileOutput`:

| Step | Behavior |
|---|---|
| Spark Data Source Input | Format (parquet, orc, avro, csv, json, text), path or table, options, schema (explicit or inferred and then fixed in the dialog), partition pruning |
| Spark Data Source Output | Format, path, save mode, partition columns, compression |

Delta Table Input and Output (8.1) share the same dialog base. These steps run only on the Spark engine. The consequences:
- The readiness analyzer marks them "Spark-only" (not runnable on the Kettle engine).
- The parity checker cannot run a transformation that contains them on the Kettle engine. v1 reports such transformations as "not comparable". A later version can swap them for CSV input and output steps over exported sample data.
- They use only Spark APIs, with no dependency on big-data code.

### 8.3 Notes on the lakehouse steps

- Implemented as `SparkOperation`s with `@SparkOperationMapping`, using the Delta Lake Spark library. On Databricks it is built into the runtime. On other clusters the Delta jar must be added to the bundle.
- Because Delta is open source, these steps also work on YARN or Kubernetes. That is a selling point: lakehouse on any Spark.
- **Catalog browsing in Spoon** (list catalogs, schemas, tables, and columns) uses the Databricks REST API. Route it through the daemon, so Spoon does not need direct workspace access or credentials.
- **Lineage.** `pentaho-metaverse` exists in the workspace. Record transformation to table lineage and optionally forward to Unity Catalog. Mark as stretch.
- Hop already ships comparable lake-table input, output, merge and maintenance transforms, so this is parity work and not a differentiator by itself.

### 8.4 AMQP on our own step (D4). Kinesis is deferred (D8)

Kinesis is **deferred**. Its native operation is removed from the build with the big-data dependencies (section 3.3), and the research done so far is kept in Appendix B. The rest of this section describes AMQP, and the pattern Kinesis will follow when it returns.

**What exists.** `KinesisSparkOperation` and `AmqpSparkOperation` read the step settings through `StepMetaProps` (name-based property lookup; the Kinesis code redefines property names locally because of class-loading problems with the plugin). `AmqpSparkOperation` still casts to `AmqpConsumerMeta` from the EE plugin and uses `AmqpClient`. Both build `DStream`s (`spark-streaming`, `spark-streaming-kinesis-asl`, and our own `AmqpSparkReceiver` on the RabbitMQ client).

**What to build.**

| Item | Design |
|---|---|
| Step definition | `Spark AMQP Input` (ID `SparkAmqpInput`) in the engine add-on (Kinesis later: `SparkKinesisInput`). Meta classes extend `BaseStreamStepMeta` (it is in `engine/` of PDI: `org.pentaho.di.trans.streaming.common`), so they get the standard streaming fields (duration, batch size, sub-transformation, result fields). Dialogs follow the MQTT step in `plugins/streaming/impls/mqtt` |
| AMQP settings | Host, port, virtual host, queue, exchange and routing keys, header filters (`matchAnyHeader`), TLS, credentials by Kettle encrypted fields or a secret reference, message data type |
| Operation | `SparkAmqpOperation`: the current code with the plugin meta imports replaced by our meta class. The RabbitMQ client becomes a direct dependency |
| Existing `.ktr` files | Old step IDs (`AmqpConsumer`, and `KinesisConsumer`) cannot load without their plugins. The readiness plugin gets a "convert streaming steps" action that rewrites AMQP nodes to the new ID and maps the known fields. Unknown fields are reported, not dropped. `KinesisConsumer` is reported as "not supported yet (deferred)" and left unchanged |
| Kettle engine | These steps are Spark-only (like 8.2). Not comparable in the parity checker |

**AMQP** stays DStream-based (our own `AmqpSparkReceiver` on the RabbitMQ client). No Spark source exists for it, so a Structured Streaming version needs a custom source and is deferred until a customer needs it on standard or serverless compute.

## 9. Pillar D: Spark readiness analyzer and migration assessor

### 9.1 What it reports
For each step, a classification with the reason:

| Class | Meaning |
|---|---|
| NATIVE | Has a `SparkOperation`; Catalyst-optimizable where SQL-based |
| PARALLEL | Generic wrapper, `ROW_LOCAL` or `KEYED`, runs on all partitions |
| SINGLE_PARTITION | Forced to `coalesce(1)`; reason shown |
| DRIVER_BOUND | Generic input on the driver (gap #2) |
| BLOCKED | Not runnable: for example local file paths unreachable from the cluster, error hop before B4, unavailable plugin, multiple outgoing non-target hops |

Additional transformation-level checks: local `file://` paths and Kettle variables that resolve to local paths, database hosts reachable from the cluster, repository sub-transformation references, JavaScript and Java steps (state shared across rows), steps with global side effects, and Databricks compute-mode compatibility (for example, "uses a step that needs RDD APIs").

### 9.2 Surfaces
- **Spoon canvas:** extend `SparkStepCategoryIconPainterExtensionPoint` (badge per class) and add a "Spark readiness" panel with reasons and suggested alternatives.
- **CLI batch mode** (like `spark-app-builder.sh`): scan a folder or repository, output JSON and HTML, with an overall score and effort estimate per transformation.
- This is the entry point for a "migrate to Databricks" conversation: it turns a customer's estate into a prioritized backlog.

### 9.3 Implementation
Reads `TransMeta` only. No cluster needed. Capability data comes from the registry in B1. Rules are pluggable (plugin steps can declare their own capability).

### 9.4 Packaging as a plugin (D2)

The readiness analyzer is its own licensed plugin, `spark-readiness-plugin`, separate from the engine add-on, so a customer can license and install it on designer machines and CI servers that never run Spark.

| Part | Content | Depends on |
|---|---|---|
| `spark-step-capabilities` (small shared jar) | The capability annotation and registry from B1: step ID to class (`ROW_LOCAL`, `KEYED`, `GLOBAL_ORDER`, `INPUT`, `SIDE_EFFECT`), native-operation list, Spark-only flags | PDI core only |
| `spark-readiness-plugin` | Analyzer rules, report model (JSON and HTML), Spoon UI (canvas badges, readiness panel, menu action), CLI entry point for batch scans | `spark-step-capabilities`, PDI engine and UI. **No Spark, no Hadoop** |
| Engine add-on (`spark-execution-plugin`, existing `assemblies/plugin-assembly`) | Engine, native operations, run configuration | `spark-step-capabilities` |

Rules for this split:
- The engine reads the same capability registry that the analyzer reads, so the report never disagrees with runtime behavior. A test must assert that every step the analyzer calls NATIVE has a registered `SparkOperationFactory`, and the reverse.
- The plugin does not call the cluster. It works from `TransMeta` only (9.3).
- Packaging follows the existing pattern: a plugin folder under `plugins/`, loaded through the Kettle plugin registry (no OSGi after the Karaf removal). Use `assemblies/plugin-assembly` as the model.
- Entitlement: the plugin checks for the `spark-readiness` license feature at startup of its UI and CLI (section 15.2). Without it, the plugin shows a one-line message and does nothing else.

## 10. Pillar E: Parity checker

**Problem.** Customers will not migrate production ETL on faith. Differences come from type mapping, null handling, sort and group semantics, floating point, and time zones.

**Approach.**
1. Clone the `TransMeta`. Replace terminal output steps with capture sinks. Limit inputs to a sample (row limit, or a user-supplied test dataset).
2. Run on the Kettle engine locally. Run the same clone through the Spark engine (local master by default, optionally a real cluster).
3. Compare per sink:
   - Row-multiset comparison by default; ordered comparison only if the transformation ends in a sort.
   - Type-aware rules: numeric tolerance, BigNumber scale, timestamp precision and zone, null vs empty string (configurable), trailing whitespace.
   - Known expected differences (section 7, type-fidelity rules) are reported as warnings, not failures.
4. Report: pass or fail per sink, first N differing rows, and a root-cause hint (for example, "Date mapped to Timestamp").

**Scope for v1:** terminal sinks only. Step-level differential comparison (using the engine's `DataEvent`s) is a later enhancement.

**Limits to state up front:** transformations with side effects (database writes, REST calls) must run against test targets; sampling cannot prove equivalence on all data.

## 11. Pillar F: Data-quality expectations

A new step ("Expectations") that mirrors the Lakeflow concept but runs on any engine:

- Rules: name plus SQL boolean expression, evaluated as Spark column expressions on Spark and as Kettle expressions on the Kettle engine (a restricted shared subset).
- Actions per rule: **warn** (keep and count), **drop**, **quarantine** (route to a target stream, using error-hop machinery from B4), **fail** (abort with message).
- Metrics: pass and fail counts per rule, published through the existing metrics channel and optionally written to a Delta table.
- The restricted subset (no custom functions or service calls) matches Lakeflow's own constraint, which keeps behavior identical on both engines.
- Depends on B4 (error and side-output plumbing). Schedule after v1.

## 12. Phased roadmap

| Phase | Content | Exit criteria |
|---|---|---|
| 0: Spikes (2 to 3 weeks) | S1 to S5 (section 13) | Written findings; go or no-go on each |
| 1: Foundation | `SparkLaunchStrategy` extraction; B1 capability registry as `spark-step-capabilities`; **big-data decoupling (section 3.3)**; B2 distributed inputs (CSV, JSON, DataGrid, RowGenerator); B4 error hops; license payload v3 and `requireFeature` (15.2), executor and driver roles (15.3) | Existing YARN and K8s tests pass with the big-data artifacts removed from the poms; a 10 GB CSV run does not load rows on the driver; error-hop transformation passes; a license without the feature refuses to load the add-on |
| 2: Databricks v1 and readiness plugin | Pillar A (dedicated classic compute); Delta Input and Output; Spark data source steps;  **`spark-readiness-plugin` v1 (Spoon and CLI)** | Reference transformation runs end to end on a Databricks job cluster with status, metrics, logs and cancel working in Spoon; readiness plugin installs on a machine without Spark and scans a folder of `.ktr` files |
| 3: Trust | AMQP own step (8.4);  Parity checker; readiness plugin batch assessor and effort estimate; Delta Merge; B3, B5 | Parity suite (section 14) green on a corpus of at least 50 transformations |
| 4: Differentiate | Expectations step; B6 pushdown; lineage; Spark Connect and standard-mode evaluation (S2 results) | Decision record on standard mode |
| Future | Kinesis (Appendix B); EMR validation and EMR Serverless launch strategy (6.6); `.kjb` to Databricks Workflow mapping; Iceberg; serverless | Out of scope here |

## 13. Spikes

| ID | Question | Method | Decides |
|---|---|---|---|
| S1 | Does the existing driver app (Kettle environment init through `SystemManager`, plugin folders, websocket callback) run as a JAR task on a dedicated classic job cluster? What are library size and count limits? | Manual submit of the current bundle to a sandbox workspace | Feasibility of Phase 2 |
| S2 | What is the minimum change to run on standard access mode? Count uses of `JavaSparkContext`, `AccumulatorV2`, `spark.jars` and native-library requirements; prototype a metrics path using only public APIs | Code audit plus prototype | Option B vs A |
| S3 | Does `Dataset.mapPartitions` with a Java `MapPartitionsFunction` that loads Kettle classes work on standard compute (Runtime 15.4+)? Is JAR allowlisting workable? | Small test JAR | Option B viability |
| S4 | Can events and metrics flow without an inbound path from the cluster to the daemon (volume or Delta table based)? | Prototype | Locked-down networks |
| S6 | **Answered by code reading (confirm by test):** yes, executors initialize the Kettle environment. `SerializableStepMeta.readObject` calls `SystemManager.getInstance().initializeOnce()`, which calls `KettleEnvironment.init(...)`, which calls `LicenseEnforcement.requireLicensed()` and counts the process. Remaining question: confirm on a local multi-executor run with a licensed build and a folder-counted limit | Local cluster test | Section 15.3 |
| S7 | **Parked** with Kinesis (Appendix B) | | |
| S8 | **Optional**: validate the daemon on EMR on EC2 (YARN) with Spark 4.0.1 (Appendix B and 6.6) | Run on a small EMR cluster | EMR as a launch option |
| S5 | Jobs API details: run states, error fields, cancel semantics, task libraries from volumes, cluster policy handling | Read API reference, prototype `DatabricksAppHandle` | Section 6.2 mapping |

## 14. Test strategy

- **Unit:** capability registry, readiness classification, state mapping in `DatabricksAppHandle` (using a mocked REST client), type-mapper edge cases.
- **Integration (local Spark):** each native and generic path on `local[*]`; B2 to B4 behavior; Delta steps against a local Delta table.
- **Databricks end to end:** a sandbox workspace and a service principal, run on a schedule (not on every PR). Cover submit, cancel, failure surfacing, and artifact cache.
- **Parity corpus:** at least 50 representative transformations (inputs, joins, group, lookup, JDBC, error hops) with expected outputs checked into the repo. The parity checker runs on this corpus in CI.
- **Performance:** benchmarks for B1 and B2 before and after (rows per second, driver memory), using a large CSV and a join-heavy case.
- **Regression:** existing YARN, K8s and daemon test suites unchanged.

## 15. Security, licensing and compliance

### 15.1 Security
- Daemon-side credentials only; OAuth M2M preferred; secrets never in `.ktr`, logs or Spoon.
- Bundles are uploaded to a path controlled by the administrator; the service principal is limited to it.
- The websocket channel keeps current TLS and OAuth requirements. The Databricks path does not weaken them.
- The Databricks Jobs API calls carry the acting principal in run tags for audit; map `ActingPrincipal` from the execution request.

### 15.2 Licensing the add-ons (D1)

What PDI does today (from `license/` and `docs/licensing/` in `pentaho-kettle-10.1`):
- `KettleEnvironment.init()` calls `LicenseEnforcement.requireLicensed()`. Every PDI JVM that initializes the Kettle environment checks its activation offline at startup.
- A license key carries license ID, customer, **edition** (a string), term and an optional instance limit. The payload is versioned (version 1 without a limit, version 2 with one), and older builds refuse versions they do not know.
- An activation is bound to a machine fingerprint, or is unbound for containers. The key can come from the `helix.license.key` system property or the `HELIX_LICENSE` environment variable.
- Instance limits count "PDI processes at once" in a shared folder (tier 2) or are declared only (tier 1). Tier 3 (license server) is a design only.

Facts found in this review that affect the design:
- The check runs in **every** JVM that initializes the Kettle environment. On Spark that includes **each executor**: `SerializableStepMeta.readObject` calls `SystemManager.initializeOnce()` (section 13, S6). Today an executor without a license key in its environment fails to deserialize the step.
- An activation is bound to a machine fingerprint, or is unbound (for containers). Cluster nodes are ephemeral, so only an unbound activation can work there.
- The key is read from the `helix.license.key` property or the `HELIX_LICENSE` variable, then from the license file. Neither is set on executors unless the daemon passes it.

#### Alignment with the entitlement work in CWDI-133 (D6)

While preparing the Jira work I found that the team already has an epic for this: **CWDI-133 "Extensible license entitlements for core products and plugins"** (stories CWDI-134 to CWDI-142, design in `pdi-license-portal/docs/specs/entitlements/`). Its design differs from the "payload version 3 with extension blocks" that this document proposed earlier, and **CWDI-133 takes precedence**. In particular, version 3 already exists in the runtime (trial licenses), so a new "v3" here would collide. This document therefore adopts the CWDI-133 model:

| CWDI-133 element | How this design uses it |
|---|---|
| Payload v4 with a signed list of grants (`EntitlementId`, `effectiveAt`, `expiresAt`), exactly one `pdi.core` grant | Each add-on is one grant. Separate terms per add-on come for free |
| ID pattern `[a-z][a-z0-9]*(\.[a-z][a-z0-9-]*)+`, permanent IDs, no wildcards | Five IDs: `plugin.spark-engine`, `plugin.spark-readiness`, `plugin.databricks`, `plugin.delta`, `plugin.spark-streaming` (all match the pattern). The five names were confirmed by the team |
| Runtime API `inspectEntitlement(id)` and `requireEntitlement(id)`; check before side effects, once per execution | Each add-on calls `requireEntitlement` at its entry point (table below). No per-row checks |
| Core must be active; plugin end is capped by core | Same rule for Spark add-ons |
| "Check remote and partitioned workers on their own machine" | Executors verify on their own JVM (15.3 roles) |
| Portal catalog, approvals, amendments, customer view, trial selection (CWDI-137 to CWDI-139) | Spark add-ons are registered in the catalog (CWDI-166 already registered seven Crosswalk plugins; this adds five) and are trial-eligible if the product owner agrees |
| Out of phase one: quotas, floating seats, metering, license server | **The Spark application limit is a quota**, so it is outside CWDI-133 phase one and needs an explicit decision (below) |

**What this design needs from CWDI-133**

1. **A Spark application limit policy.** CWDI-133 says the v4 contract is not frozen ("freeze version, encoding and API names with golden-vector tests" is still an open gate). Ask CWDI-134 and CWDI-135 to include an optional policy next to the instance policy: maximum concurrent Spark applications, counting mode (declared or daemon-counted), soft flag. If v4 is frozen first, the policy needs a later payload version. Either way the Spark limit stays separate from the process limit, as decided (D7).
2. **Execution roles in the runtime** (`PROCESS`, `SPARK_DRIVER`, `SPARK_EXECUTOR`, 15.3). CWDI-133 says no extra process slot per plugin and that process limits are a core concern. The roles are a core-runtime change that belongs next to that work.
3. **Unbound activations for cluster nodes** and the delivery of the activation to drivers and executors (15.3 point 5). CWDI-133 covers machine-bound activations; confirm how its revision memory ("highest accepted revision per machine") behaves on ephemeral nodes.
4. **Pilot plugin.** CWDI-140 still waits for a product owner to choose the first licensed plugin. The Spark readiness plugin is a good candidate: it runs on designer machines and CI, has two clear execution entry points (Spoon action and CLI), needs no cluster, and has no already-bundled functionality that would be paywalled.

**Entitlement checks per component**

| Component | Entitlement | On failure |
|---|---|---|
| Engine add-on in Spoon (run configuration, steps) | `plugin.spark-engine`, at plugin load and when a run starts | Run configuration type shows as unlicensed; message names the feature |
| Daemon | `plugin.spark-engine` at startup, plus the Spark limit (15.3) | Refuses to start, or refuses new runs |
| Spark driver | `plugin.spark-engine` (role: driver, 15.3) | Run fails before any step, with the license message |
| Spark executors | Signature, term and `plugin.spark-engine` on their own JVM (role: executor, 15.3) | Task fails with the license message |
| Readiness plugin | `plugin.spark-readiness` (UI actions and CLI) | One-line message, no analysis |
| Databricks run configuration | `plugin.databricks` in addition to `plugin.spark-engine` | Same |
| Delta steps | `plugin.delta` in addition to `plugin.spark-engine` | Step reports "not licensed" before opening any connection |
| AMQP step (and Kinesis when it returns) | `plugin.spark-streaming` in addition to `plugin.spark-engine` | Same |

CWDI-133's rule "an execution admitted before expiry may finish" applies to a Spark application: a running application is not killed at plugin expiry, and the next run is refused. A long-running streaming application therefore keeps running past expiry until it stops (state this in the guides).

Before the CWDI-133 contract is frozen, treat everything in this subsection as a proposal to that team, not as an agreement.


### 15.3 Counting Spark jobs against an instance limit (D7, decided: option B)

The question: what counts as "one PDI process" when a transformation runs on Spark? Today's rule counts every JVM that initializes the Kettle environment, so a job with 1 driver and 100 executors would be 101 processes, and the executors would also each look for a shared slot folder that does not exist on a cluster.

**Options**

| Option | What is counted | Enforcement point | For | Against |
|---|---|---|---|---|
| A. Every JVM (today's rule) | Driver and each executor | Each JVM, shared folder | No change to the licensing code | Makes a 300-instance license worth about 3 Spark jobs. Executors scale up and down by themselves (dynamic allocation), so the count is unpredictable. Needs a shared folder on every node. Customers will reject it |
| B. One Spark application = one instance, counted by the daemon | Concurrent applications started through the daemon | Daemon (it already tracks every run in `SessionTracker`/`RequestData`) | Matches how customers think ("3 jobs at once"). No new service to deploy: the daemon already exists. Predictable. Works offline | Only runs started through the daemon are counted. A customer can run the driver by hand with `run-engine.sh` or `spark-submit` and a copied activation. Needs the daemon to be licensed and tamper-resistant |
| C. One application = one instance, counted by the driver in a shared location | Concurrent drivers | Driver, using a slot folder on a shared volume or object store | Also covers hand-started drivers | Needs a writable shared location reachable from all clusters (a Unity Catalog volume or an object-store path). Slot cleanup after a crashed driver is hard on object stores. More moving parts than B |
| D. Capacity metering | Executor cores or core-hours | Daemon writes a local usage log; customer reports it periodically | Fits cloud pricing. Does not penalize many small jobs | A different commercial model. Offline-only reporting is auditable, not enforced. Needs finance and legal agreement |

**Decision: B, with role-based checks so that executors do not count.** C and D stay as later options if a customer needs them.

1. **Roles.** `LicenseEnforcement.requireLicensed(Role)` gets a role argument:
   - `PROCESS` (default, today's behavior: verify and take a slot).
   - `SPARK_DRIVER`: verify signature, expiry and the `spark-engine` feature; **do not take a slot**.
   - `SPARK_EXECUTOR`: verify signature and expiry; do not take a slot; log once per JVM at basic level.
   `SystemManager` selects the role. The driver and executor are told apart by whether the JVM is the driver (`SparkContext` is the driver's) or an executor.
2. **Daemon counting.** The daemon reads the Spark application limit policy from the license it holds (15.2, item 1). At submit it counts running requests (the data it already keeps) and refuses a new run at the limit, or logs an error when the limit is soft. Optionally it queues the request for a configurable wait (the existing `HELIX_LICENSE_WAIT` pattern for Kitchen is the model).
3. **Streaming runs hold a slot for their whole life.** A long-running streaming application counts as one instance until it stops.
4. **One application, many transformations.** Sub-transformations, Mapping and TransExecutor steps inside one application are not counted separately.
5. **License delivery to the driver and executors.** The daemon holds an unbound activation and passes it to the application, not through the run configuration. Options:
   - `spark.executorEnv.HELIX_LICENSE` and the driver equivalent. Spark shows configuration in its UI and event logs, so the redaction setting `spark.redaction.regex` must also match the name (the default pattern covers words like secret, password and token, not `HELIX`). Verify this behavior in the Spark version used.
   - A file in the app bundle under `DI_HOME`, which `LicenseStore` also reads. This puts the activation into the artifact storage, so access control on that storage matters.
   - On Databricks, a secret scope reference in the environment variable (`{{secrets/scope/key}}`), so the value never appears in job definitions.
   On Databricks standard compute with Runtime 19 and above, `spark.executorEnv.*` is restricted (section 4.1); this is another reason dedicated mode comes first.
6. **Hand-started drivers (the bypass in B).** Accept this as deterrence, the same level as tier 2 today: it needs a copied unbound activation and deliberate work. The license log line names the role and the daemon request ID when there is one, so an audit can see runs that have none.
7. **Unbound activations are copyable.** That is also true for containers today. The instance limit and the audit trail are the control, not the activation file.

**Decided:** option B; the Spark limit is separate from the PDI process limit, so Spoon and Carte use does not consume Spark slots.

**Defaults proposed for the remaining details (change in review if wrong):**
- Over the limit: the daemon **refuses** the new run with a message naming the limit and the running requests. The issuer can set the soft flag (log an error and run) per license, as for process limits.
- Optional wait: the daemon queues a refused run for a configurable time (default 0, meaning no wait), like `HELIX_LICENSE_WAIT` for Kitchen.
- The daemon is not counted as a PDI process (it does not initialize the Kettle environment). It requires the `spark-engine` feature at startup.
- A run restarted by the daemon after a failure keeps the same slot; a cancelled or finished run frees it at once.

**Implementation tasks created by this decision:**
1. `kettle-license` (with CWDI-133): `Role` enum, `requireLicensed(Role)`, the Spark limit policy, `license status` output.
2. `kettle-license-issuer` and portal (with CWDI-136 and CWDI-137): issue and display the Spark limit, register the five `plugin.*` IDs in the catalog.
3. `pdi-engine-spark` (`SystemManager`): choose the role from whether the JVM is the Spark driver or an executor.
4. Daemon: read the limit, count running requests from `SessionTracker`, refuse or queue, free the slot on finish, cancel or failure, show the count in the requests REST API and UI.
5. Tests: a local cluster with several executors and a limit of 1 (second run refused, executors never take a slot), a crash that must free the slot, and a soft-limit run.

Compliance notes:
- Delta Lake is Apache 2.0. Databricks client libraries must be reviewed against the project's third-party policy (`.ort.yml` is present in the repo root).
- Removing the Pentaho big-data plugin and shims (D3) also removes their third-party licenses from the bundle. Spark's own Hadoop client libraries remain and stay covered by the existing notices.

## 16. Risks

| Risk | Impact | Mitigation |
|---|---|---|
| Bundle too large, or Kettle environment init fails on Databricks (plugin folders, `DI_HOME`, metastore paths set in `SystemManager`) | Phase 2 blocked | S1 first; fallback is a slimmer bundle |
| Customers require standard access mode or serverless | Limits market | S2 and S3; plan B as Phase 4 |
| Runtime 19+ restricts `spark.jars` and related settings | Breaks dedicated mode on newer runtimes if they apply there | Pin tested runtimes in docs; verify per runtime in CI |
| Databricks API changes | Maintenance | Isolate in one client class; contract tests |
| Parity checker gives false confidence on sampled data | Trust damage | State limits in the report; encourage production-shadow runs |
| License check fails on ephemeral cluster nodes, or counts every executor | Runs blocked or customers over-charged | Roles and daemon counting (15.3); decision D7 before Phase 2 |
| Callback network not reachable | Feature unusable for some customers | Document requirements; S4 fallback |
| Expression pushdown (B6) diverges from Kettle semantics | Wrong results | Parity corpus must cover every pushed-down function |

## 17. Open questions for the team

1. Which Databricks cloud (AWS, Azure, GCP) is the first target?
2. Is dedicated access mode acceptable for the first Databricks customers?
3. Job counting is decided (D7, section 15.3); only the proposed defaults there need a review.
4. Who owns the Spoon UI work (run configuration dialog, readiness panel), the daemon work, and the license module changes (`kettle-license`, `kettle-license-issuer`, portal)?
5. Should Delta and Iceberg both be in scope for Phase 2, or Delta only?
6. **Overlap with CWDI-145** (`parquet-plugin` on DuckDB covers Parquet, Delta and Iceberg on the Kettle engine; `data-quality-plugin` covers quality rules). Should the Spark steps reuse the same step IDs, field names and dialogs so one `.ktr` runs on both engines? That would remove the "Spark-only, not comparable" limit and make parity checking possible for lakehouse transformations. It also shapes the expectations step (section 11).
7. **CWDI-133 coordination:** can the Spark limit policy and execution roles (15.2, 15.3) enter the v4 contract before it is frozen? Is the readiness plugin acceptable as the pilot plugin for CWDI-140?

Parked with Kinesis (Appendix B): EMR flavor and release, exactly-once need, downstream sinks, legal review of the Amazon Software License and the AWS connector.

Resolved: the readiness analyzer ships as a licensed plugin (D2). No Hadoop or big-data plugins (D3). Everything is licensed (D1). AMQP is rebuilt on our own step (D4). The Hive Warehouse Connector is dropped (D5). Licensing follows CWDI-133 with five `plugin.*` entitlement IDs (D6). The Spark limit is separate (D7). Kinesis is deferred (D8).

## Appendix A: Code reference map

| Topic | Location |
|---|---|
| Native step registration | `pdi-spark-app/pdi-spark-engine-operations/.../ops/*SparkOperation.java` (`@SparkOperationMapping`) |
| Step resolution and fallback | `.../impl/resolvers/PluginRegistryResolver.java` |
| Generic wrapper | `.../ops/GenericSparkOperation.java`, `pdi-engine-spark/.../spi/KettleStepFunction.java` |
| Coalesce and native lists | `core/.../util/SparkStepsCategory.java` |
| Type mapping | `pdi-engine-spark/.../util/StructTypeMapper.java` |
| Execution plan | `pdi-engine-spark/.../impl/execution/ExecutionPlan.java`, `TaskObservable.java` |
| Launch | `daemon/.../spark/SparkRunner.java`, `SparkConfigGenerator.java`, `RequestServerEndpoint.java` |
| Resource managers | `daemon/.../resourcemanager/**` |
| Driver bootstrap | `pdi-spark-app/pdi-spark-driver/.../SparkContextDriver.java`, `SparkWebSocketMain.java` |
| Run configuration | `core/.../configuration/impl/SparkRunConfiguration*.java` |
| Kettle engine API | `pentaho-kettle-10.1/engine-ext/api/.../org/pentaho/di/engine/api/**` |
| Hop native Spark engine | `hop/plugins/engines/spark/src/main/java/org/apache/hop/spark/**` |
| Licensing | `pentaho-kettle-10.1/license/src/main/java/org/pentaho/di/license/` (`LicenseEnforcement`, `LicensePayload`), `docs/licensing/`, call site in `engine/.../KettleEnvironment.java` |
| Big-data coupling (D3) | `pdi-spark-app/pdi-spark-engine-operations/pom.xml`, `pdi-spark-app/pdi-spark-hbase/`, `daemon/assemblies/pdi-websocket-daemon-assembly/pom.xml`, `SystemManager` (HadoopFile aliases), `AppBuilderContext` (shim globs) |
| Hop Beam engine | `hop/plugins/engines/beam/src/main/java/org/apache/hop/beam/**` |

## Appendix B: Parked: Kinesis design (D8)

Kinesis is deferred. This section keeps the research so it can be resumed. Customers who use Kinesis run on Amazon EMR and need continuous streaming (stated by the team before the deferral).

**Plan when resumed: two stages.** Customers run Kinesis on EMR and need continuous streaming. The step has a "source implementation" setting (automatic, DStream, Structured Streaming) so the same transformation can move from stage 1 to stage 2.

| Stage | Mechanism | Where it runs | Notes |
|---|---|---|---|
| 1 (Phase 2) | `KinesisInputDStream` from `spark-streaming-kinesis-asl_2.13` (the existing implementation, re-homed onto our step) | YARN, Kubernetes and Databricks dedicated compute (anywhere the RDD and `SparkContext` APIs exist) | Continuous. The Spark documentation still describes this integration and the artifact is still published (4.1.2 and 4.2 previews on Maven Central). Receiver-based, KCL checkpoints in DynamoDB. This is the production path for the EMR customers first |
| 2 (Phase 3) | Structured Streaming with the AWS `spark-sql-kinesis-connector` (`format("aws-kinesis")`, consumer types `GetRecords` and `SubscribeToShard` for enhanced fan-out). EMR 7.1.0 and later include it in the image. On Databricks use the built-in `kinesis` source instead (`Trigger.AvailableNow` supported there) | EMR (YARN, EKS, Serverless), Databricks, any Spark | Continuous with `ProcessingTime` triggers. The connector's README says it was tested with Spark 3.2 and above, and builds `_2.13` artifacts. Compatibility with Spark 4.0.1 is not verified (spike S7) |

Why two stages: DStream works today in our engine and is the lowest risk for the EMR customers, but it is a legacy API and cannot run where RDD APIs are blocked. The Structured Streaming source is the long-term path and the one that works on Databricks standard and EMR Serverless.

Design consequences:
- **Engine change for stage 2 is larger with continuous streaming.** `BaseSparkStreamingOperation` is built on `JavaStreamingContext`. A Structured Streaming operation emits an unbounded `Dataset<Row>` that the rest of the plan consumes. Row-local generic steps (`mapPartitions`) work on streaming Datasets. Stateful native operations (Sort, Group By, Unique, Merge Join, Stream Lookup) need streaming-aware variants (windows and watermarks) or must be rejected for streaming transformations. The readiness analyzer must flag them. A transformation sink also needs a checkpoint location, which belongs in the run configuration (S3 or a volume).
- **Delivery semantics.** Stage 1 is at-least-once (KCL checkpoints). Stage 2 semantics depend on the connector and the sink. Document both, and recommend an idempotent sink (the Delta Merge step, 8.1, or a keyed upsert) for exactly-once effect. I did not verify the connector's delivery guarantees.
- **AWS permissions.** The step documentation lists them: for the DStream path Kinesis, DynamoDB (lease table named after the application name) and CloudWatch; for the connector path the Kinesis actions in its README (with the extra consumer actions for enhanced fan-out). Credentials come from the instance profile, default provider chain or an assumed role, never from step fields.
- **Licensing slot.** A continuous application holds its instance slot for as long as it runs (15.3, point 3). Tell customers: one always-on Kinesis consumer is one instance.
- **Licensing of the Kinesis library.** The Spark documentation states that `spark-streaming-kinesis-asl` brings in code under the Amazon Software License (ASL). We already ship it today, but a licensed commercial add-on needs legal review of the ASL terms for redistribution (parked question). The AWS connector's license also needs checking before bundling.
- **KCL version.** The DStream module relies on the Kinesis Client Library. I did not confirm the support status of its version; check it before the stage 1 release.
- **Checkpoint safety on upgrade.** A transformation change can invalidate a Structured Streaming checkpoint. Record the transformation version in the checkpoint path, and have the run configuration warn before reuse.


### Parked platform notes: Amazon EMR

EMR notes moved here from section 6.6 so they stay with the Kinesis context. See section 6.6 for the general EMR launch options.

- Spike S7 (parked): does the AWS `aws-kinesis` connector work on Spark 4.0.1 and Scala 2.13, and can a streaming source feed the existing plan?
- Spike S8 (parked, but useful for any EMR customer): does the daemon launch the Spark 4.0.1 application on EMR on EC2 (YARN)?
- Parked questions: EMR flavor and release; exactly-once need; downstream sinks; legal review of the Amazon Software License notice for `spark-streaming-kinesis-asl` and the AWS connector's license.
