# Delivery plan: how to start, MVP and stretch

Status: draft for the team. Jira project CWDI, board "CWDI board". Dashboard: "Kettle on Spark and Databricks" (Jira dashboard)

## 1. Assumptions (change these first)

| Assumption | Value | Why it matters |
|---|---|---|
| Sprint length | 2 weeks | Not set in Jira yet. The sprints are created undated: set dates when each sprint starts |
| Velocity | about 30 story points per sprint | A guess. Nobody has measured this team. Re-plan after sprint 2 with the real number |
| Team | One team, Team XCaliber, does all the work. Jira has no team of that name yet (the only Jira team is `crosswalk-devs`), so every item carries the label `team-xcaliber` for now. The plan needs these skills inside the one team: engine and daemon (Java, Spark), Spoon UI, license runtime and portal, and someone with Databricks access | With one team the sprints run in sequence and cannot be parallelized, which is why the MVP is 8 sprints. If a skill is missing, the sprints that use it slip |
| Story points | Rough estimates by the author | Treat as relative sizes, not commitments |

At 30 points per sprint, the MVP (210 points) takes 8 sprints (about 16 weeks). The stretch scope (157 points) is another 5 to 6 sprints.

## 2. What the MVP is

**A licensed customer can take an existing PDI transformation, see what will happen on Spark, run it on a Databricks job cluster from Spoon with correct results, status, logs and cancel, and read and write Delta tables.**

The MVP is the smallest set that makes the feature sellable and honest:

| Capability | Why it is in the MVP |
|---|---|
| PDI-only engine (no big-data plugins, no HBase, Hive Warehouse Connector) | Decision D3 and D5. Customers cannot install what PDI does not ship |
| Capability registry and distributed inputs | Without them large files hit the driver and 72 steps run on one partition: "runs on Spark" would be misleading |
| Databricks launch (dedicated classic compute) | The headline feature |
| Delta input and output, Spark data source steps | Replaces the removed Parquet and ORC steps and gives a lakehouse target |
| Readiness plugin (analyzer, checks, Spoon UI, CLI) | Tells the user what will not work before they try. The first thing a customer sees |
| Licensing: entitlement IDs, executor and driver roles, activation delivery, daemon counting, entitlement checks | Decision D1. Everything is licensed |
| Databricks end-to-end test, benchmarks, user documentation | Evidence and supportability |

**Not in the MVP (stretch):** error hops, parity checker, Delta merge, Unity Catalog browsing, AMQP, batched JDBC writers, step fusion, expression pushdown, expectations step, effort report, per-step run mode, lineage, Delta maintenance, and the standard-access-mode spikes. The MVP readiness report flags transformations with error hops as blocked, so users are told rather than surprised.

**MVP boundary calls**
- Error hops (CWDI-283, 8 points) stay stretch. Decided on 2026-12-17: not needed for the first customers yet. The readiness report flags them as blocked.
- Delta merge (CWDI-302, 8 points) stays stretch. Decided on 2026-12-17.
- Daemon counting and the Spark limit in the issuer (CWDI-272, CWDI-270) are MVP because the counting rule is decided. If the CWDI-133 contract is not ready, ship with the limit declared and not counted, and slip these two.

## 3. How to start (first two weeks)

### Before sprint 1 starts (decisions and access)

| # | Need | Owner to find | Blocks |
|---|---|---|---|
| 1 | Databricks access for the assistant and the team. A workspace exists on AWS (found from a local CLI profile on 2026-12-17). Still needed: a dedicated-mode job cluster or cluster policy, a Unity Catalog volume, a service principal, and a place the cluster can reach the daemon (see section 3a) | Team XCaliber, with whoever administers the workspace | CWDI-261 (S1), CWDI-265 (S5), all of sprint 4 |
| 2 | A licensed local PDI build and a folder-counted test license | Licensing owner | CWDI-266 (S6) |
| 3 | Agreement with the CWDI-133 owners that the Spark limit policy is discussed now | Licensing owner | CWDI-267, and later CWDI-270 and CWDI-272 |
| 4 | Names for the sprint owners, and a sprint start date | Team lead | Everything |
| 5 | Answers to the open questions in the design (first Databricks cloud, dedicated mode acceptable, Delta only or Delta plus Iceberg) | Product owner | CWDI-261, sprint 5 scope |

### 3a. What the Databricks spikes need from the environment

| Need | Detail |
|---|---|
| Workspace | URL and cloud (AWS), Unity Catalog on or off, the Databricks Runtime version to test on (a recent LTS with Spark 4 if available) |
| Compute | A job cluster definition or policy in **dedicated** access mode (single user). Standard mode and serverless are out of the MVP |
| Storage | A Unity Catalog catalog, schema and volume the test may write to |
| Identity | A service principal with rights to submit and cancel runs and write to that volume. OAuth machine-to-machine is preferred over a personal token |
| Daemon reachability | The driver on the cluster connects back to the daemon over websocket. A daemon on a laptop is not reachable from Databricks. Use a small VM in the same cloud and network, or a tunnel for the first spike. Decide before CWDI-261 |
| Secrets | Credentials go in environment variables or the local CLI profile, never in chat, Jira, Confluence or the repository |

### Sprint 1, in order

1. **Day 1 to 2:** CWDI-266 (S6, local executor license test). It needs no cloud and settles the licensing rule early.
2. **Day 1 to 5:** CWDI-261 (S1, run the driver bundle on a Databricks dedicated cluster). This is the biggest risk. If it fails, stop and re-plan before sprint 2.
3. **Day 2 to 4:** CWDI-265 (S5, Jobs API details), because the Databricks launch stories use its state table.
4. **In parallel:** the removals (CWDI-275 to CWDI-278). They need no cloud and shrink the bundle, which helps S1. Do HBase first (CWDI-275).
5. **Day 3:** CWDI-267 (propose the Spark limit policy) and CWDI-269 (register the entitlement IDs). They are short and unblock others.
6. **End of sprint 1:** a go or no-go review for the Databricks path and the license counting rule. Write the results in the spike tickets and update the design document.

### Go or no-go gates

| Gate | When | Pass | If it fails |
|---|---|---|---|
| S1: bundle runs on a dedicated cluster | End of sprint 1 | Driver starts, connects back, runs a transformation | Fix classpath or bundle size first. If it cannot work, redesign the driver packaging before any Databricks story |
| S6: executors run the license check | End of sprint 1 | Confirmed by test | Adjust the executor role design (CWDI-268) |
| S5: Jobs API state table | Sprint 1 | Table confirmed | Fix the state map in CWDI-291 |
| CWDI-133 policy answer | Before sprint 7 | Agreed or a later-version plan | Ship the limit as declared, slip CWDI-270 and CWDI-272 |
| Mid-MVP checkpoint | End of sprint 4 | A real run reaches Databricks and reports status | Re-plan sprints 5 to 8 with measured velocity |

## 4. Sprints

The sprint names in Jira start with "Spark MVP n" or "Spark Stretch n". Items are in order of dependency inside each sprint. Dependencies between sprints: the capability registry (CWDI-281) comes before the readiness analyzer (CWDI-307); the launch strategy extraction (CWDI-290) comes before the Databricks strategy (CWDI-292); the Databricks path (sprint 4) comes before the Delta steps are run there (sprint 5); roles (CWDI-268) come before daemon counting (CWDI-272).

| Sprint | Jira id | Goal | Points |
|---|---|---|---|
| MVP 1 | 71 | Prove the riskiest assumptions and start the clean-up. | 28 |
| MVP 2 | 72 | PDI-only engine, capability registry, launch seam, executor licensing. | 30 |
| MVP 3 | 73 | Large inputs run distributed. Databricks launch core. | 28 |
| MVP 4 | 74 | A run reaches a Databricks cluster from Spoon. | 27 |
| MVP 5 | 75 | Delta and Spark data source steps. | 29 |
| MVP 6 | 76 | Readiness plugin: analyzer, checks, Spoon UI. | 27 |
| MVP 7 | 77 | Readiness CLI. Licensing enforced end to end. Benchmarks. | 31 |
| MVP 8 | 78 | End-to-end proof, documentation, release candidate, buffer. | 10 |
| Stretch 1 | 79 | Error hops and parity core. | 32 |
| Stretch 2 | 80 | Parity corpus, Delta merge. | 29 |
| Stretch 3 | 81 | AMQP and batched writers. | 29 |
| Stretch 4 | 82 | Unity Catalog, step fusion, standard-mode decision. | 28 |
| Stretch backlog | none | Not scheduled | 39 |

MVP total: 210 points in 8 sprints. Stretch total: 157 points: 118 in four stretch sprints and 39 not scheduled.

## 5. Sprint detail

### MVP 1: Prove the riskiest assumptions and start the clean-up. (28 points)

| Key | Item | Points |
|---|---|---|
| CWDI-261 | S1: run the current driver bundle as a JAR task on a Databricks dedicated job cluster | 5 |
| CWDI-265 | S5: Databricks Jobs API details | 3 |
| CWDI-266 | S6: confirm that Spark executors run the license check (local multi-executor test) | 2 |
| CWDI-267 | Propose the Spark application limit policy for the v4 entitlement contract (with CWDI-134 and CWDI-135) | 3 |
| CWDI-269 | Register plugin.spark-engine, plugin.spark-readiness, plugin.databricks, plugin.delta, plugin.spark-streaming in the portal catalog | 2 |
| CWDI-275 | Remove the HBase module and the daemon assembly HBase client | 3 |
| CWDI-276 | Remove the Parquet, ORC and Kafka native operations and the big-data and shim dependencies | 5 |
| CWDI-277 | Remove the Kinesis native operation and the EE AMQP dependency (AMQP returns in the AMQP epic) | 3 |
| CWDI-278 | Remove the HadoopFileInput and HadoopFileOutput aliases and fix the MQTTConsumer listing | 2 |

### MVP 2: PDI-only engine, capability registry, launch seam, executor licensing. (30 points)

| Key | Item | Points |
|---|---|---|
| CWDI-279 | Remove the Hive Warehouse Connector and the Impala table action; review the Hive table action | 3 |
| CWDI-280 | Clean up shim-related AppBuilderContext exclusions and unused version properties | 1 |
| CWDI-281 | B1: step capability registry (spark-step-capabilities) replacing FORCE_COALESCE_STEPS | 8 |
| CWDI-288 | Check that file steps resolve Spark file-system URIs without named clusters | 3 |
| CWDI-290 | Extract SparkLaunchStrategy from SparkRunner (no behavior change) | 5 |
| CWDI-268 | Runtime roles PROCESS, SPARK_DRIVER, SPARK_EXECUTOR; executors verify and take no slot | 5 |
| CWDI-271 | SystemManager: choose license role by driver or executor JVM; deliver the activation to cluster nodes | 5 |

### MVP 3: Large inputs run distributed. Databricks launch core. (28 points)

| Key | Item | Points |
|---|---|---|
| CWDI-282 | B2: distributed inputs (CSV, JSON, Excel, DataGrid, RowGenerator, Sequence) | 13 |
| CWDI-291 | DatabricksAppHandle implementing SparkAppHandle (poll, state map, kill) | 8 |
| CWDI-294 | Daemon Databricks profiles: host, OAuth M2M or PAT, secret references | 5 |
| CWDI-298 | Document network requirements for the driver callback to the daemon | 2 |

### MVP 4: A run reaches a Databricks cluster from Spoon. (27 points)

| Key | Item | Points |
|---|---|---|
| CWDI-292 | DatabricksLaunchStrategy and DatabricksResourceManagerService | 8 |
| CWDI-293 | ArtifactStager: bundle build, hash cache and upload to a Unity Catalog volume | 8 |
| CWDI-295 | DatabricksRunConfiguration and Spoon dialog | 8 |
| CWDI-296 | Show Databricks failure reasons through StopReasonInfo | 3 |

### MVP 5: Delta and Spark data source steps. (29 points)

| Key | Item | Points |
|---|---|---|
| CWDI-299 | Delta Table Input step and operation | 8 |
| CWDI-300 | Delta Table Output step and operation | 8 |
| CWDI-301 | Spark Data Source Input and Output steps (parquet, orc, avro, csv, json, text) | 13 |

### MVP 6: Readiness plugin: analyzer, checks, Spoon UI. (27 points)

| Key | Item | Points |
|---|---|---|
| CWDI-306 | Readiness plugin skeleton and packaging (spark-readiness-plugin) | 3 |
| CWDI-307 | Readiness analyzer core: classify steps as native, parallel, single-partition, driver-bound, Spark-only or blocked | 8 |
| CWDI-308 | Readiness checks at transformation level (paths, variables, sub-transformations, hops) | 8 |
| CWDI-309 | Spoon UI for readiness: canvas badges and readiness panel | 8 |

### MVP 7: Readiness CLI. Licensing enforced end to end. Benchmarks. (31 points)

| Key | Item | Points |
|---|---|---|
| CWDI-310 | Readiness CLI batch scan with JSON and HTML report | 5 |
| CWDI-272 | Daemon: require plugin.spark-engine at startup; count running requests against the Spark limit | 8 |
| CWDI-273 | Licensing tests: local cluster, limit 1, crash frees the slot, soft limit | 5 |
| CWDI-270 | Issuer and portal: issue and show the Spark application limit | 5 |
| CWDI-274 | requireEntitlement at each add-on entry point (databricks, delta, spark-streaming, spark-readiness) | 3 |
| CWDI-322 | Benchmarks for the capability registry and distributed input changes | 5 |

### MVP 8: End-to-end proof, documentation, release candidate, buffer. (10 points)

| Key | Item | Points |
|---|---|---|
| CWDI-297 | Databricks end-to-end test in a sandbox workspace | 5 |
| CWDI-323 | User documentation: Databricks setup, new steps and licensing | 5 |

### Stretch 1: Error hops and parity core. (32 points)

| Key | Item | Points |
|---|---|---|
| CWDI-313 | Parity: clone the transformation, inject capture sinks and sample inputs | 8 |
| CWDI-314 | Parity: run on the Kettle engine and the Spark engine and collect outputs | 8 |
| CWDI-315 | Parity: type-aware comparison rules and report | 8 |
| CWDI-283 | B4: error hops (putError side output and thresholds) | 8 |

### Stretch 2: Parity corpus, Delta merge. (29 points)

| Key | Item | Points |
|---|---|---|
| CWDI-316 | Parity corpus of 50 transformations with expected outputs in CI | 13 |
| CWDI-302 | Delta Table Merge step with source dedupe on key | 8 |
| CWDI-311 | Readiness effort estimate and migration backlog report | 5 |
| CWDI-287 | B7: per-step run mode (DISTRIBUTED or DRIVER_ONLY) | 3 |

### Stretch 3: AMQP and batched writers. (29 points)

| Key | Item | Points |
|---|---|---|
| CWDI-317 | SparkAmqpInput meta and dialog on BaseStreamStepMeta | 8 |
| CWDI-318 | SparkAmqpOperation using the new meta and AmqpSparkReceiver | 5 |
| CWDI-319 | AMQP tests and documentation | 3 |
| CWDI-312 | Convert streaming steps action (AmqpConsumer to SparkAmqpInput) | 5 |
| CWDI-284 | B3: batched JDBC writers for InsertUpdate, Update and Delete | 8 |

### Stretch 4: Unity Catalog, step fusion, standard-mode decision. (28 points)

| Key | Item | Points |
|---|---|---|
| CWDI-285 | B5: fuse consecutive row-local generic steps | 5 |
| CWDI-303 | Unity Catalog browsing in Spoon through the daemon | 8 |
| CWDI-262 | S2: audit RDD, JavaSparkContext, AccumulatorV2 and spark.jars use for standard access mode | 5 |
| CWDI-263 | S3: Dataset.mapPartitions with Kettle classes on standard compute (Runtime 15.4+) | 3 |
| CWDI-264 | S4: event and metric flow without an inbound path to the daemon | 5 |
| CWDI-324 | Decision record: Databricks standard access mode | 2 |

### Stretch backlog, not scheduled (39 points)

| Key | Item | Points |
|---|---|---|
| CWDI-286 | B6: expression pushdown (SelectValues, ConstantsAdd, Calculator, ValueMapper) | 13 |
| CWDI-320 | Expectations step: rules and actions warn, drop, quarantine, fail | 13 |
| CWDI-321 | Expectation metrics through the metrics channel and an optional Delta table | 5 |
| CWDI-304 | Delta maintenance (OPTIMIZE and VACUUM) step or job entry | 3 |
| CWDI-305 | Lineage from transformation to table (stretch) | 5 |

## 6. MVP exit criteria (demo script)

The MVP is done when all of these are shown on the Databricks sandbox, with a licensed build:

1. The readiness plugin scans a folder of sample `.ktr` files and reports native, parallel, single-partition and blocked steps with reasons.
2. In Spoon, a user picks a Databricks run configuration (profile chosen by name, no credentials visible) and runs a transformation that reads a large CSV, joins, groups and writes a Delta table.
3. Status, row metrics and logs appear in Spoon while it runs. Cancel stops the job.
4. A cluster that fails to start shows the Databricks reason in Spoon.
5. The CSV run keeps driver memory flat (benchmark in CWDI-322).
6. Without the `plugin.databricks` entitlement the run is refused with a clear message. With a Spark limit of 1, a second concurrent run is refused, and executors never take a slot.
7. The user documentation lets someone else repeat the setup.

## 7. Definition of done for every item

- Code reviewed and merged, with unit tests. Integration tests for engine and daemon changes.
- Existing YARN and Kubernetes tests still pass (no regression, goal G5).
- No secret or license value in a log, a `.ktr` or a run configuration.
- The Jira ticket records the result, and the design document is updated if a decision changed.

## 8. Risks to the plan

| Risk | Effect on the plan | What to do |
|---|---|---|
| Velocity is lower than 30 | MVP takes more than 8 sprints | Re-plan after sprint 2. The scope boundary calls in section 2 are the first things to cut or add |
| S1 fails | Sprints 3 to 8 move | Treat sprint 1 as a gate. Do not start Databricks stories before it passes |
| CWDI-133 contract is frozen without the Spark limit | CWDI-270 and CWDI-272 slip | Ship the limit as declared and not counted. Agree a later payload version |
| No Databricks sandbox | Sprint 1 spikes and all of sprint 4 and 8 are blocked | Get the workspace before the sprint starts (section 3) |
| One person holds licensing knowledge | Licensing stories queue behind one person | Pair on CWDI-268 and CWDI-272 |
| Distributed inputs (CWDI-282, 13 points) are larger than estimated | Sprint 3 overruns | Split by input type. CSV first, the rest follow |
| Spoon UI work (run configuration, readiness panel) has no owner yet | Sprints 4 and 6 stall | Name the owner before sprint 4 |

## 9. Where things are

- Jira: epics CWDI-251 to CWDI-260. Filters "Spark/Databricks: MVP work" and "stretch work" (IDs 10113 and 10114). Labels `mvp` and `stretch` on every item.
- Dashboard: "Kettle on Spark and Databricks" (Jira dashboard) (now with an "MVP work by status" chart).
- Design: the page "Design: Kettle on Spark and Databricks" in Confluence space DIWSAD.
