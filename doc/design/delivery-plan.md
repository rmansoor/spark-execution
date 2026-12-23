# Delivery plan: how to start, MVP and stretch

Status: draft for the team. Jira project CWDI, board "CWDI board". Dashboard: "Kettle on Spark and Databricks" (Jira dashboard)

## 1. Assumptions (change these first)

| Assumption | Value | Why it matters |
|---|---|---|
| Sprint length | 2 weeks | Not set in Jira yet. The sprints are created undated: set dates when each sprint starts |
| Velocity | about 30 story points per sprint | A guess. Nobody has measured this team. Re-plan after sprint 2 with the real number |
| Team | One team, Team XCaliber, does all the work. Jira has no team of that name yet (the only Jira team is `crosswalk-devs`), so every item carries the label `team-xcaliber` for now. The plan needs these skills inside the one team: engine and daemon (Java, Spark), Spoon UI, license runtime and portal, and someone with Databricks access | With one team the sprints run in sequence and cannot be parallelized, which is why the MVP is 8 sprints. If a skill is missing, the sprints that use it slip |
| Story points | Rough estimates by the author | Treat as relative sizes, not commitments |

At 30 points per sprint, the MVP (215 points) takes 8 sprints (about 16 weeks). The stretch scope (157 points) is another 5 to 6 sprints.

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

## 3. How to start

**The plan runs local-first.** On 2026-12-17 the team said it has no Databricks environment that fits yet (Free Edition cannot run the design; see section 3a). About 79% of the MVP needs no Databricks at all, so sprints 1 to 6 are built to run without it. The Databricks-only work moves to sprint 7, and a local stand-in for the riskiest spike runs in sprint 1.

### Before sprint 1 starts

| # | Need | Owner to find | Blocks |
|---|---|---|---|
| 1 | Sprint start date and the people of Team XCaliber assigned to each skill area | Team lead | Everything |
| 2 | A licensed local PDI build and a folder-counted test license | Licensing owner | CWDI-266 (S6) |
| 3 | Docker on the build machines (for the local standalone Spark cluster) | Team | CWDI-346 (S1a) |
| 4 | A conversation with the CWDI-133 owners about the Spark limit policy | Licensing owner | CWDI-267, later CWDI-270 and CWDI-272 |
| 5 | The header fix merged: branch `fix/license-header-extra-close` removes a stray ` */` line from 534 Java files. Without it the project does not compile | Team | Every build |

### Sprint 1, in order

1. **Day 1:** merge the header fix, so the project builds. Then CWDI-275 (remove HBase), which needs no environment and shrinks the bundle.
2. **Day 1 to 2:** CWDI-266 (S6): do executors run the license check? Local test, settles the licensing rule early.
3. **Day 2 to 5:** CWDI-346 (S1a): run the driver bundle on a local Docker standalone Spark cluster with the daemon. It tests Kettle startup in the driver and executors, the plugin folders, the websocket callback, the license check and the bundle size. It does **not** prove anything about Databricks itself.
4. **In parallel:** the other removals (CWDI-276 to CWDI-280), the Spark limit policy proposal (CWDI-267), and the entitlement ID registration (CWDI-269).
5. **End of sprint 1:** review. If S1a fails, fix the packaging before anything else is built on it.

### Go or no-go gates

| Gate | When | Pass | If it fails |
|---|---|---|---|
| S6: executors run the license check | End of sprint 1 | Confirmed by test | Adjust the executor role design (CWDI-268) |
| S1a: bundle runs on a local standalone cluster | End of sprint 1 | Driver and executors start, connect back, run a transformation | Fix classpath or bundle size before sprint 2 |
| Local checkpoint | End of sprint 4 | A large CSV runs distributed on local Spark and lands in a Delta table | Re-plan sprints 5 to 8 with measured velocity |
| CWDI-133 policy answer | Before sprint 6 | Agreed, or a later-version plan | Ship the Spark limit as declared and not counted. Slip CWDI-270 and CWDI-272 |
| Databricks environment ready | **Before sprint 7 starts** | Classic dedicated workspace on AWS, daemon reachable, service principal and volume (section 3a) | Sprint 7 and 8 slip. Everything before is unaffected |
| S1 and S5 on the real workspace | Start of sprint 7 (earlier if the environment is ready sooner: do not wait) | Bundle runs, state table confirmed | Redesign driver packaging for Databricks. The local stand-in lowers the odds of this, it does not remove them |

**The trade-off of this order:** the riskiest Databricks-specific question (S1 on a real cluster) is answered late, in sprint 7. If it fails, sprints 7 and 8 absorb the rework. Mitigations: the local stand-in in sprint 1, and the rule "run S1 and S5 as soon as the environment exists, even if that is before sprint 7".

### 3a. What the Databricks spikes need from the environment

| Need | Detail |
|---|---|
| Workspace | A **classic** workspace. A workspace found on this machine is on AWS. Databricks Free Edition cannot be used: serverless only, no custom compute, restricted outbound network, not for commercial use |
| Trial option | A trial lasts 28 days from sign-up and needs an AWS account for a classic workspace. Start it when sprint 7 starts, not earlier. Use a business email |
| Compute | A job cluster definition or policy in **dedicated** access mode (single user). Standard mode and serverless are out of the MVP |
| Storage | A Unity Catalog catalog, schema and volume the test may write to |
| Identity | A service principal with rights to submit and cancel runs and write to that volume. OAuth machine-to-machine is preferred over a personal token |
| Daemon reachability | The driver on the cluster connects back to the daemon over websocket. A daemon on a laptop is not reachable from Databricks. Use a small VM in the same cloud and network, or a tunnel for the first spike |
| Secrets | Credentials go in environment variables or the local CLI profile, never in chat, Jira, Confluence or the repository |

## 4. Sprints

The sprint names in Jira start with "Spark MVP n" or "Spark Stretch n". Dependencies between sprints: the capability registry (CWDI-281, sprint 2) comes before the readiness analyzer (CWDI-307, sprint 5); the launch strategy extraction (CWDI-290, sprint 2) comes before the Databricks strategy (CWDI-292, sprint 7); roles (CWDI-268, sprint 2) come before daemon counting (CWDI-272, sprint 6).

| Sprint | Jira id | Needs Databricks | Goal | Points |
|---|---|---|---|---|
| MVP 1: local spikes, clean-up, licensing start | 71 | No | No Databricks needed. Remove HBase, Parquet, ORC, Kafka, Kinesis and Hadoop aliases. Executor license test (S6). Local stand-in for S1 on a Docker Spark cluster. Agree the Spark limit policy. Register entitlement IDs. | 29 |
| MVP 2: registry, launch seam, executor roles | 72 | No | No Databricks needed. Capability registry replaces the coalesce list. Extract the launch strategy. Executor and driver license roles, activation delivery, daemon profiles. File URI check. | 31 |
| MVP 3: distributed inputs, Databricks handle (mock) | 73 | No (mock) | No Databricks needed. Distributed CSV, JSON, Excel and generator inputs. DatabricksAppHandle against a mocked REST client. Benchmarks and network guide. | 28 |
| MVP 4: lakehouse steps | 74 | No | No Databricks needed. Delta input and output, Spark data source input and output, tested on local Spark. | 29 |
| MVP 5: readiness plugin core | 75 | No | No Databricks needed. Readiness plugin skeleton, analyzer, transformation checks, Spoon badges and panel. | 27 |
| MVP 6: readiness CLI, licensing enforcement, run configuration | 76 | No | No Databricks needed. Readiness CLI. Daemon counting, licensing tests, issuer and portal limit. Databricks run configuration dialog. | 31 |
| MVP 7: Databricks environment, real spikes and launch path | 77 | **Yes** | NEEDS the Databricks environment (classic workspace on AWS, daemon reachable). Real S1 and S5, launch strategy, artifact stager, failure reasons, entitlement checks at entry points. | 30 |
| MVP 8: end-to-end, documentation, release candidate | 78 | **Yes** | Databricks end-to-end suite, user documentation. Buffer for slipped items. | 10 |
| Stretch 1: error hops and parity core | 79 | No | Error hops, parity clone, run both engines, comparison rules. | 32 |
| Stretch 2: parity corpus, Delta merge | 80 | No | Parity corpus of 50 transformations, Delta merge, effort report, per-step run mode. | 29 |
| Stretch 3: AMQP and batched writers | 81 | No | AMQP step, operation and tests, convert-streaming action, batched JDBC writers. | 29 |
| Stretch 4: Unity Catalog and standard-mode decision | 82 | Spikes S3, S4 only | Step fusion, Unity Catalog browsing, spikes S2 to S4, decision record on standard access mode. | 28 |
| Stretch backlog | none | No | Not scheduled | 39 |

MVP total: 215 points in 8 sprints (40 items). Stretch total: 157 points: 118 in four stretch sprints and 39 not scheduled.

## 5. Sprint detail

### MVP 1: local spikes, clean-up, licensing start (29 points)

| Key | Item | Points |
|---|---|---|
| CWDI-266 | S6: confirm that Spark executors run the license check (local multi-executor test) | 2 |
| CWDI-346 | S1a: run the driver bundle on a local standalone Spark cluster (stand-in for S1) | 5 |
| CWDI-275 | Remove the HBase module and the daemon assembly HBase client | 3 |
| CWDI-276 | Remove the Parquet, ORC and Kafka native operations and the big-data and shim dependencies | 5 |
| CWDI-277 | Remove the Kinesis native operation and the EE AMQP dependency (AMQP returns in the AMQP epic) | 3 |
| CWDI-278 | Remove the HadoopFileInput and HadoopFileOutput aliases and fix the MQTTConsumer listing | 2 |
| CWDI-279 | Remove the Hive Warehouse Connector and the Impala table action; review the Hive table action | 3 |
| CWDI-280 | Clean up shim-related AppBuilderContext exclusions and unused version properties | 1 |
| CWDI-267 | Propose the Spark application limit policy for the v4 entitlement contract (with CWDI-134 and CWDI-135) | 3 |
| CWDI-269 | Register plugin.spark-engine, plugin.spark-readiness, plugin.databricks, plugin.delta, plugin.spark-streaming in the portal catalog | 2 |

### MVP 2: registry, launch seam, executor roles (31 points)

| Key | Item | Points |
|---|---|---|
| CWDI-281 | B1: step capability registry (spark-step-capabilities) replacing FORCE_COALESCE_STEPS | 8 |
| CWDI-288 | Check that file steps resolve Spark file-system URIs without named clusters | 3 |
| CWDI-290 | Extract SparkLaunchStrategy from SparkRunner (no behavior change) | 5 |
| CWDI-268 | Runtime roles PROCESS, SPARK_DRIVER, SPARK_EXECUTOR; executors verify and take no slot | 5 |
| CWDI-271 | SystemManager: choose license role by driver or executor JVM; deliver the activation to cluster nodes | 5 |
| CWDI-294 | Daemon Databricks profiles: host, OAuth M2M or PAT, secret references | 5 |

### MVP 3: distributed inputs, Databricks handle (mock) (28 points)

| Key | Item | Points |
|---|---|---|
| CWDI-282 | B2: distributed inputs (CSV, JSON, Excel, DataGrid, RowGenerator, Sequence) | 13 |
| CWDI-291 | DatabricksAppHandle implementing SparkAppHandle (poll, state map, kill) | 8 |
| CWDI-298 | Document network requirements for the driver callback to the daemon | 2 |
| CWDI-322 | Benchmarks for the capability registry and distributed input changes | 5 |

### MVP 4: lakehouse steps (29 points)

| Key | Item | Points |
|---|---|---|
| CWDI-299 | Delta Table Input step and operation | 8 |
| CWDI-300 | Delta Table Output step and operation | 8 |
| CWDI-301 | Spark Data Source Input and Output steps (parquet, orc, avro, csv, json, text) | 13 |

### MVP 5: readiness plugin core (27 points)

| Key | Item | Points |
|---|---|---|
| CWDI-306 | Readiness plugin skeleton and packaging (spark-readiness-plugin) | 3 |
| CWDI-307 | Readiness analyzer core: classify steps as native, parallel, single-partition, driver-bound, Spark-only or blocked | 8 |
| CWDI-308 | Readiness checks at transformation level (paths, variables, sub-transformations, hops) | 8 |
| CWDI-309 | Spoon UI for readiness: canvas badges and readiness panel | 8 |

### MVP 6: readiness CLI, licensing enforcement, run configuration (31 points)

| Key | Item | Points |
|---|---|---|
| CWDI-310 | Readiness CLI batch scan with JSON and HTML report | 5 |
| CWDI-272 | Daemon: require plugin.spark-engine at startup; count running requests against the Spark limit | 8 |
| CWDI-273 | Licensing tests: local cluster, limit 1, crash frees the slot, soft limit | 5 |
| CWDI-270 | Issuer and portal: issue and show the Spark application limit | 5 |
| CWDI-295 | DatabricksRunConfiguration and Spoon dialog | 8 |

### MVP 7: Databricks environment, real spikes and launch path (30 points)

| Key | Item | Points |
|---|---|---|
| CWDI-261 | S1: run the current driver bundle as a JAR task on a Databricks dedicated job cluster | 5 |
| CWDI-265 | S5: Databricks Jobs API details | 3 |
| CWDI-292 | DatabricksLaunchStrategy and DatabricksResourceManagerService | 8 |
| CWDI-293 | ArtifactStager: bundle build, hash cache and upload to a Unity Catalog volume | 8 |
| CWDI-296 | Show Databricks failure reasons through StopReasonInfo | 3 |
| CWDI-274 | requireEntitlement at each add-on entry point (databricks, delta, spark-streaming, spark-readiness) | 3 |

### MVP 8: end-to-end, documentation, release candidate (10 points)

| Key | Item | Points |
|---|---|---|
| CWDI-297 | Databricks end-to-end test in a sandbox workspace | 5 |
| CWDI-323 | User documentation: Databricks setup, new steps and licensing | 5 |

### Stretch 1: error hops and parity core (32 points)

| Key | Item | Points |
|---|---|---|
| CWDI-283 | B4: error hops (putError side output and thresholds) | 8 |
| CWDI-313 | Parity: clone the transformation, inject capture sinks and sample inputs | 8 |
| CWDI-314 | Parity: run on the Kettle engine and the Spark engine and collect outputs | 8 |
| CWDI-315 | Parity: type-aware comparison rules and report | 8 |

### Stretch 2: parity corpus, Delta merge (29 points)

| Key | Item | Points |
|---|---|---|
| CWDI-287 | B7: per-step run mode (DISTRIBUTED or DRIVER_ONLY) | 3 |
| CWDI-302 | Delta Table Merge step with source dedupe on key | 8 |
| CWDI-311 | Readiness effort estimate and migration backlog report | 5 |
| CWDI-316 | Parity corpus of 50 transformations with expected outputs in CI | 13 |

### Stretch 3: AMQP and batched writers (29 points)

| Key | Item | Points |
|---|---|---|
| CWDI-284 | B3: batched JDBC writers for InsertUpdate, Update and Delete | 8 |
| CWDI-312 | Convert streaming steps action (AmqpConsumer to SparkAmqpInput) | 5 |
| CWDI-317 | SparkAmqpInput meta and dialog on BaseStreamStepMeta | 8 |
| CWDI-318 | SparkAmqpOperation using the new meta and AmqpSparkReceiver | 5 |
| CWDI-319 | AMQP tests and documentation | 3 |

### Stretch 4: Unity Catalog and standard-mode decision (28 points)

| Key | Item | Points |
|---|---|---|
| CWDI-262 | S2: audit RDD, JavaSparkContext, AccumulatorV2 and spark.jars use for standard access mode | 5 |
| CWDI-263 | S3: Dataset.mapPartitions with Kettle classes on standard compute (Runtime 15.4+) | 3 |
| CWDI-264 | S4: event and metric flow without an inbound path to the daemon | 5 |
| CWDI-285 | B5: fuse consecutive row-local generic steps | 5 |
| CWDI-303 | Unity Catalog browsing in Spoon through the daemon | 8 |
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
| S1 fails on the real Databricks workspace (found only in sprint 7) | Sprints 7 and 8 absorb the rework | The local stand-in S1a (CWDI-346) in sprint 1 catches packaging problems early. Run the real S1 as soon as the environment exists, not at sprint 7 |
| CWDI-133 contract is frozen without the Spark limit | CWDI-270 and CWDI-272 slip | Ship the limit as declared and not counted. Agree a later payload version |
| No Databricks environment by sprint 7 | Sprints 7 and 8 are blocked. Sprints 1 to 6 are not | Arrange the classic workspace, the daemon host and the service principal during sprints 1 to 6 (section 3a). Mind the 28-day trial clock |
| One person holds licensing knowledge | Licensing stories queue behind one person | Pair on CWDI-268 and CWDI-272 |
| Distributed inputs (CWDI-282, 13 points) are larger than estimated | Sprint 3 overruns | Split by input type. CSV first, the rest follow |
| Spoon UI work (run configuration, readiness panel) has no named person in Team XCaliber | Sprints 5 and 6 stall | Name the person before sprint 5 |

## 9. Where things are

- Jira: epics CWDI-251 to CWDI-260. Filters "Spark/Databricks: MVP work" and "stretch work" (IDs 10113 and 10114). Labels `mvp` and `stretch` on every item.
- Dashboard: "Kettle on Spark and Databricks" (Jira dashboard) (now with an "MVP work by status" chart).
- Design: the page "Design: Kettle on Spark and Databricks" in Confluence space DIWSAD.
