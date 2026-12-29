# PDI on Spark on YARN, local end to end

Runs a PDI transformation through the AEL daemon on a single-node YARN (ResourceManager + NodeManager in one Docker
container). Client mode: Pan, the daemon and the Spark driver on this machine; the YARN application master and the
executors in the NodeManager. Cluster mode (`MODE=cluster`): the driver runs in the application master too and calls
the daemon back. Optionally with a one-node HDFS for staging (`HDFS=1`). PDI 3.0.0, Spark 4.0.1, Hadoop 3.4.1, Java 17.

```
Pan -runconfig kind --> daemon (this Mac) --spark-submit, master=yarn--> ResourceManager (container)
                                          driver (this Mac) <-- application master + 2 executors (NodeManager)
```

It reuses the bundle of the Kubernetes kit (`tools/k8s-e2e/setup.sh`) and its `run.sh`.

## Run it

```bash
export E2E_DIR=~/k8s-e2e YARN_DIR=~/yarn-e2e LICENSE_FILE=/path/to/dev.helixact
tools/k8s-e2e/setup.sh                          # once: PDI 3.0.0 client, add-on, driver bundle (any MODE)
tools/yarn-e2e/start.sh                         # Hadoop 3.4.1 (checksum-verified), image yarn-e2e:3.4.1, container yarn-e2e
                                                # HDFS=1 tools/yarn-e2e/start.sh: also a NameNode and a DataNode
tools/yarn-e2e/configure.sh                     # daemon config for YARN; the Kubernetes config is kept aside
                                                # MODE=cluster and/or HDFS=1 (the same HDFS value as start.sh)
HADOOP_HOME=$YARN_DIR/hadoop-3.4.1 tools/k8s-e2e/run.sh
tools/yarn-e2e/restore-k8s.sh                   # Kubernetes config back, YARN container removed
```

YARN's web UI: http://localhost:8088. HDFS's: http://localhost:9870.

### Cancel a run

`ktr/long-run.ktr` runs for about 50 minutes (300,000 rows, 10 ms each, on one task). Start it with
`tools/k8s-e2e/run.sh $PWD/tools/yarn-e2e/ktr/long-run.ktr &`, then cancel it through the daemon's REST API. A POST
needs the CSRF token from the `XSRF-TOKEN` cookie (spark-execution #13):

```bash
curl -s -c /tmp/c -o /dev/null http://localhost:53000/api/v1/requests/active
U=$(curl -s http://localhost:53000/api/v1/requests/active | python3 -c 'import json,sys;print(json.load(sys.stdin)["requests"][0]["requestUUID"])')
curl -s -b /tmp/c -H "X-XSRF-TOKEN: $(awk '$6=="XSRF-TOKEN"{print $7}' /tmp/c)" -X POST http://localhost:53000/api/v1/request/$U/cancel
```

Expected: `"success":true ... "resourceManager":"yarn"`, the YARN application `KILLED` within seconds, and Pan ends
with exit code 1 and `Finalizing execution: Cancelled via REST API`.

## How it is set up

- **No HDFS by default.** `fs.defaultFS=file:///`. Spark stages its files in `$YARN_DIR/work/staging`; the container
  mounts `$YARN_DIR` and `$E2E_DIR` at the same paths, so the NodeManager localizes them from where `spark-submit` put
  them. With `HDFS=1` it stages to HDFS instead, as a real cluster does.
- **Java 17** in the image (Temurin 17): Spark 4 needs it. `spark.executorEnv.JAVA_HOME` and
  `spark.yarn.appMasterEnv.JAVA_HOME` point at it. Hadoop 3.4 runs on it with a few `--add-opens` (`start-yarn.sh`).
- **Executors reach the driver** on this machine through Docker Desktop: `spark.driver.host=host.docker.internal`.
- **`HADOOP_HOME`** for the daemon: it cancels YARN applications with `YarnClient` and needs the Hadoop jars. `daemon.sh`
  takes hadoop-common, the YARN client jars and, from `share/hadoop/common/lib`, woodstox-core, stax2-api,
  commons-configuration2, hadoop-auth and Hadoop's shaded Guava and protobuf. Without the last six a cancel failed
  with `NoClassDefFoundError` (HTTP 500).
- **Cluster mode:** the driver calls `ws://host.docker.internal:53000` back, and the daemon requires a metastore
  archive. The bundle's is empty, which YARN can't localize, so `configure.sh` makes a one-file metastore zip in
  `$YARN_DIR/work`. The transformation writes to `$E2E_DIR/output`, which the container mounts at the same path.
- **HDFS (`HDFS=1`):** NameNode `hdfs://localhost:9000` and one DataNode in the container. The ports are published,
  and clients reach the DataNode by its host name (`dfs.client.use.datanode.hostname`). Spark stages to
  `hdfs://localhost:9000/user/spark/staging`. The NodeManager then localizes every staged jar from HDFS, which takes
  about 2 minutes here, so `driver.session.timeout` is 10m with HDFS.
- **Licence:** copied (owner-only) to `$YARN_DIR/work/license.helixact`, which driver and executors read with
  `-Dhelix.license.file`. It is never put into the image.
- **No metastore archive.** The bundle's `pdi-spark-metastore.zip` is empty (the bundle was built without a
  metastore). YARN cannot localize an empty archive: unpacking it creates no folder, the NodeManager's `chmod` on that
  folder fails, and the application master never starts (`chmod: cannot access .../pdi-spark-metastore.zip`).
  `configure.sh` leaves it out (`archiveDirNameMetastore=`, `spark.archives=${archivePdiExecutor}`); executors then
  skip the metastore. A bundle built with a real metastore can ship it as before.

## Result (2026-12-27, macOS arm64, Docker Desktop 29.7)

`k8s-e2e.ktr` (Data Grid -> Filter rows -> Sort rows -> Text file output): Pan exit code 0 in 167 s, the YARN
application ran its application master and executors in the NodeManager, and `result.csv` is the expected

```
id,name,amount
4,delta,99
2,bravo,75
5,echo,51
```

The application ended with `FINISHED / SUCCEEDED` when the driver session closed.

## Results (2026-12-29)

| Mode | Staging | Test | Result |
| --- | --- | --- | --- |
| client | local | cancel `long-run.ktr` after about 1 minute | `KILLED` in 6 s, Pan exit 1 "Cancelled via REST API", no active request left |
| cluster | local | `k8s-e2e.ktr` | Pan exit 0 in 256 s, expected `result.csv`, `FINISHED / SUCCEEDED` |
| cluster | HDFS | `k8s-e2e.ktr` | Pan exit 0 in 326 s, expected `result.csv`, staged files under `hdfs://localhost:9000/user/spark/staging` |
| cluster | HDFS | cancel `long-run.ktr` after about 1 minute | `KILLED` in 2 s, Pan exit 1 |

## Not covered yet
- Kerberos, more than one NodeManager, and the real-data transformations (they need the S3 connector jars on the
  executors).
