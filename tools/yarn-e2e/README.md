# PDI on Spark on YARN, local end to end

Runs a PDI transformation through the AEL daemon on a single-node YARN (ResourceManager + NodeManager in one Docker
container), in client mode: Pan, the daemon and the Spark driver on this machine; the YARN application master and the
executors in the NodeManager. PDI 3.0.0, Spark 4.0.1, Hadoop 3.4.1, Java 17.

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
tools/yarn-e2e/configure.sh                     # daemon config for YARN; the Kubernetes config is kept aside
HADOOP_HOME=$YARN_DIR/hadoop-3.4.1 tools/k8s-e2e/run.sh
tools/yarn-e2e/restore-k8s.sh                   # Kubernetes config back, YARN container removed
```

YARN's web UI: http://localhost:8088.

## How it is set up

- **No HDFS.** `fs.defaultFS=file:///`. Spark stages its files in `$YARN_DIR/work/staging`; the container mounts
  `$YARN_DIR` and `$E2E_DIR` at the same paths, so the NodeManager localizes them from where `spark-submit` put them.
  This tests YARN scheduling and launching; a real cluster stages to HDFS (or S3).
- **Java 17** in the image (Temurin 17): Spark 4 needs it. `spark.executorEnv.JAVA_HOME` and
  `spark.yarn.appMasterEnv.JAVA_HOME` point at it. Hadoop 3.4 runs on it with a few `--add-opens` (`start-yarn.sh`).
- **Executors reach the driver** on this machine through Docker Desktop: `spark.driver.host=host.docker.internal`.
- **`HADOOP_HOME`** for the daemon: it cancels YARN applications with `YarnClient` and needs the Hadoop jars.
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

## Not covered yet
- Cancelling a run in progress (the daemon's `YarnClient` kill): the test run ended on its own.
- Cluster mode on YARN, HDFS, Kerberos, more than one NodeManager, and the real-data transformations (they need the
  S3 connector jars on the executors).
