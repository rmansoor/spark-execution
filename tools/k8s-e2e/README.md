# PDI on Spark on Kubernetes, local end to end (CWDI-346)

Runs a PDI transformation through the AEL daemon on a local [kind](https://kind.sigs.k8s.io/) cluster, in both Spark
deploy modes, on PDI 3.0.0 (the 3.x line: PDI 10.1 with the CWDI-422 plugin hooks). PDI 3.x checks its licence in
Pan, in the Spark driver and in every executor: `LICENSE_FILE` names an activation file (`*.helixact`), which setup
stores as the Kubernetes secret `pdi-license` for the pods. The file is never copied into the image or the repository.

```
client:  Pan -runconfig kind --> daemon (this Mac) --spark-submit--> driver (this Mac) --> 2 executor pods
cluster: Pan -runconfig kind --> daemon (this Mac) --spark-submit--> driver pod --> 2 executor pods
                                       ^---------- websocket callback (host.docker.internal) ----------/
```

All pods use one image built from `assemblies/k8s-image` (`pdi-spark:3.0.0`): Spark 4.0.1 with PDI's commons-lang3,
the driver bundle at `/opt/pdi/data-integration`, and the executor and metastore assemblies unpacked in the Spark
working directory. Nothing is shipped with `spark.archives`.

## Run it

```bash
mvn -o install -DskipTests                       # in the spark-execution root
brew install kind                                # Docker Desktop provides docker and kubectl
LICENSE_FILE=/path/to/dev.helixact MODE=client tools/k8s-e2e/setup.sh   # or MODE=cluster; E2E_DIR defaults to ~/k8s-e2e
# PDI_VERSION (default 3.0.0) picks the GitHub release pdi-<version> of crosswalk-data/pdi-build; PDI_ZIP a local zip
tools/k8s-e2e/run.sh                             # or: run.sh /path/to/other.ktr
```

`setup.sh` can be run again to switch modes. `run.sh` starts the daemon detached (`nohup`) and stops it before the
next run. Stop it by hand with
`SPARK_HOME=$E2E_DIR/spark-4.0.1 bash $E2E_DIR/bundle/data-integration/spark-execution-daemon/daemon.sh stop`.
Remove everything with `kind delete cluster --name pdi-spark` and `rm -rf $E2E_DIR`.

The kind node mounts `$E2E_DIR/output` at `/e2e-output`; in cluster mode the driver pod writes the result there.

Test transformation `k8s-e2e.ktr`: Data Grid (6 rows) -> Filter rows `amount > 50` (native) -> Sort rows descending
(native) -> Text file output to `${OUTPUT_DIR}/result.csv`. Expected output:

```
id,name,amount
4,delta,99
2,bravo,75
5,echo,51
```

## Result on PDI 3.0.0 (2026-12-26, macOS arm64, Docker Desktop 29.7, kind 0.33, Spark 4.0.1)

Both modes pass from the scripts: Pan exit code 0, two executor pods (and the driver pod in cluster mode), and the
output above. Fixed on the way:

| Problem | Fix |
|---|---|
| Tyrus 1.13.1 (PDI's lib/) and 2.2.0 (the add-on) clash: `GrizzlyContainerProvider not a subtype` | setup.sh removes 1.13.1 from its PDI copy; PDI itself should drop it (pentaho-kettle) |
| The client lacked HttpClient 5 (PDI 11.1 had it in lib/, 10.1 does not): `NoClassDefFoundError: org/apache/hc/core5/...` | The plugin's lib/ carries httpclient5, httpcore5 and httpcore5-h2 |
| The daemon shipped Tomcat 9.0.86 jars next to 10.1.59 and did not start (`UDecoder ... ALLOW_ENCODED_SLASH`) | tomcat.version and jakarta.servlet.version are set in daemon/pom.xml, which the daemon assembly inherits |
| Pan printed "Finished" and exited 0 before the daemon had the request | The Spark transformation reports `isRunning()` from the request until the run ends |
| Pan's `-param:OUTPUT_DIR=...` was dropped: the result went to the default `/tmp` | The Spark transformation copies the transformation's parameter definitions, as Kettle's own does |
| PDI 3.x checks its licence in Pan, the driver and every executor | `LICENSE_FILE`; the pods mount the secret `pdi-license` |

## Result (2026-12-21, macOS arm64, Docker Desktop 29.7, kind 0.33 / Kubernetes 1.37, PDI 11.1.0.0-SNAPSHOT, Spark 4.0.1)

Both modes pass from the scripts: Pan exit code 0, driver (cluster mode) and two executor pods ran, the output above.

## Fixed in the product (branch feature/CWDI-346-permanent-fixes)

| Problem | Fix |
|---|---|
| Text file output to a local path wrote its end-of-stream marker as an extra empty line (`,,`) | `FileOutputSparkOperation` sends a null row |
| Spark 4.0.1 ships commons-lang3 3.17, PDI 11.1 needs 3.18: Kettle fails with `NoSuchMethodError` | Image replaces the jar in `/opt/spark/jars`. In client mode the daemon puts PDI's jar first on `spark.driver.extraClassPath` (`classPathFirstJars`, default `commons-lang3-`) |
| The Spark image user has no home directory: Kettle cannot create `.kettle` | Daemon sets `KETTLE_HOME=/tmp` for driver and executor pods unless the user sets it; the image sets it too |
| `daemon.sh` needed bash 4.3+ (`local -n`); on macOS bash 3.2 it failed with `ClassNotFoundException` | Uses `printf -v` |
| Cluster mode uploaded every jar from the daemon machine | `kubernetesImageSparkApp` maps paths under `sparkApp` in `spark.jars` and `spark.files` to `local://` paths in the image |
| The validator demanded `spark.archives` for Kubernetes, and `local://` archives are not unpacked on executors | With `kubernetesImageSparkApp` set and a Kubernetes master, archives are not required; the image carries the assemblies |
| When Spark could not start, the daemon sent a `SUCCESS` stop message, so Pan exited 0 | Daemon sends `FAILED`; the client counts a failed stop as an error |

## Still open

| Problem | Note |
|---|---|
| In cluster mode the driver pod keeps running after the transformation until the driver session timeouts end it | Expected with session reuse; check `driver.session.*` settings |
| Executors cannot reach a driver advertised on the Mac's LAN address (macOS local network privacy) | Local environment; `spark.driver.host=host.docker.internal` |
| `kind load` fails for the multi-arch `apache/spark:4.0.1` image | Local environment; the kit loads the locally built single-platform image |

Not covered yet: licensing, real data sources (S3, JDBC), large data sets. Bundle sizes: `pdi-spark-driver.zip`
737 MB, executor assembly 215 MB (zipped); the image is 3.7 GB.
