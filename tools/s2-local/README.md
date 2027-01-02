# S2 locally: a transformation through the daemon, with the driver's callback secured (no cloud)

S2 runs one real transformation on Databricks, started from PDI, with status and log back. This kit runs the same
path on this machine first, with local Spark: Pan asks the daemon on `ws://127.0.0.1:53000`, the daemon starts the
Spark driver, and the driver calls back on **`wss://localhost:53001`**. It trusts only the daemon's own CA
(`PDI_DAEMON_CA`) and shows the **driver token** (`PDI_DAEMON_TOKEN`, header `X-PDI-Driver-Token`).

```
Pan --ws :53000--> daemon --spark-submit (local[2])--> driver --wss :53001 + token--> daemon --> Pan
                                                          \--s3a--> MinIO (e2e-minio, 127.0.0.1:19000)
```

Sample `s2.ktr`: CSV file input (`s2-in.csv`, 6 rows), then Filter rows `amount > 50`, then DuckDB Parquet Output
(parquet-plugin; Spark runs it natively) to `s3a://s2-local/<run>.parquet`.

## Run it

```bash
mvn -o install -DskipTests          # in the spark-execution root (the add-on zip)
E2E_DIR=~/s2-local PDI_ZIP=.../pdi-ce-3.0.0.zip SPARK_DIST=.../spark-4.0.1 EXTRA_JARS=<folder with hadoop-aws-3.4.1.jar
  and bundle-2.24.6.jar> PARQUET_PLUGIN=.../parquet-plugin-0.1.0.zip LICENSE_FILE=.../dev.helixact
  MINIO_ENV=<file with MINIO_USER= and MINIO_PASSWORD=> tools/s2-local/setup.sh
E2E_DIR=~/s2-local tools/s2-local/run.sh
```

`setup.sh` makes a CA and the daemon's certificate (`localhost`, `127.0.0.1`), a random driver token in
`$E2E_DIR/secrets/driver-token`, and the daemon configuration. The key stores, the token and the S3 credentials are
owner-only and printed nowhere. `run.sh` leaves the daemon running; stop it with
`SPARK_HOME=$E2E_DIR/spark-4.0.1 bash $E2E_DIR/bundle/data-integration/spark-execution-daemon/daemon.sh stop`.

## What run.sh checks

| Check | Expected |
|---|---|
| the daemon listens on 53001 | wss port up |
| Pan runs `s2.ktr` with run configuration `s2` | exit code 0; Pan's log has the steps' status (`Write Parquet ... processed 3 lines`) |
| the Parquet on MinIO | `2,bravo,75`, `4,delta,99`, `5,echo,51` (read back with `spark-sql`) |
| a driver with no token connects and sends its fetch request | refused: the daemon logs "Refused driver messages ... no valid driver token" and closes the session |
| the same with a wrong token | refused |
| the token in the daemon's, Pan's and the drivers' logs | absent |

## Daemon settings it uses (S2)

```properties
ael.ssl.enabled=true                  # wss on ael.ssl.port for the drivers; Pan keeps ael.unencrypted.port
ael.ssl.port=53001
websocketURL=wss://localhost:53001    # the address the daemon gives its drivers
daemon.driver.token.secretRef=file:/.../secrets/driver-token   # or env:NAME; unset = no token required
daemon.driver.ca=/.../tls/ca.pem      # passed to drivers the daemon starts (PDI_DAEMON_CA)
spark.driver.host=127.0.0.1           # macOS: the local executor can't fetch jars from the LAN address
```

On Databricks the driver gets the token from a secret scope: `databricks.launch.driverTokenSecret=
{{secrets/<scope>/<key>}}` (a literal value is refused) and `databricks.launch.driverCa=/Volumes/.../ca.pem`.

## Who stops the Spark context

The Spark engine never stops a Spark context it did not create: `SparkEngine.shutdown()` stops only its own executor.
The driver (`SparkContextDriver`) stops the session at the end of a run, after success or failure, and only when it
created that session. Here and on Kubernetes or YARN it did, so it stops it. On Databricks the runtime created it
before the JAR task started, so the driver leaves it running. Stopping it there fails the job with "Spark became
unavailable during the run" even when the transformation succeeded.

## Result (1 Jan 2027, macOS arm64, JDK 17, PDI 3.0.0, Spark 4.0.1 local[2], MinIO)

All 7 checks pass. Found on the way and fixed in the kit: the template's driver JVM options must stay
(`${javaOptLog4j2Driver} ${sparkJavaAddOpens}`, then the licence file), and the local driver must advertise
127.0.0.1 (the LAN address is reset on macOS).
