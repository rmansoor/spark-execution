# S6: do Spark executors run the license check? (CWDI-266)

A repeatable local test. It starts a Spark 4.0.1 `local-cluster[2,2,1024]` (one driver and two executor JVMs, each a
separate process) and calls `LicenseEnforcement.requireLicensed()` in every task, the same call that
`KettleEnvironment.init` makes when an executor deserializes a step (`SerializableStepMeta.readObject` ->
`SystemManager.initializeOnce` -> `KettleEnvironment.init`).

It uses the license runtime from CWDI-268 and a test activation signed with the development key from the license
module's test resources. It never touches `~/.kettle`: each scenario gets its own `KETTLE_HOME` and slot folder.

## Result (run on 2026-12-21, macOS, JDK 21, Spark 4.0.1 jars from the local Maven repository)

License: unbound v4 activation, `pdi.core` plus `plugin.spark-engine`, limited to **1** PDI process counted in a folder.

| Scenario | Executor JVM options | Result |
|---|---|---|
| `noRole` (today's rule) | none | Executor 1: licensed, took the only process slot. Executor 2: **refused**, "The one PDI process this license allows is running" |
| `execRole` | `-Dhelix.license.role=SPARK_EXECUTOR` | Both executors licensed, role `SPARK_EXECUTOR`, slot folder stays empty |
| `noEntitlement` | executor role, license without `plugin.spark-engine` | Both executors **refused**: `Entitlement plugin.spark-engine: ENTITLEMENT_MISSING` |
| `control` (redaction) | executor role, no `spark.redaction.regex` set | Activation value found **once** in the Spark event log |
| `noRole`, `execRole` (redaction) | daemon redaction pattern `(?i)secret\|password\|token\|access[.]?key\|(?i:helix)` | Event log shows `"spark.executorEnv.HELIX_LICENSE":"*********(redacted)"`; value found 0 times; not in driver output |

Conclusions:

1. **S6 is confirmed.** Every executor JVM runs the license check and, under today's rule, takes a process slot. A
   cluster run would exhaust a process limit, as the design predicted (section 15.3).
2. The CWDI-268 executor role fixes it: executors verify and take no slot.
3. The `plugin.spark-engine` check is enforced on the executors.
4. Spark's default redaction does **not** hide the activation. The daemon's added `(?i:helix)` term does (CWDI-271).
   The Spark 4.0.1 default pattern was read from the `spark-core` jar: `(?i)secret|password|token|access[.]?key`.

What this does not show: a full PDI driver bundle on a cluster (that is S1a, CWDI-346), the Spark UI (disabled here;
it uses the same redaction as the event log), or YARN, Kubernetes and Databricks.

## How to run it

```bash
export LICENSE_TARGET=<pentaho-kettle checkout with CWDI-268>/license/target   # after: mvn -pl license package
export S6_WORK=/tmp/s6
# 1. classpath of pdi-engine-spark (Spark 4.0.1 and Scala 2.13), and a SPARK_HOME made of those jars
(cd <spark-execution> && mvn -o -q -pl pdi-engine-spark dependency:build-classpath -Dmdep.outputFile=$S6_WORK/cp.txt)
mkdir -p $S6_WORK/sparkhome/jars $S6_WORK/shared $S6_WORK/out
for j in $(tr ':' '\n' < $S6_WORK/cp.txt); do ln -sf "$j" $S6_WORK/sparkhome/jars/; done
echo "Spark 4.0.1" > $S6_WORK/sparkhome/RELEASE
# 2. compile, write the test activation, package the job
CP="$LICENSE_TARGET/kettle-license-*.jar:$LICENSE_TARGET/test-classes"
javac --release 17 -cp "$(echo $CP):$(cat $S6_WORK/cp.txt)" -d $S6_WORK/out src/S6Job.java src/Unz.java src/org/pentaho/di/license/S6Gen.java
java -cp "$S6_WORK/out:$(echo $CP)" org.pentaho.di.license.S6Gen $S6_WORK/shared/activation.txt      # add "nospark" for the no-entitlement case
(cd $S6_WORK/out && jar cf $S6_WORK/shared/s6.jar S6Job*.class)
# 3. scenarios
./run.sh noRole ""
./run.sh execRole "-Dhelix.license.role=SPARK_EXECUTOR"
# 4. check the event log (zstd) for the activation value
f=$(find $S6_WORK/events-execRole -name 'events_*.zstd'); java -cp "$S6_WORK/out:$(tr ':' '\n' < $S6_WORK/cp.txt | grep zstd-jni)" Unz $f | grep -c -F "$(cat $S6_WORK/shared/activation.txt)"
```

`run.sh` expects the kettle-license jar name `kettle-license-9.4.0.0-SNAPSHOT.jar`; change it for another version.
