# Building and running on PDI 10.1

Kettle on Spark targets PDI 10.1: the crosswalk-data/pentaho-kettle line `10.1-jdk21-cve`, released by
crosswalk-data/pdi-build. It runs on Java 17 and 21.

## Build

```
GITHUB_TOKEN=<token with read:packages> mvn install \
  -Dpdi.test.license.file=<pentaho-kettle>/license/src/test/resources/org/pentaho/di/license/dev-unbound.helixact
```

- **Artifacts** come from GitHub Packages (repository id `github-pdi` in `~/.m2/settings.xml`, password
  `${env.GITHUB_TOKEN}`).
- **Licence for tests:** PDI 10.1 checks for a licence in `KettleEnvironment.init`, so tests need one. The
  `pdi-test-license` profile passes it as `helix.license.file` when `pdi.test.license.file` is set. The development
  licence stays in the private PDI repository and is not copied here.
- **Versions:** `pdi.version` is the release (2.1.0). The root POM lists each Pentaho artifact's version from
  `org.pentaho:pdi-release-bom:2.1.0`. The release's parents (2.0.0) pin every Pentaho artifact to 2.0.0, so an
  imported BOM would not win.
- **Hooks:** `pdi.hooks.version` is used for kettle-core, kettle-engine, kettle-ui-swt and engine-configuration,
  which need the plugin hooks of CWDI-422 (branch `feature/ael-plugin-hooks` of crosswalk-data/pentaho-kettle). Until
  pdi-build releases that branch, build it locally (`mvn install -DskipTests -pl core,engine,ui,plugins/engine-configuration/api,plugins/engine-configuration/impl`)
  and keep the default `10.1.0.0-SNAPSHOT`. After the release, set it to that release.

## What changed for 10.1

- **PDI hooks (CWDI-422, in PDI itself):**
  - `TransFactory` and `DefaultTransFactoryManager`: Spoon, Pan and the Transformation job entry create the
    transformation through the engine of its run configuration.
  - `RunConfigurationProviderFactory`: a plugin adds a run configuration type.
  - Pan gets a `-runconfig` option.
  - `pdi-engine-configuration-api` is in `data-integration/lib`.
- **PDI compatibility check:** without the hooks, `PdiCompatibilityCheck` (a lifecycle plugin) logs one message at
  start-up that names the missing classes.
- **WebSocket codecs:** pdi-engine-api 2.1.0 encodes with javax.websocket. The client, daemon and driver use
  jakarta.websocket, so `com.pentaho.di.engine.spark.remote.MessageEncoder/MessageDecoder` write the same text.
- **API differences:**
  - No `Bowl` in PDI 10.1.
  - `Repository.read*SharedObjects` return `SharedObjects`.
  - `StopMessage.Builder.result(...)` instead of `status(...)`.
  - The engine-configuration API is part of impl in stock 10.1, and is the separate api module with the hooks.
- **Text file input and output:** in PDI 10.1 they still have a client-side `resolve()` that opens every path
  through PDI VFS (also s3a, gs, abfss, hdfs). The converter skips it for these two steps (security fix SF-2). The
  driver translates pvfs, hc and s3 paths itself.
- **Dependencies:**
  - Log4j 2.25.5, commons-compress 1.28.0 and SLF4J 2.0.12 are managed in the root POM. The 2.0.0 parents manage
    older versions that do not work together.
  - The servlet API is 5.0.0, as Spark 4.0.1 ships it.
  - The daemon, a standalone Spring Boot 3 application, keeps the library versions it was tested with on PDI 11.1
    (Tomcat 10.1, Jackson, Spring) in its own dependencyManagement.
  - HttpClient 5 and jakarta.websocket-client-api are now explicit, because PDI 11.1 brought them in.

## Tests on PDI 10.1

All modules pass, apart from the 8 `KubernetesSparkUtilsTest` failures that fail the same way on PDI 11.1. The
counts are: spark-step-capabilities 8, core 71, lakehouse-steps 6, pdi-engine-spark 222, pdi-spark-driver 70,
pdi-spark-engine-operations 374, pdi-websocket-daemon 1274.

## Open

- **pdi-build release:** a release with CWDI-422, after which `pdi.hooks.version` moves to it.
- **Kubernetes image:** a new image from the PDI 10.1 client, then the end-to-end and benchmark runs again.
- **Driver class path:**
  - PDI 10.1's `lib` has slf4j-api 1.7.12 and Spark has 2.0.16. Check which one the driver uses.
  - PDI 10.1 needs a licence on the driver and executors (`helix.license.file`), the same check as in tests.
- **Tyrus in `lib`:** PDI 10.1's `data-integration/lib` already has tyrus-standalone-client 1.13.1 (javax). The addon
  adds 2.2.0 (jakarta) next to it, and both use the `org.glassfish.tyrus` packages. Check this in Spoon before
  release.
