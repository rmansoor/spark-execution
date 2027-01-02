#!/bin/bash
# S3 (CWDI-263) locally. $1 = classic | connect | build
#   classic: local-cluster (separate executor JVMs), Kettle jars shipped with spark.jars
#   connect: a local Spark Connect server; the client has no SparkContext and uploads the jars as artifacts
#            (the nearest local stand-in for Databricks standard access mode)
# Needs: SPARK_HOME (a Spark 4.0.1 distribution), PDI_LIB (data-integration/lib of PDI 3.x), LICENSE_FILE.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W=${S3_WORK:-/tmp/s3}
: "${SPARK_HOME:?}" "${PDI_LIB:?}" "${LICENSE_FILE:?}"
JAVA=${JAVA_HOME:-$(/usr/libexec/java_home -v 17)}/bin
# Kettle for the probe: core and engine plus what RowMeta/ValueMeta and KettleClientEnvironment load
PDI_CLASSES=${PDI_CLASSES:-$PDI_LIB/../classes}   # plugin XMLs; on standard compute libraries must be jars
KETTLE="$W/pdi-classes.jar,"$(ls "$PDI_LIB"/{kettle-core,kettle-engine,kettle-license,pdi-engine-api,commons-lang3,commons-vfs2,commons-io,commons-codec,guava,jackson-core,jackson-databind,jackson-annotations,commons-collections4,helix-plugin-core,pentaho-encryption-support}-[0-9]*.jar 2>/dev/null | paste -sd, -)

build() {
  rm -rf "$W/classes" && mkdir -p "$W/classes" "$W/in"
  # only the plugin XML and product properties: PDI's log4j2.xml would replace the runtime's logging setup
  "$JAVA/jar" cf "$W/pdi-classes.jar" -C "$PDI_CLASSES" kettle-password-encoder-plugins.xml \
    -C "$PDI_CLASSES" pdi-product.properties
  "$JAVA/javac" --release 17 -proc:none -d "$W/classes" -cp "$SPARK_HOME/jars/*:$(ls "$SPARK_HOME"/jars/connect-repl/spark-connect-client-jvm_*.jar):${KETTLE//,/:}" "$HERE/src/com/crosswalkdata/s3/S3Job.java" || exit 1
  (cd "$W/classes" && "$JAVA/jar" cf "$W/s3.jar" .)
  cp "$HERE/../s2-local/s2-in.csv" "$W/in/"
  mkdir -p "$W/loader" && cp ${KETTLE//,/ } "$W/loader/"
}

OPENS="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED \
 --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
 --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED"

case "${1:-}" in
  build) build ;;
  classic)
    build; rm -rf "$W/out-classic" "$W/report-classic"
    SPARK_LOCAL_IP=127.0.0.1 SPARK_SCALA_VERSION=2.13 "$JAVA/java" $OPENS -Dhelix.license.file="$LICENSE_FILE" \
      -cp "$W/s3.jar:$SPARK_HOME/jars/*:${KETTLE//,/:}" \
      -Dspark.master="local-cluster[1,1,1024]" -Dspark.home="$SPARK_HOME" -Dspark.driver.host=127.0.0.1 \
      -Dspark.jars="$W/s3.jar,$KETTLE" -Dspark.ui.enabled=false \
      -Dspark.executor.extraJavaOptions="$OPENS -Dhelix.license.file=$LICENSE_FILE" \
      com.crosswalkdata.s3.S3Job "$W/in/s2-in.csv" "$W/out-classic" "$W/report-classic" "$W/loader" > "$W/classic.log" 2>&1
    echo "exit=$?"; grep -E "^(PASS|FAIL) " "$W/classic.log" ;;
  connect)
    build; rm -rf "$W/out-connect" "$W/report-connect"
    SPARK_LOCAL_IP=127.0.0.1 "$SPARK_HOME/sbin/stop-connect-server.sh" >/dev/null 2>&1
    SPARK_LOCAL_IP=127.0.0.1 JAVA_HOME=${JAVA%/bin} "$SPARK_HOME/sbin/start-connect-server.sh" --master "local[2]" \
      --conf spark.driver.extraJavaOptions="-Dhelix.license.file=$LICENSE_FILE" >/dev/null
    for i in $(seq 1 60); do nc -z 127.0.0.1 15002 2>/dev/null && break; sleep 1; done
    CLIENT=$(ls "$SPARK_HOME"/jars/connect-repl/spark-connect-client-jvm_*.jar)
    SPARK_REMOTE="sc://127.0.0.1:15002/;use_ssl=false" "$JAVA/java" $OPENS -Dhelix.license.file="$LICENSE_FILE" \
      -cp "$W/s3.jar:$CLIENT:$SPARK_HOME/jars/*:${KETTLE//,/:}" \
      \
      com.crosswalkdata.s3.S3Job "$W/in/s2-in.csv" "$W/out-connect" "$W/report-connect" "$W/loader" "$W/s3.jar,$KETTLE" > "$W/connect.log" 2>&1
    echo "exit=$?"; grep -E "^(PASS|FAIL) " "$W/connect.log"
    SPARK_LOCAL_IP=127.0.0.1 "$SPARK_HOME/sbin/stop-connect-server.sh" >/dev/null 2>&1 ;;
  *) echo "usage: $0 build|classic|connect" >&2; exit 2 ;;
esac
