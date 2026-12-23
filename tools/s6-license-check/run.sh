#!/bin/bash
# $1 = scenario name, $2 = executor extraJavaOptions
set -u
S=${S6_WORK:-/tmp/s6}; L=${LICENSE_TARGET:?set LICENSE_TARGET to kettle-license/target of the CWDI-268 build}
rm -rf $S/slots-$1 $S/kh-$1 $S/events-$1; mkdir -p $S/slots-$1 $S/kh-$1 $S/events-$1
ACT=$(cat $S/shared/activation.txt)
SPARK_HOME=$S/sparkhome SPARK_SCALA_VERSION=2.13 SPARK_LOCAL_IP=127.0.0.1 java -Dspark.driver.host=127.0.0.1 -Dspark.driver.bindAddress=127.0.0.1 --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  -cp "$S/out:$(cat $S/cp.txt)" \
  -Dspark.master="local-cluster[2,2,1024]" -Dspark.home=$S/sparkhome -Dspark.test.home=$S/sparkhome \
  -Dspark.jars=$L/kettle-license-9.4.0.0-SNAPSHOT.jar,$S/shared/s6.jar \
  -Dspark.executorEnv.HELIX_LICENSE="$ACT" \
  -Dspark.executorEnv.HELIX_LICENSE_SLOTS=$S/slots-$1 \
  -Dspark.executorEnv.KETTLE_HOME=$S/kh-$1 \
  -Dspark.executor.extraJavaOptions="--add-opens=java.base/sun.nio.ch=ALL-UNNAMED $2" \
  -Dspark.redaction.regex='(?i)secret|password|token|access[.]key|(?i:helix)' \
  -Dspark.eventLog.enabled=true -Dspark.eventLog.dir=file://$S/events-$1 \
  -Dspark.ui.enabled=false \
  S6Job > $S/$1.log 2>&1
echo "exit=$?"
grep -E "^(OK|FAIL) " $S/$1.log
