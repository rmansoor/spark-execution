#!/bin/bash
# Runs the S2 sample through Pan and the daemon (see setup.sh), checks the Parquet it wrote to MinIO, then checks
# that a driver without the token, or with a wrong one, is refused.
# Usage: run.sh            prints PASS or FAIL per check; the exit code is the number of failed checks
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
E="${E2E_DIR:-$HOME/s2-local}"
BASH5="${BASH5:-$(command -v /opt/homebrew/bin/bash || command -v bash)}"
export SPARK_HOME="$E/spark-4.0.1"
D="$E/bundle/data-integration/spark-execution-daemon"
CFG="$D/config/application.properties"
LOG="$D/logs/daemon.log"
fails=0
check() { if [ "$1" = 0 ]; then echo "PASS  $2"; else echo "FAIL  $2"; fails=$((fails+1)); fi; }

# the daemon, on 53000 (Pan) and 53001 (wss, drivers)
cd "$D"
"$BASH5" ./daemon.sh stop >/dev/null 2>&1
for i in $(seq 1 30); do lsof -nP -iTCP:53000 -sTCP:LISTEN >/dev/null || break; sleep 2; done
nohup "$BASH5" ./daemon.sh start > "$E/daemon-start.log" 2>&1 < /dev/null &
for i in $(seq 1 45); do lsof -nP -iTCP:53001 -sTCP:LISTEN >/dev/null && break; sleep 2; done
lsof -nP -iTCP:53001 -sTCP:LISTEN >/dev/null; check $? "daemon listens on 53001 (wss)"

# 1. the sample through Pan: CSV, filter amount > 50, Parquet to s3a://s2-local/<run>
RUN="out-$(date +%s)"
LIC=$(grep '^# licence: ' "$CFG" | tail -1 | cut -c12-)
cd "$E/data-integration"
KETTLE_HOME="$E/kettle-home" PENTAHO_DI_JAVA_OPTIONS="-Xmx2g -DPENTAHO_METASTORE_FOLDER=$E/metastore -Dhelix.license.file=$LIC" \
  ./pan.sh -file="$HERE/s2.ktr" -runconfig=s2 -level=Basic -param:INPUT_FILE="$HERE/s2-in.csv" \
  -param:OUTPUT_PATH="s3a://s2-local/$RUN" > "$E/pan.log" 2>&1
check $? "Pan finished the run (exit code 0; log $E/pan.log)"
grep -q 'Write Parquet' "$E/pan.log"; check $? "step status and log came back to Pan"

# 2. the Parquet on MinIO: the 3 rows over 50
# the s3a settings in an owner-only properties file, so the credentials are not on a command line
(umask 077; grep '^spark.hadoop.fs.s3a' "$CFG" > "$E/secrets/s3a.conf")
OUT=$("$SPARK_HOME/bin/spark-sql" --master 'local[1]' --properties-file "$E/secrets/s3a.conf" -S \
  -e "SELECT id, name, amount FROM parquet.\`s3a://s2-local/$RUN.parquet\` ORDER BY id" 2>/dev/null | tr '\t' ',')
echo "$OUT"
[ "$(echo "$OUT" | tr '\n' ';')" = "2,bravo,75;4,delta,99;5,echo,51;" ]; check $? "Parquet on s3a://s2-local/$RUN.parquet holds the 3 rows"

# 3. a driver without the token, and one with a wrong token: the daemon refuses their driver messages
B="$E/bundle/data-integration"
CP="$SPARK_HOME/jars/*:$(ls "$B"/plugins/spark-execution-plugin/pdi-spark-driver-*.jar | head -1)"
ARGS=(req-forged wss://localhost:53001/execution keytabLocation= kerberosPrincipal= driver.security.keytabLocation=null
  driver.security.principal=null disableProxyUser=false driverWebsocketMaxMessageBufferSize=2097152
  driverMaxLivingTimeout=60000 driverMaxIdleTimeout=30000 maxRequestThreads=-1 driver.firstRequest.timeout=15000
  driver.session.monitor.time.interval=5000)
for case in none wrong; do
  before=$(grep -c 'Refused driver messages' "$LOG" 2>/dev/null || true)
  TOKEN=""; [ "$case" = wrong ] && TOKEN="not-the-token"
  env -u PDI_DAEMON_TOKEN PDI_DAEMON_CA="$E/tls/ca.pem" ${TOKEN:+PDI_DAEMON_TOKEN=$TOKEN} \
    "${JAVA_HOME:-$(/usr/libexec/java_home -v 17)}/bin/java" -Dpdi.isolated.folders="$B/lib:$B/plugins/spark-execution-plugin:$B/plugins/spark-execution-plugin/lib" \
    -DKETTLE_HOME=/tmp '-Dspark.master=local[1]' -Dhelix.license.file="$LIC" \
    --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
    --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
    -cp "$CP" com.crosswalkdata.di.engine.spark.driver.IsolatedDriverMain "${ARGS[@]}" > "$E/forged-$case.log" 2>&1
  sleep 2
  after=$(grep -c 'Refused driver messages' "$LOG" 2>/dev/null || true)
  [ "${after:-0}" -gt "${before:-0}" ]; check $? "a driver with $case token is refused (daemon log)"
done
grep -qF "$(cat "$E/secrets/driver-token")" "$LOG" "$E/pan.log" "$E"/forged-*.log; [ $? = 1 ]
check $? "the token is in no log"
echo "failed: $fails"
exit $fails
