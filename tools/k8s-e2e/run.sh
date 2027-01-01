#!/bin/bash
# Starts the daemon (detached) and runs a transformation on the kind cluster through Pan.
# Usage: run.sh [file.ktr]   (default: the test transformation next to this script)
set -uo pipefail
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"   # kubectl from Docker Desktop
HERE="$(cd "$(dirname "$0")" && pwd)"
E="${E2E_DIR:-$HOME/k8s-e2e}"
KTR="${1:-$HERE/k8s-e2e.ktr}"
MODE=$(grep '^spark.submit.deployMode=' "$E/bundle/data-integration/spark-execution-daemon/config/application.properties" | tail -1 | cut -d= -f2)
# where the transformation writes result.csv: this machine (client mode) or the driver pod's mount (cluster mode)
OUT_PARAM="$E/output"; [ "$MODE" = cluster ] && OUT_PARAM=/e2e-output
# a configuration can name the folder itself (YARN cluster mode: the container mounts $E/output at the same path)
CFG_OUT=$(grep '^# output: ' "$E/bundle/data-integration/spark-execution-daemon/config/application.properties" | tail -1 | cut -c11-)
[ -n "$CFG_OUT" ] && OUT_PARAM="$CFG_OUT"
BASH5="${BASH5:-$(command -v /opt/homebrew/bin/bash || command -v bash)}"
export SPARK_HOME="$E/spark-4.0.1"
kubectl --context kind-pdi-spark -n pdi-spark delete pods --all --wait=false >/dev/null 2>&1
cd "$E/bundle/data-integration/spark-execution-daemon"
"$BASH5" ./daemon.sh stop >/dev/null 2>&1
# the stopped daemon needs a few seconds to let go of its port: wait up to 60 s before calling it another daemon
for i in $(seq 1 30); do lsof -nP -iTCP:53000 -sTCP:LISTEN >/dev/null || break; sleep 2; done
if lsof -nP -iTCP:53000 -sTCP:LISTEN >/dev/null; then
  echo "Port 53000 is still in use (another daemon?): $(lsof -nP -t -iTCP:53000 -sTCP:LISTEN | tr '\n' ' ')" >&2
  exit 2
fi
nohup "$BASH5" ./daemon.sh start > "$E/daemon-start.log" 2>&1 < /dev/null &
for i in $(seq 1 30); do lsof -nP -iTCP:53000 -sTCP:LISTEN >/dev/null && break; sleep 2; done
rm -f "$E"/output/result*
cd "$E/data-integration"
LIC=$(grep '^# licence: ' "$E/bundle/data-integration/spark-execution-daemon/config/application.properties" | tail -1 | cut -c12-)
export KETTLE_HOME="$E/kettle-home" PENTAHO_DI_JAVA_OPTIONS="-Xmx2g -DPENTAHO_METASTORE_FOLDER=$E/metastore -Dhelix.license.file=$LIC"
# -runconfig: PDI 3.x's Pan option (CWDI-422); PDI 11.1 calls it -runConfig
./pan.sh -file="$KTR" -runconfig=kind -level=Basic -param:OUTPUT_DIR="$OUT_PARAM" > "$E/pan.log" 2>&1
rc=$?
echo "mode: $MODE, pan exit code: $rc (log: $E/pan.log, daemon log: $E/bundle/data-integration/spark-execution-daemon/logs/daemon.log)"
kubectl --context kind-pdi-spark -n pdi-spark get pods
[ -f "$E/output/result.csv" ] && cat "$E/output/result.csv"
exit $rc
