#!/bin/bash
# CWDI-322: runs taxi-csv-native.ktr and taxi-csv-generic.ktr (cluster mode) and reports time and the driver's peak
# JVM heap from Spark's event log. Needs setup.sh (MODE=cluster), configure.sh and make-ktrs.py first.
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
E="${E2E_DIR:-$HOME/k8s-e2e}"
RD="${RD:-$HOME/k8s-realdata}"
CFG="$E/bundle/data-integration/spark-execution-daemon/config/application.properties"
sed -i.bak '/^# ---- benchmark ----$/,/^# ---- end benchmark ----$/d' "$CFG" && rm -f "$CFG.bak"
cat >> "$CFG" <<CONF
# ---- benchmark ----
spark.eventLog.enabled=true
spark.eventLog.dir=file:///e2e-output/events
spark.eventLog.compress=false
spark.eventLog.logStageExecutorMetrics=true
# the benchmark file is read from the kind node's /e2e-output on the driver and on the executors
spark.kubernetes.executor.volumes.hostPath.out.mount.path=/e2e-output
spark.kubernetes.executor.volumes.hostPath.out.options.path=/e2e-output
# ---- end benchmark ----
CONF
mkdir -p "$E/output/events" "$E/output/data" && chmod 777 "$E/output/events" "$E/output/data"
# ROWS: number of trips to read (default: all of March 2024, 3,582,607)
SRC="$RD/upload/trips-2024-03.csv"
NAME="trips-2024-03${ROWS:+-$ROWS}.csv"
[ -s "$E/output/data/$NAME" ] || { if [ -n "${ROWS:-}" ]; then head -n $(( ROWS + 1 )) "$SRC"; else cat "$SRC"; fi; } > "$E/output/data/$NAME"
P="$E/kettle-home/.kettle/kettle.properties"
sed -i.bak '/^CSV_TRIPS=/d' "$P" && rm -f "$P.bak"
echo "CSV_TRIPS=/e2e-output/data/$NAME" >> "$P"
echo "input: $NAME, $(( $(wc -l < "$E/output/data/$NAME") - 1 )) rows"
for variant in native generic; do
  before=$(ls "$E/output/events" | sort)
  S=$(date +%s)
  "$HERE/../run.sh" "$RD/ktr/taxi-csv-$variant.ktr" > "$E/bench-$variant.out" 2>&1
  rc=$(grep -o 'pan exit code: [0-9]*' "$E/bench-$variant.out" | grep -o '[0-9]*$')
  wall=$(( $(date +%s) - S ))
  log=$(comm -13 <(echo "$before") <(ls "$E/output/events" | sort) | tail -1)
  heap=$(grep -rh '"Executor ID":"driver"' "$E/output/events/$log" 2>/dev/null | grep '"Executor Metrics"'  | grep -o '"JVMHeapMemory":[0-9]*' \
    | cut -d: -f2 | sort -n | tail -1)
  echo "$variant: pan exit $rc, wall ${wall}s, driver peak heap $(( ${heap:-0} / 1048576 )) MB (event log $log)"
done
