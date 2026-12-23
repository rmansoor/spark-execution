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
# COPIES=n: read a folder with n hard links to each of the Jan-Mar 2024 files instead (about 0.5 GB per copy, no
# extra disk). Only the native step reads a folder, so use it with VARIANTS=native.
SRC="$RD/upload/trips-2024-03.csv"
if [ -n "${COPIES:-}" ]; then
  NAME="trips-x$COPIES"
  mkdir -p "$E/output/data/$NAME"
  for m in 01 02 03; do for i in $(seq 1 "$COPIES"); do
    [ -e "$E/output/data/$NAME/trips-2024-$m-$i.csv" ] || ln "$RD/upload/trips-2024-$m.csv" "$E/output/data/$NAME/trips-2024-$m-$i.csv"
  done; done
  echo "input: $NAME, $(du -shL "$E/output/data/$NAME" | cut -f1), $(( ( $(cat "$RD"/upload/trips-2024-0[1-3].csv | wc -l) - 3 ) * COPIES )) rows"
else
  NAME="trips-2024-03${ROWS:+-$ROWS}.csv"
  [ -s "$E/output/data/$NAME" ] || { if [ -n "${ROWS:-}" ]; then head -n $(( ROWS + 1 )) "$SRC"; else cat "$SRC"; fi; } > "$E/output/data/$NAME"
  echo "input: $NAME, $(( $(wc -l < "$E/output/data/$NAME") - 1 )) rows"
fi
P="$E/kettle-home/.kettle/kettle.properties"
sed -i.bak '/^CSV_TRIPS=/d' "$P" && rm -f "$P.bak"
echo "CSV_TRIPS=/e2e-output/data/$NAME" >> "$P"
for variant in ${VARIANTS:-native generic}; do
  before=$(ls "$E/output/events" | sort)
  S=$(date +%s)
  "$HERE/../run.sh" "$RD/ktr/taxi-csv-$variant.ktr" > "$E/bench-$variant.out" 2>&1
  rc=$(grep -o 'pan exit code: [0-9]*' "$E/bench-$variant.out" | grep -o '[0-9]*$')
  # Pan can exit 0 when the daemon ends the run (for example when the driver never connects)
  grep -q -E 'Finalizing execution: .*(Expired|Error|Fail)' "$E/pan.log" && rc="$rc, FAILED: $(grep -o 'Finalizing execution: .*' "$E/pan.log" | tail -1)"
  wall=$(( $(date +%s) - S ))
  log=$(comm -13 <(echo "$before") <(ls "$E/output/events" | sort) | tail -1)
  [ -n "$log" ] || { echo "$variant: pan exit $rc, wall ${wall}s, no new event log"; continue; }
  heap=$(grep -rh '"Executor ID":"driver"' "$E/output/events/$log" 2>/dev/null | grep '"Executor Metrics"'  | grep -o '"JVMHeapMemory":[0-9]*' \
    | cut -d: -f2 | sort -n | tail -1)
  echo "$variant: pan exit $rc, wall ${wall}s, driver peak heap $(( ${heap:-0} / 1048576 )) MB (event log $log)"
done
