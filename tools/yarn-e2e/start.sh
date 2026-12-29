#!/bin/bash
# Builds and starts the single-node YARN container. YARN_DIR is mounted at the same path, E2E_DIR too (the bundle).
set -euo pipefail
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"
HERE="$(cd "$(dirname "$0")" && pwd)"; W="${YARN_DIR:?set YARN_DIR}"; E="${E2E_DIR:-$HOME/k8s-e2e}"
U=https://archive.apache.org/dist/hadoop/common/hadoop-3.4.1; T=hadoop-3.4.1-lean.tar.gz
mkdir -p "$W"
[ -f "$W/$T" ] || curl -sf -o "$W/$T" "$U/$T"
[ "$(curl -sf "$U/$T.sha512" | grep -oE '[0-9a-f]{128}' | head -1)" = "$(shasum -a 512 "$W/$T" | cut -d' ' -f1)" ] \
  || { echo "checksum mismatch for $W/$T" >&2; exit 1; }
cp "$W/$T" "$HERE/$T"; docker build -q -t yarn-e2e:3.4.1 "$HERE" >/dev/null; rm -f "$HERE/$T"
docker rm -f yarn-e2e >/dev/null 2>&1 || true
# HDFS=1: also a one-node HDFS (NameNode 9000 and 9870, DataNode 9866 and 9864)
HDFS_PORTS=(); [ "${HDFS:-0}" = 1 ] && HDFS_PORTS=(-p 9000:9000 -p 9870:9870 -p 9866:9866 -p 9864:9864)
docker run -d --name yarn-e2e --hostname localhost -e HDFS="${HDFS:-0}" -p 8032:8032 -p 8030:8030 -p 8031:8031 \
  -p 8088:8088 ${HDFS_PORTS[@]+"${HDFS_PORTS[@]}"} -v "$W:$W" -v "$E:$E" yarn-e2e:3.4.1 >/dev/null
for i in $(seq 1 30); do curl -sf http://localhost:8088/ws/v1/cluster/nodes | grep -q RUNNING && break; sleep 3; done
if [ "${HDFS:-0}" = 1 ]; then
  for i in $(seq 1 40); do docker exec yarn-e2e hdfs dfsadmin -fs hdfs://localhost:9000 -report 2>/dev/null \
    | grep -q "Live datanodes (1)" && break; sleep 3; done
  docker exec yarn-e2e hdfs dfs -fs hdfs://localhost:9000 -mkdir -p /user/spark/staging
  echo "HDFS up: hdfs://localhost:9000 (http://localhost:9870)"
fi
echo "YARN up: http://localhost:8088"
