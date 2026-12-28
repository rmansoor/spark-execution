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
docker run -d --name yarn-e2e --hostname localhost -p 8032:8032 -p 8030:8030 -p 8031:8031 -p 8088:8088 \
  -v "$W:$W" -v "$E:$E" yarn-e2e:3.4.1 >/dev/null
for i in $(seq 1 30); do curl -sf http://localhost:8088/ws/v1/cluster/nodes | grep -q RUNNING && break; sleep 3; done
echo "YARN up: http://localhost:8088"
