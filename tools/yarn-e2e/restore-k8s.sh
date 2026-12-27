#!/bin/bash
# Puts the Kubernetes daemon config back (see configure.sh) and stops the YARN container.
E="${E2E_DIR:-$HOME/k8s-e2e}"; CFG="$E/bundle/data-integration/spark-execution-daemon/config"
[ -f "$CFG/application.properties.k8s" ] && mv "$CFG/application.properties.k8s" "$CFG/application.properties"
/Applications/Docker.app/Contents/Resources/bin/docker rm -f yarn-e2e >/dev/null 2>&1 || true
echo "Kubernetes config restored; YARN container removed"
