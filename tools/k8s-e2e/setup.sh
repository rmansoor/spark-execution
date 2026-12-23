#!/bin/bash
# Builds a local kind cluster and a daemon setup that runs PDI transformations on Spark executors in Kubernetes.
# Client mode: the daemon and the Spark driver run on this machine, executors run as pods.
# Needs: Docker Desktop, kind, kubectl, bash 4.3+ (daemon.sh), JDK 17 or 21, Maven offline repo with the
# PDI 11.1 client zip (org/pentaho/di/pdi-ce/11.1.0.0-SNAPSHOT), and a built spark-execution (mvn install).
set -euo pipefail
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"   # docker, kubectl from Docker Desktop
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
E="${E2E_DIR:-$HOME/k8s-e2e}"
MODE="${MODE:-client}"   # client: driver on this machine; cluster: driver in a pod
case "$MODE" in client|cluster) ;; *) echo "MODE must be client or cluster" >&2; exit 1;; esac
VER=11.1.0.0-SNAPSHOT
mkdir -p "$E"/{bundle,hadoop-conf,kettle-home,output,"metastore/metastore/pentaho/Spark Run Configuration"}
chmod 777 "$E/output"   # the driver pod user (uid 185) writes results here in cluster mode
cd "$E"

# 0. stop a daemon from an earlier setup: re-extracting the bundle removes its PID file
D="$E/bundle/data-integration/spark-execution-daemon"
[ -x "$D/daemon.sh" ] && (cd "$D" && SPARK_HOME="$E/spark-4.0.1" "${BASH5:-$(command -v /opt/homebrew/bin/bash || command -v bash)}" ./daemon.sh stop >/dev/null 2>&1 || true)

# 1. PDI 11.1 client plus the Spark add-on, then the driver bundle (spark-app-builder)
[ -d data-integration ] || unzip -q "$HOME/.m2/repository/org/pentaho/di/pdi-ce/$VER/pdi-ce-$VER.zip"
unzip -q -o "$REPO/assemblies/addon-assembly/target/pdi-ee-client-spark-execution-addon-$VER.zip"
chmod +x data-integration/*.sh data-integration/spark-execution-daemon/daemon.sh
# Without --metaStoreLocation and --sharedObjectsLocation the bundle holds an empty metastore
(cd data-integration && KETTLE_HOME="$E/kettle-home" ./spark-app-builder.sh -o "$E/bundle")
(cd bundle && rm -rf data-integration && unzip -q -o pdi-spark-driver.zip)

# 2. Spark distribution for spark-submit on this machine, taken from the official image
docker pull apache/spark:4.0.1
[ -d spark-4.0.1 ] || { docker create --name sparkcp apache/spark:4.0.1 >/dev/null; docker cp sparkcp:/opt/spark spark-4.0.1; docker rm sparkcp >/dev/null; }

# 3. kind cluster, service account for the driver pod, and the PDI Spark image (assemblies/k8s-image)
# The node mounts $E/output at /e2e-output, so a driver pod (cluster mode) can write results that show up here.
printf '%s\n' 'kind: Cluster' 'apiVersion: kind.x-k8s.io/v1alpha4' 'nodes:' '- role: control-plane' '  extraMounts:' \
  "  - hostPath: $E/output" '    containerPath: /e2e-output' > kind-config.yaml
if kind get clusters | grep -qx pdi-spark; then
  docker inspect pdi-spark-control-plane --format '{{range .Mounts}}{{.Source}} {{end}}' | grep -q "$E/output" || {
    echo "kind cluster pdi-spark exists without the $E/output mount; delete it (kind delete cluster --name pdi-spark) and rerun" >&2
    exit 1; }
else
  kind create cluster --name pdi-spark --config kind-config.yaml --wait 120s
fi
K="kubectl --context kind-pdi-spark"
$K get ns pdi-spark >/dev/null 2>&1 || $K create namespace pdi-spark
$K -n pdi-spark get sa spark >/dev/null 2>&1 || $K -n pdi-spark create serviceaccount spark
$K -n pdi-spark get rolebinding spark-edit >/dev/null 2>&1 || \
  $K -n pdi-spark create rolebinding spark-edit --clusterrole=edit --serviceaccount=pdi-spark:spark
"$REPO/assemblies/k8s-image/build-image.sh" "$E/bundle" pdi-spark:11.1
kind load docker-image pdi-spark:11.1 --name pdi-spark

# 4. daemon configuration
API=$(kubectl config view --minify --context kind-pdi-spark -o jsonpath='{.clusters[0].cluster.server}')
CFG=bundle/data-integration/spark-execution-daemon/config
python3 - "$CFG" "$E" "$API" "$HERE/daemon-k8s.properties" "$HERE/daemon-k8s-$MODE.properties" <<'PY'
import re, sys
cfg, e, api, extra, mode_extra = sys.argv[1:]
s = open(cfg + '/application.properties.template').read()
def setp(k, v):
    global s
    p = re.compile(r'^' + re.escape(k) + r'=.*$', re.M)
    s = p.sub(lambda m: k + '=' + v, s, count=1) if p.search(s) else s + '\n' + k + '=' + v + '\n'
setp('hadoopConfDir', e + '/hadoop-conf'); setp('sparkHome', e + '/spark-4.0.1')
setp('sparkApp', e + '/bundle/data-integration'); setp('spark.master', 'k8s://' + api)
setp('spark.executor.cores', '1'); setp('spark.driver.memory', '2g'); setp('archiveDirNameMetastore', '')
for k in ('archivePdiMetastore', 'archivePdiExecutor', 'spark.archives'):
    s = re.sub(r'^' + re.escape(k) + r'=.*$', '#' + k + '=', s, flags=re.M)
overrides = open(extra).read() + '\n' + open(mode_extra).read()
for line in overrides.splitlines():
    if line.strip() and not line.startswith('#') and '=' in line:
        k, v = line.split('=', 1)
        s = re.sub(r'^' + re.escape(k) + r'=.*$', '#' + k + '= (set below)', s, flags=re.M)
s += '\n# ---- kind end-to-end settings ----\n' + overrides.replace('@BUNDLE@', e + '/bundle')
open(cfg + '/application.properties', 'w').write(s)
PY

# 5. a Spark run configuration named "kind", in a private metastore (not ~/.pentaho)
M="metastore/metastore/pentaho/Spark Run Configuration"
printf '%s\n' '<?xml version="1.0" encoding="UTF-8"?>' '<data-type><name>Spark Run Configuration</name><description>Defines an spark run configuration</description></data-type>' > "$M/.type.xml"
cat > "$M/kind.xml" <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<element><id>kind</id><value></value><type>String</type><children>
<child><id>schema</id><value>http://</value><type>String</type></child>
<child><id>name</id><value>kind</value><type>String</type></child>
<child><id>description</id><value>Local kind cluster</value><type>String</type></child>
<child><id>url</id><value>127.0.0.1:53000</value><type>String</type></child>
</children><name>kind</name><security><owner/><owner-permissions-list/></security></element>
XML
echo "Ready in $E ($MODE mode). Next: E2E_DIR=$E $HERE/run.sh"
