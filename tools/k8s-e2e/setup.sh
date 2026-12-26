#!/bin/bash
# Builds a local kind cluster and a daemon setup that runs PDI transformations on Spark executors in Kubernetes.
# Client mode: the daemon and the Spark driver run on this machine, executors run as pods.
# Needs: Docker Desktop, kind, kubectl, bash 4.3+ (daemon.sh), JDK 17 or 21, a built spark-execution (mvn install),
# the gh CLI (it downloads the PDI client zip, GitHub release pdi-<PDI_VERSION> of crosswalk-data/pdi-build, unless
# PDI_ZIP names one) and LICENSE_FILE, a PDI activation file (*.helixact): PDI 3.x checks its licence in Pan, in the
# Spark driver and in every executor. The file is never copied into the image: setup stores it as the Kubernetes
# secret pdi-license, which driver and executor pods mount.
set -euo pipefail
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"   # docker, kubectl from Docker Desktop
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
E="${E2E_DIR:-$HOME/k8s-e2e}"
MODE="${MODE:-client}"   # client: driver on this machine; cluster: driver in a pod
case "$MODE" in client|cluster) ;; *) echo "MODE must be client or cluster" >&2; exit 1;; esac
PDI_VERSION="${PDI_VERSION:-3.0.0}"   # the PDI 3.x line (10.1 with the CWDI-422 plugin hooks)
LICENSE_FILE="$(cd "$(dirname "${LICENSE_FILE:?set LICENSE_FILE to a PDI activation file (*.helixact)}")" && pwd)/$(basename "$LICENSE_FILE")"
ADDON=$(ls "$REPO"/assemblies/addon-assembly/target/pdi-ee-client-spark-execution-addon-*.zip 2>/dev/null | head -1)
[ -n "$ADDON" ] || { echo "no add-on zip in $REPO/assemblies/addon-assembly/target: run mvn install first" >&2; exit 1; }
mkdir -p "$E"/{bundle,hadoop-conf,kettle-home,output,"metastore/metastore/pentaho/Spark Run Configuration"}
chmod 777 "$E/output"   # the driver pod user (uid 185) writes results here in cluster mode
cd "$E"

# 0. stop a daemon from an earlier setup: re-extracting the bundle removes its PID file
D="$E/bundle/data-integration/spark-execution-daemon"
[ -x "$D/daemon.sh" ] && (cd "$D" && SPARK_HOME="$E/spark-4.0.1" "${BASH5:-$(command -v /opt/homebrew/bin/bash || command -v bash)}" ./daemon.sh stop >/dev/null 2>&1 || true)

# 1. PDI client plus the Spark add-on, then the driver bundle (spark-app-builder). Another PDI version is replaced.
PDI_ZIP="${PDI_ZIP:-$E/pdi-ce-$PDI_VERSION.zip}"
[ -f "$PDI_ZIP" ] || gh release download "pdi-$PDI_VERSION" -R crosswalk-data/pdi-build -p "pdi-ce-$PDI_VERSION.zip" -D "$(dirname "$PDI_ZIP")"
[ "$(cat .pdi-version 2>/dev/null)" = "$PDI_VERSION" ] || { rm -rf data-integration; unzip -q "$PDI_ZIP"; echo "$PDI_VERSION" > .pdi-version; }
unzip -q -o "$ADDON"
# PDI 3.0.0's lib/ has Tyrus 1.13.1 (javax) next to the add-on's 2.2.0 (jakarta). Both have a class
# org.glassfish.tyrus.container.grizzly.client.GrizzlyContainerProvider; 1.13.1's loads first, and the client cannot open
# its WebSocket ("GrizzlyContainerProvider not a subtype"). Nothing else in PDI 3.x uses 1.13.1; until PDI drops it
# (pentaho-kettle 10.1-spark), remove it from this test copy, before spark-app-builder copies lib/ into the bundle.
rm -f data-integration/lib/tyrus-standalone-client-1.*.jar
chmod +x data-integration/*.sh data-integration/spark-execution-daemon/daemon.sh
# Without --metaStoreLocation and --sharedObjectsLocation the bundle holds an empty metastore
(cd data-integration && KETTLE_HOME="$E/kettle-home" PENTAHO_DI_JAVA_OPTIONS="-Dhelix.license.file=$LICENSE_FILE" \
  ./spark-app-builder.sh -o "$E/bundle")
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
# the licence for driver and executor pods (mounted at /etc/pdi-license, see daemon-k8s.properties)
$K -n pdi-spark create secret generic pdi-license --from-file=license.helixact="$LICENSE_FILE" \
  --dry-run=client -o yaml | $K apply -f - >/dev/null
"$REPO/assemblies/k8s-image/build-image.sh" "$E/bundle" "pdi-spark:$PDI_VERSION"
kind load docker-image "pdi-spark:$PDI_VERSION" --name pdi-spark

# 4. daemon configuration
API=$(kubectl config view --minify --context kind-pdi-spark -o jsonpath='{.clusters[0].cluster.server}')
CFG=bundle/data-integration/spark-execution-daemon/config
python3 - "$CFG" "$E" "$API" "$HERE/daemon-k8s.properties" "$HERE/daemon-k8s-$MODE.properties" "$PDI_VERSION" "$LICENSE_FILE" <<'PY'
import re, sys
cfg, e, api, extra, mode_extra, pdi_version, license_file = sys.argv[1:]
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
s += '\n# ---- kind end-to-end settings ----\n' + overrides.replace('@BUNDLE@', e + '/bundle') \
  .replace('@PDI_VERSION@', pdi_version).replace('@LICENSE_FILE@', license_file)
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
