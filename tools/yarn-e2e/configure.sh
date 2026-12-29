#!/bin/bash
# Points the k8s-e2e bundle's daemon at the local YARN container (start.sh). MODE=client (default): the daemon and
# the Spark driver run on this machine, the YARN application master and executors in the container. MODE=cluster: the
# driver runs in the container too (inside the application master) and calls back to the daemon on this machine. No HDFS: Spark stages its
# files under $W/work, which the container mounts at the same path. The Kubernetes config is kept as
# application.properties.k8s and restored by restore-k8s.sh.
set -euo pipefail
E="${E2E_DIR:-$HOME/k8s-e2e}"; W="${YARN_DIR:?set YARN_DIR to the folder start.sh mounts}"
HERE="$(cd "$(dirname "$0")" && pwd)"
LICENSE_FILE="${LICENSE_FILE:?set LICENSE_FILE to a PDI activation file (*.helixact)}"
MODE="${MODE:-client}"; [ "$MODE" = client ] || [ "$MODE" = cluster ] || { echo "MODE must be client or cluster" >&2; exit 1; }
CFG="$E/bundle/data-integration/spark-execution-daemon/config"
[ -f "$CFG/application.properties.k8s" ] || cp "$CFG/application.properties" "$CFG/application.properties.k8s"
mkdir -p "$W/work/staging" "$W/hadoop-conf"
# HADOOP_HOME for the daemon (it cancels YARN applications with YarnClient) and the client configuration
[ -d "$W/hadoop-3.4.1" ] || tar -xzf "$W/hadoop-3.4.1-lean.tar.gz" -C "$W"
cp "$HERE"/conf/*-site.xml "$W/hadoop-conf/"
# cluster mode needs a metastore archive (the daemon checks it), and YARN can't localize an empty one: ship an empty
# metastore with one file in it
if [ "$MODE" = cluster ]; then
  rm -rf "$W/work/metastore-src" "$W/work/pdi-spark-metastore.zip"; mkdir -p "$W/work/metastore-src/.pentaho/metastore"
  echo "empty PDI metastore for the YARN end-to-end kit" > "$W/work/metastore-src/.pentaho/metastore/README.txt"
  (cd "$W/work/metastore-src" && zip -qr "$W/work/pdi-spark-metastore.zip" .pentaho)
fi
# the executors read the licence from the mounted folder (never baked into an image)
install -m 600 "$LICENSE_FILE" "$W/work/license.helixact"
umask 077
python3 - "$CFG" "$E" "$W" "$MODE" "${HDFS:-0}" <<'PY'
import re, sys
cfg, e, w, mode, hdfs = sys.argv[1:]
hdfs = hdfs == '1'
s = open(cfg + '/application.properties.template').read()
def setp(k, v):
    global s
    p = re.compile(r'^' + re.escape(k) + r'=.*$', re.M)
    s = p.sub(lambda m: k + '=' + v, s, count=1) if p.search(s) else s + '\n' + k + '=' + v + '\n'
bundle = e + '/bundle'
setp('hadoopConfDir', w + '/hadoop-conf'); setp('sparkHome', e + '/spark-4.0.1')
setp('sparkApp', bundle + '/data-integration'); setp('spark.master', 'yarn'); setp('spark.submit.deployMode', mode)
setp('spark.executor.cores', '1'); setp('spark.driver.memory', '2g'); setp('spark.executor.memory', '2g')
setp('archivePdiExecutor', 'file://' + bundle + '/pdi-spark-executor.zip#${archiveDirNameExecutor}')
# the bundle's metastore zip is empty (built without a metastore): YARN cannot localize an empty archive (no folder to
# chmod, the application master never starts). In client mode executors skip the metastore when
# archiveDirNameMetastore is blank; cluster mode requires one, so it gets the one-file metastore made above.
if mode == 'client':
  setp('archiveDirNameMetastore', '')
  setp('spark.archives', '${archivePdiExecutor}')
else:
  setp('archivePdiMetastore', 'file://' + w + '/work/pdi-spark-metastore.zip#${archiveDirNameMetastore}')
lic = w + '/work/license.helixact'
s += '\n# ---- local YARN end-to-end settings ----\n' + '\n'.join([
  'spark.executor.instances=2',
  'spark.yarn.stagingDir=' + ( 'hdfs://localhost:9000/user/spark/staging' if hdfs else 'file://' + w + '/work/staging' ),
  'spark.executorEnv.JAVA_HOME=/opt/java/openjdk', 'spark.yarn.appMasterEnv.JAVA_HOME=/opt/java/openjdk',
  'spark.driver.extraJavaOptions=${javaOptLog4j2Driver} ${sparkJavaAddOpens} -Dhelix.license.file=' + lic,
  'spark.executor.extraJavaOptions=${javaOptLog4j2} ${sparkJavaAddOpens} -Dhelix.license.file=' + lic,
  # with HDFS, the NodeManager localizes every staged jar from HDFS before the driver starts: about 2 minutes here
  '# licence: ' + lic, 'driver.session.timeout=' + ( '10m' if hdfs else '3m' ), ''])
if mode == 'client':
  # executors and the application master in the container reach the driver on this machine through Docker Desktop
  s += 'spark.driver.host=host.docker.internal\nspark.driver.bindAddress=0.0.0.0\n'
else:
  # the driver runs in the container: it calls the daemon on this machine back through Docker Desktop, and logs
  # to its container's stdout, like the executors
  s += 'websocketURL=ws://host.docker.internal:${ael.unencrypted.port}\njavaOptLog4j2Driver=${javaOptLog4j2DriverCluster}\n'
  # the transformation writes result.csv to $E/output, which the container mounts at the same path
  s += '# output: ' + e + '/output\n'
open(cfg + '/application.properties', 'w').write(s)
PY
echo "Daemon configured for YARN ($MODE mode, staging on $([ "${HDFS:-0}" = 1 ] && echo HDFS || echo the local file system)); Kubernetes config kept in $CFG/application.properties.k8s"
