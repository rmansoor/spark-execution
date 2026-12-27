#!/bin/bash
# Points the k8s-e2e bundle's daemon at the local YARN container (start.sh) in client mode: the daemon and the Spark
# driver run on this machine, the YARN application master and executors in the container. No HDFS: Spark stages its
# files under $W/work, which the container mounts at the same path. The Kubernetes config is kept as
# application.properties.k8s and restored by restore-k8s.sh.
set -euo pipefail
E="${E2E_DIR:-$HOME/k8s-e2e}"; W="${YARN_DIR:?set YARN_DIR to the folder start.sh mounts}"
HERE="$(cd "$(dirname "$0")" && pwd)"
LICENSE_FILE="${LICENSE_FILE:?set LICENSE_FILE to a PDI activation file (*.helixact)}"
CFG="$E/bundle/data-integration/spark-execution-daemon/config"
[ -f "$CFG/application.properties.k8s" ] || cp "$CFG/application.properties" "$CFG/application.properties.k8s"
mkdir -p "$W/work/staging" "$W/hadoop-conf"
# HADOOP_HOME for the daemon (it cancels YARN applications with YarnClient) and the client configuration
[ -d "$W/hadoop-3.4.1" ] || tar -xzf "$W/hadoop-3.4.1-lean.tar.gz" -C "$W"
cp "$HERE"/conf/*-site.xml "$W/hadoop-conf/"
# the executors read the licence from the mounted folder (never baked into an image)
install -m 600 "$LICENSE_FILE" "$W/work/license.helixact"
umask 077
python3 - "$CFG" "$E" "$W" <<'PY'
import re, sys
cfg, e, w = sys.argv[1:]
s = open(cfg + '/application.properties.template').read()
def setp(k, v):
    global s
    p = re.compile(r'^' + re.escape(k) + r'=.*$', re.M)
    s = p.sub(lambda m: k + '=' + v, s, count=1) if p.search(s) else s + '\n' + k + '=' + v + '\n'
bundle = e + '/bundle'
setp('hadoopConfDir', w + '/hadoop-conf'); setp('sparkHome', e + '/spark-4.0.1')
setp('sparkApp', bundle + '/data-integration'); setp('spark.master', 'yarn'); setp('spark.submit.deployMode', 'client')
setp('spark.executor.cores', '1'); setp('spark.driver.memory', '2g'); setp('spark.executor.memory', '2g')
setp('archivePdiExecutor', 'file://' + bundle + '/pdi-spark-executor.zip#${archiveDirNameExecutor}')
# the bundle's metastore zip is empty (built without a metastore): YARN cannot localize an empty archive (no folder to
# chmod, the application master never starts). Executors skip the metastore when archiveDirNameMetastore is blank.
setp('archiveDirNameMetastore', '')
setp('spark.archives', '${archivePdiExecutor}')
lic = w + '/work/license.helixact'
s += '\n# ---- local YARN end-to-end settings ----\n' + '\n'.join([
  'spark.executor.instances=2',
  'spark.yarn.stagingDir=file://' + w + '/work/staging',
  # executors and the application master in the container reach the driver on this machine through Docker Desktop
  'spark.driver.host=host.docker.internal', 'spark.driver.bindAddress=0.0.0.0',
  'spark.executorEnv.JAVA_HOME=/opt/java/openjdk', 'spark.yarn.appMasterEnv.JAVA_HOME=/opt/java/openjdk',
  'spark.driver.extraJavaOptions=${javaOptLog4j2Driver} ${sparkJavaAddOpens} -Dhelix.license.file=' + lic,
  'spark.executor.extraJavaOptions=${javaOptLog4j2} ${sparkJavaAddOpens} -Dhelix.license.file=' + lic,
  '# licence: ' + lic, 'driver.session.timeout=3m', ''])
open(cfg + '/application.properties', 'w').write(s)
PY
echo "Daemon configured for YARN (client mode); Kubernetes config kept in $CFG/application.properties.k8s"
