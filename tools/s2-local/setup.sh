#!/bin/bash
# S2 step 2: the daemon and a Spark driver on this machine (local Spark), with the driver's callback as S2 runs it on
# Databricks: wss with the daemon's own CA, and the driver token. Pan talks to the daemon on ws://127.0.0.1:53000,
# the driver calls back on wss://localhost:53001. The sample reads a CSV file, filters it and writes Parquet to S3
# (the local MinIO, over s3a://). No cloud.
#
# Needs: JDK 17, a built spark-execution (mvn install), bash 4.3+ (daemon.sh), Docker with the MinIO container of
# tools/k8s-e2e/realdata (e2e-minio on 127.0.0.1:19000), and:
#   PDI_ZIP         a PDI 3.x client zip (pdi-ce-3.0.0.zip)
#   SPARK_DIST      a Spark 4.0.1 folder (as tools/k8s-e2e copies it from the apache/spark:4.0.1 image)
#   EXTRA_JARS      a folder with hadoop-aws-3.4.1.jar and the AWS SDK bundle-2.24.6.jar (s3a:// for Spark)
#   PARQUET_PLUGIN  parquet-plugin's zip (DuckDB Parquet Output, which Spark runs natively)
#   LICENSE_FILE    a PDI activation file (*.helixact)
#   MINIO_ENV       a file with MINIO_USER= and MINIO_PASSWORD= (tools/k8s-e2e/realdata/data.sh writes one)
# The TLS material, the driver token and the S3 credentials stay under $E2E_DIR (owner only); none is printed.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
E="${E2E_DIR:-$HOME/s2-local}"
abs() { echo "$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"; }
PDI_ZIP=$(abs "${PDI_ZIP:?set PDI_ZIP}"); SPARK_DIST=$(abs "${SPARK_DIST:?set SPARK_DIST}")
EXTRA_JARS=$(abs "${EXTRA_JARS:?set EXTRA_JARS}"); PARQUET_PLUGIN=$(abs "${PARQUET_PLUGIN:?set PARQUET_PLUGIN}")
LICENSE_FILE=$(abs "${LICENSE_FILE:?set LICENSE_FILE}"); MINIO_ENV=$(abs "${MINIO_ENV:?set MINIO_ENV}")
ADDON=$(ls "$REPO"/assemblies/addon-assembly/target/pdi-ee-client-spark-execution-addon-*.zip 2>/dev/null | head -1)
[ -n "$ADDON" ] || { echo "no add-on zip in $REPO/assemblies/addon-assembly/target: run mvn install first" >&2; exit 1; }
BASH5="${BASH5:-$(command -v /opt/homebrew/bin/bash || command -v bash)}"
umask 077
mkdir -p "$E"/{bundle,hadoop-conf,kettle-home,tls,secrets,"metastore/metastore/pentaho/Spark Run Configuration"}
cd "$E"

# 0. stop a daemon from an earlier setup
D="$E/bundle/data-integration/spark-execution-daemon"
[ -x "$D/daemon.sh" ] && (cd "$D" && SPARK_HOME="$E/spark-4.0.1" "$BASH5" ./daemon.sh stop >/dev/null 2>&1 || true)

# 1. PDI with the Spark add-on and parquet-plugin, then the driver bundle (spark-app-builder copies plugins/)
rm -rf data-integration && unzip -q "$PDI_ZIP" && unzip -q -o "$ADDON" && unzip -q -o "$PARQUET_PLUGIN" -d data-integration/plugins
rm -f data-integration/lib/tyrus-standalone-client-1.*.jar   # see tools/k8s-e2e/setup.sh
chmod +x data-integration/*.sh data-integration/spark-execution-daemon/daemon.sh
(cd data-integration && KETTLE_HOME="$E/kettle-home" PENTAHO_DI_JAVA_OPTIONS="-Dhelix.license.file=$LICENSE_FILE" \
  ./spark-app-builder.sh -o "$E/bundle")
(cd bundle && rm -rf data-integration && unzip -q -o pdi-spark-driver.zip)

# 2. Spark with s3a:// (hadoop-aws and the AWS SDK)
rm -rf spark-4.0.1 && cp -R "$SPARK_DIST" spark-4.0.1 && cp "$EXTRA_JARS"/*.jar spark-4.0.1/jars/

# 3. TLS: a CA of our own and the daemon's certificate for localhost, signed by it; the driver trusts only the CA
KT="${JAVA_HOME:-$(/usr/libexec/java_home -v 17)}/bin/keytool"
PW=$(openssl rand -hex 16)
rm -f tls/*
"$KT" -genkeypair -alias ca -keyalg EC -dname "CN=pdi-s2-local-ca" -ext bc:c -validity 30 -keystore tls/ca.p12 \
  -storetype PKCS12 -storepass "$PW" >/dev/null 2>&1
"$KT" -exportcert -rfc -alias ca -keystore tls/ca.p12 -storepass "$PW" -file tls/ca.pem >/dev/null 2>&1
"$KT" -genkeypair -alias daemon -keyalg EC -dname "CN=localhost" -validity 30 -keystore tls/daemon.p12 \
  -storetype PKCS12 -storepass "$PW" >/dev/null 2>&1
"$KT" -certreq -alias daemon -keystore tls/daemon.p12 -storepass "$PW" -file tls/daemon.csr >/dev/null 2>&1
"$KT" -gencert -alias ca -keystore tls/ca.p12 -storepass "$PW" -infile tls/daemon.csr -outfile tls/daemon.crt -rfc \
  -ext san=dns:localhost,ip:127.0.0.1 -ext eku=serverAuth -validity 30 >/dev/null 2>&1
"$KT" -importcert -noprompt -alias ca -file tls/ca.pem -keystore tls/daemon.p12 -storepass "$PW" >/dev/null 2>&1
"$KT" -importcert -alias daemon -file tls/daemon.crt -keystore tls/daemon.p12 -storepass "$PW" >/dev/null 2>&1
chmod 644 tls/ca.pem   # the CA certificate is public; the key stores stay owner-only

# 4. the driver token: random, in a file only the owner can read (the daemon's secretRef)
openssl rand -hex 32 > secrets/driver-token

# 5. daemon configuration
CFG="$D/config"
set -a; . "$MINIO_ENV"; set +a
python3 - "$CFG" "$E" "$LICENSE_FILE" "$PW" <<'PY'
import os, re, sys
cfg, e, lic, pw = sys.argv[1:]
s = open(cfg + '/application.properties.template').read()
def setp(k, v):
    global s
    p = re.compile(r'^#?' + re.escape(k) + r'=.*$', re.M)
    s = p.sub(lambda m: k + '=' + v, s, count=1) if p.search(s) else s + '\n' + k + '=' + v + '\n'
for k in ('archivePdiMetastore', 'archivePdiExecutor', 'spark.archives'):
    s = re.sub(r'^' + re.escape(k) + r'=.*$', '#' + k + '=', s, flags=re.M)
for k, v in [('hadoopConfDir', e + '/hadoop-conf'), ('sparkHome', e + '/spark-4.0.1'),
             ('sparkApp', e + '/bundle/data-integration'), ('spark.master', 'local[2]'),
             ('spark.submit.deployMode', 'client'), ('archiveDirNameMetastore', ''), ('spark.driver.memory', '2g'),
             # the local executor fetches jars from the driver: on macOS the LAN address is reset (local network
             # privacy), so the driver binds to and advertises the loopback address
             ('spark.driver.host', '127.0.0.1'), ('spark.driver.bindAddress', '127.0.0.1'),
             ('ael.ssl.enabled', 'true'), ('ael.ssl.port', '53001'), ('ael.ssl.key-store', e + '/tls/daemon.p12'),
             ('ael.ssl.key-store-type', 'PKCS12'), ('ael.ssl.key-store-password', pw), ('ael.ssl.key-password', pw),
             ('ael.ssl.cert-type', 'EC'), ('websocketURL', 'wss://localhost:53001'),
             ('daemon.driver.token.secretRef', 'file:' + e + '/secrets/driver-token'),
             ('daemon.driver.ca', e + '/tls/ca.pem'),
             # the template's log4j2 and --add-opens options stay; the licence file is added
             ('spark.driver.extraJavaOptions', '${javaOptLog4j2Driver} ${sparkJavaAddOpens} -Dhelix.license.file=' + lic),
             ('spark.hadoop.fs.s3a.endpoint', 'http://127.0.0.1:19000'),
             ('spark.hadoop.fs.s3a.path.style.access', 'true'),
             ('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false'),
             ('spark.hadoop.fs.s3a.access.key', os.environ['MINIO_USER']),
             ('spark.hadoop.fs.s3a.secret.key', os.environ['MINIO_PASSWORD'])]:
    setp(k, v)
s += '\n# licence: ' + lic + '\n'
open(cfg + '/application.properties', 'w').write(s)
PY
chmod 600 "$CFG/application.properties"

# 6. the bucket for the output
docker exec -e U="$MINIO_USER" -e P="$MINIO_PASSWORD" e2e-minio sh -c \
  'mc alias set local http://127.0.0.1:9000 "$U" "$P" >/dev/null && mc mb --ignore-existing local/s2-local >/dev/null'

# 7. a Spark run configuration named "s2" (Pan's side: the daemon on 127.0.0.1:53000), in a private metastore
M="metastore/metastore/pentaho/Spark Run Configuration"
printf '%s\n' '<?xml version="1.0" encoding="UTF-8"?>' '<data-type><name>Spark Run Configuration</name><description>Defines an spark run configuration</description></data-type>' > "$M/.type.xml"
cat > "$M/s2.xml" <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<element><id>s2</id><value></value><type>String</type><children>
<child><id>schema</id><value>http://</value><type>String</type></child>
<child><id>name</id><value>s2</value><type>String</type></child>
<child><id>description</id><value>S2 local: daemon on this machine, local Spark</value><type>String</type></child>
<child><id>url</id><value>127.0.0.1:53000</value><type>String</type></child>
</children><name>s2</name><security><owner/><owner-permissions-list/></security></element>
XML
echo "Ready in $E. Next: E2E_DIR=$E $HERE/run.sh"
