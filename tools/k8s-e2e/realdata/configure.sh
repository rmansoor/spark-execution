#!/bin/bash
# Adds the real-data settings to a kit set up with tools/k8s-e2e/setup.sh (cluster mode):
# s3a:// access to the local MinIO and connection variables for the local Postgres.
# Reads the generated test credentials from $RD/secrets.env (written by data.sh). Never prints them.
set -euo pipefail
E="${E2E_DIR:-$HOME/k8s-e2e}"
RD="${RD:-$HOME/k8s-realdata}"
set -a; . "$RD/secrets.env"; set +a
CFG="$E/bundle/data-integration/spark-execution-daemon/config/application.properties"
umask 077
# daemon side: Spark settings, including the S3 credentials (Spark redacts them: secret, access.key)
sed -i.bak '/^# ---- real data ----$/,$d' "$CFG" && rm -f "$CFG.bak"
cat >> "$CFG" <<CONF
# ---- real data ----
spark.hadoop.fs.s3a.endpoint=http://e2e-minio:9000
spark.hadoop.fs.s3a.path.style.access=true
spark.hadoop.fs.s3a.connection.ssl.enabled=false
spark.hadoop.fs.s3a.access.key=$MINIO_USER
spark.hadoop.fs.s3a.secret.key=$MINIO_PASSWORD
spark.executor.memory=2g
spark.driver.memory=3g
CONF
chmod 600 "$CFG"
# Pan side: variables of the transformations, sent with the request to the driver
mkdir -p "$E/kettle-home/.kettle"
cat > "$E/kettle-home/.kettle/kettle.properties" <<PROPS
S3_TRIPS=s3a://taxi/trips
S3_RESULTS=s3a://results
PG_HOST=e2e-postgres
PG_PORT=5432
PG_DB=taxi
PG_USER=postgres
PG_PASSWORD=$PG_PASSWORD
PROPS
chmod 600 "$E/kettle-home/.kettle/kettle.properties"
echo "Configured $E for real data (S3 on e2e-minio, Postgres on e2e-postgres)"
