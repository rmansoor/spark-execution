#!/bin/bash
# Prepares public NYC taxi data (Jan-Mar 2024, about 9.5 million trips) for the real-data test:
# downloads it, converts Parquet to CSV with the kit's Spark, starts MinIO and Postgres on kind's Docker network,
# uploads the trips to s3://taxi/trips, loads the zone lookup into Postgres and creates the target tables.
# Also downloads hadoop-aws and the AWS SDK bundle for s3a:// (pass them to setup.sh with EXTRA_JARS).
# Test credentials are generated into $RD/secrets.env (owner-only) and never printed.
set -euo pipefail
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"
E="${E2E_DIR:-$HOME/k8s-e2e}"
RD="${RD:-$HOME/k8s-realdata}"
mkdir -p "$RD"/{raw,jars,upload}
cd "$RD"
M2=https://repo1.maven.org/maven2
get() { [ -s "$2" ] || curl -sSf -o "$2" "$1"; }
get $M2/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar jars/hadoop-aws-3.4.1.jar
get $M2/software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar jars/bundle-2.24.6.jar
for j in org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar; do
  echo "$(curl -sSf $M2/$j.sha1)  jars/$(basename $j)" | shasum -c - >/dev/null
done
for m in 01 02 03; do get https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-$m.parquet raw/yellow_tripdata_2024-$m.parquet; done
get https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv raw/taxi_zone_lookup.csv

# Parquet -> one CSV per month (the Parquet native operation was removed in CWDI-276)
if [ ! -s upload/trips-2024-03.csv ]; then
  cat > convert.scala <<'SCALA'
import org.apache.spark.sql.functions._
val base = sys.env("RD")
val df = { spark.read.parquet(Seq("01","02","03").map(m => s"$base/raw/yellow_tripdata_2024-$m.parquet"): _*)
  .select(col("VendorID").cast("int").as("vendor_id"),
    date_format(col("tpep_pickup_datetime"), "yyyy-MM-dd HH:mm:ss").as("pickup_time"),
    col("passenger_count").cast("int").as("passenger_count"), col("trip_distance"),
    col("PULocationID").cast("int").as("pu_location_id"), col("DOLocationID").cast("int").as("do_location_id"),
    col("payment_type").cast("int").as("payment_type"), col("fare_amount"), col("tip_amount"), col("total_amount"),
    date_format(col("tpep_pickup_datetime"), "yyyy-MM").as("month")) }
println("ROWS=" + df.count())
df.repartition(col("month")).write.mode("overwrite").partitionBy("month").option("header", "true").csv(s"$base/csv")
System.exit(0)
SCALA
  # 127.0.0.1: macOS drops connections to the LAN address (local network privacy)
  RD="$RD" SPARK_LOCAL_IP=127.0.0.1 "$E/spark-4.0.1/bin/spark-shell" --master "local[8]" --driver-memory 6g \
    --conf spark.driver.host=127.0.0.1 < convert.scala > convert.log 2>&1
  grep "ROWS=" convert.log
  for m in 01 02 03; do cp csv/month=2024-$m/*.csv upload/trips-2024-$m.csv; done
fi

umask 077
[ -f secrets.env ] || printf 'MINIO_USER=e2e%s\nMINIO_PASSWORD=%s\nPG_PASSWORD=%s\n' \
  "$(openssl rand -hex 4)" "$(openssl rand -hex 16)" "$(openssl rand -hex 16)" > secrets.env
set -a; . ./secrets.env; set +a

docker rm -f e2e-minio e2e-postgres >/dev/null 2>&1 || true
docker run -d --name e2e-minio --network kind -p 127.0.0.1:19000:9000 -e MINIO_ROOT_USER="$MINIO_USER" \
  -e MINIO_ROOT_PASSWORD="$MINIO_PASSWORD" bitnamilegacy/minio:2025.7.23-debian-12-r5 >/dev/null
docker run -d --name e2e-postgres --network kind -p 127.0.0.1:15432:5432 -e POSTGRES_PASSWORD="$PG_PASSWORD" \
  -e POSTGRES_DB=taxi postgres:16 >/dev/null
for i in $(seq 1 30); do docker exec e2e-postgres pg_isready -U postgres >/dev/null 2>&1 && break; sleep 2; done
sleep 5

docker exec -e U="$MINIO_USER" -e P="$MINIO_PASSWORD" e2e-minio sh -c \
  'mc alias set local http://127.0.0.1:9000 "$U" "$P" >/dev/null && mc mb -p local/taxi local/results >/dev/null'
docker exec e2e-minio mkdir -p /tmp/up
for f in upload/*.csv; do docker cp "$f" e2e-minio:/tmp/up/ >/dev/null; done
docker exec e2e-minio sh -c 'mc cp --quiet /tmp/up/*.csv local/taxi/trips/ >/dev/null && rm -rf /tmp/up && mc ls local/taxi/trips/'

docker cp raw/taxi_zone_lookup.csv e2e-postgres:/tmp/zones.csv
docker exec e2e-postgres psql -q -U postgres -d taxi \
  -c "create table zones(location_id int primary key, borough text, zone text, service_zone text);" \
  -c "\copy zones from '/tmp/zones.csv' csv header" \
  -c "create table borough_summary(borough text, trips bigint, revenue double precision, tip_avg double precision);" \
  -c "create table trips_jan(vendor_id int, pickup_time text, passenger_count int, trip_distance double precision, pu_location_id int, do_location_id int, payment_type int, fare_amount double precision, tip_amount double precision, total_amount double precision);"
echo "Data ready in $RD. Next: EXTRA_JARS=$RD/jars MODE=cluster setup.sh, then configure.sh"
