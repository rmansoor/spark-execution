#!/bin/bash
# Builds the PDI Spark image from a spark-app-builder output folder.
# Usage: [EXTRA_JARS=<folder of jars>] build-image.sh <folder with pdi-spark-driver.zip from spark-app-builder> [tag]
# (pdi-spark-driver.zip contains data-integration/, pdi-spark-executor.zip and pdi-spark-metastore.zip)
# Build that folder with an empty metastore: spark-app-builder.sh -o <folder> -m <empty folder>/.pentaho
# (by default the builder packs the whole ~/.pentaho folder, including saved connections, into the metastore zip).
set -euo pipefail
SRC="$(cd "${1:?folder with the spark-app-builder output}" && pwd)"
TAG="${2:-pdi-spark:3.0.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
CTX="$(mktemp -d)"
trap 'rm -rf "$CTX"' EXIT
unzip -q "$SRC/pdi-spark-driver.zip" -d "$CTX"
LANG3=$(ls "$CTX"/data-integration/lib/commons-lang3-*.jar | head -1)
cp "$LANG3" "$CTX/commons-lang3.jar"
unzip -q "$CTX/pdi-spark-executor.zip" -d "$CTX/pdi-spark-executor"
unzip -q "$CTX/pdi-spark-metastore.zip" -d "$CTX/pdi-spark-metastore"
rm -f "$CTX"/pdi-spark-*.zip
# EXTRA_JARS: a folder of jars added to Spark's own jars, such as hadoop-aws-3.4.1.jar and bundle-2.24.6.jar for s3a://
mkdir -p "$CTX/extra-jars"
if [ -n "${EXTRA_JARS:-}" ]; then cp "$EXTRA_JARS"/*.jar "$CTX/extra-jars/"; fi
cp "$HERE/Dockerfile" "$CTX/"
docker build -t "$TAG" "$CTX"
echo "Built $TAG (commons-lang3 from $(basename "$LANG3"))"
