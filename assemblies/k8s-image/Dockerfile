# Container image for PDI transformations on Spark on Kubernetes (driver and executor pods).
# Build it with build-image.sh, which stages the files below from a spark-app-builder output folder.
ARG SPARK_IMAGE=apache/spark:4.0.1
FROM ${SPARK_IMAGE}

USER root
# PDI 11.1 needs commons-lang3 3.18 (ObjectUtils.getIfNull). Spark 4.0.1 ships 3.17, which loads first and makes
# Kettle fail to start with NoSuchMethodError. 3.18 is a compatible minor release, so Spark keeps working.
RUN rm -f /opt/spark/jars/commons-lang3-3.17.0.jar
COPY commons-lang3.jar /opt/spark/jars/commons-lang3-pdi.jar
# Optional connectors for Spark itself, for example hadoop-aws and the AWS SDK bundle for s3a:// (EXTRA_JARS).
COPY extra-jars/ /opt/spark/jars/
# Driver bundle, used in cluster mode (the daemon sets kubernetesImageSparkApp=/opt/pdi/data-integration).
COPY --chown=spark:spark data-integration /opt/pdi/data-integration
# The executor and metastore assemblies, unpacked in the Spark working directory of every pod, where SystemManager
# looks for them (-DarchiveDirNameExecutor=pdi-spark-executor, -DarchiveDirNameMetastore=pdi-spark-metastore).
# Executors therefore do not download them with spark.archives on every run.
COPY --chown=spark:spark pdi-spark-executor /opt/spark/work-dir/pdi-spark-executor
COPY --chown=spark:spark pdi-spark-metastore /opt/spark/work-dir/pdi-spark-metastore
# The image user has no home directory (HOME=/nonexistent). Kettle needs a writable KETTLE_HOME; the daemon also sets
# it for pods, this is the default for anything else that runs in the image.
ENV KETTLE_HOME=/tmp
USER 185
