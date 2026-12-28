# Single-node YARN (ResourceManager + NodeManager) for the local YARN end-to-end test. Java 17, because Spark 4
# drivers and executors need it; Hadoop 3.4.1 (the version Spark 4.0.1 is built with). Native arm64 base image.
FROM eclipse-temurin:17-jre-jammy
ARG HADOOP_TGZ=hadoop-3.4.1-lean.tar.gz
COPY ${HADOOP_TGZ} /tmp/hadoop.tgz
RUN tar -xzf /tmp/hadoop.tgz -C /opt && mv /opt/hadoop-3.4.1 /opt/hadoop && rm /tmp/hadoop.tgz \
 && rm -rf /opt/hadoop/share/doc
COPY conf/ /opt/hadoop/etc/hadoop/
COPY start-yarn.sh /opt/start-yarn.sh
ENV HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH
EXPOSE 8032 8088
CMD ["/opt/start-yarn.sh"]
