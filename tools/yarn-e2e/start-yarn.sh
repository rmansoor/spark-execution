#!/bin/bash
# ResourceManager and NodeManager in one container; logs to stdout. Hadoop 3.4 on Java 17 needs a few --add-opens.
# With HDFS=1, also a NameNode and a DataNode (hdfs://localhost:9000), formatted at the first start.
set -e
export HADOOP_OPTS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
if [ "${HDFS:-0}" = 1 ]; then
  FS="-Dfs.defaultFS=hdfs://localhost:9000"
  [ -d /tmp/hdfs/nn/current ] || hdfs namenode $FS -format -nonInteractive -force
  hdfs namenode $FS &
  hdfs datanode $FS &
fi
yarn resourcemanager &
yarn nodemanager &
wait -n
