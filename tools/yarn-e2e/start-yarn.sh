#!/bin/bash
# ResourceManager and NodeManager in one container; logs to stdout. Hadoop 3.4 on Java 17 needs a few --add-opens.
set -e
export HADOOP_OPTS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
yarn resourcemanager &
yarn nodemanager &
wait -n
