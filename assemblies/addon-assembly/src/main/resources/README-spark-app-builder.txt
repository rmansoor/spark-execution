
INSTRUCTION FOR USING spark-execution Spark Driver Generator

The script spark-app-builder.sh generates a file that is used by spark-execution (Pentaho Data Integration - Spark
Execution) for running PDI transformations in spark, including native spark versions of PDI steps.
This file contains the Spark Driver Application for PDI, and the needed files by Spark Executors.
spark-execution is provided as an addon pdi-ee-client-spark-execution-addon.

Note: In previous versions, this script was named spark-app-builder.sh

You can generate this file by running the following script on mac/linux:

./spark-app-builder.sh

Or on windows:

spark-app-builder.bat

A file named pdi-spark-driver.zip will be generated in the current directory.
For help/usage use './spark-app-builder.sh -h' .

After generating this file, next steps are:

1) On the Daemon machine, extract pdi-spark-driver.zip. For production, the Daemon should be installed
on a dedicated server machine. The Daemon machine can be the same as the PDI Client machine for local testing.

2) Configure $PENTAHO_CLIENT_PATH/data-integration/spark-execution-daemon/config/application.properties.

3) Start the Daemon service
  - cd $PENTAHO_CLIENT_PATH/data-integration/spark-execution-daemon
  - ./daemon.sh start

4) Check daemon log file for any issues, on $PENTAHO_CLIENT_PATH/data-integration/spark-execution-daemon/logs/daemon.log .
  - cd $PENTAHO_CLIENT_PATH/data-integration/spark-execution-daemon/logs
  - tail -f daemon.log  ## Use crtl-c to go back to command prompt

5) Enjoy spark-execution!