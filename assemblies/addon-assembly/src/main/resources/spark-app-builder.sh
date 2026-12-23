#!/usr/bin/env bash

# CROSSWALK DATA PROPRIETARY AND CONFIDENTIAL
#
# Copyright 2024 Crosswalk Data. All rights reserved.
#
# NOTICE: All information including source code contained herein is, and
# remains the sole property of Crosswalk Data and its licensors. The intellectual
# and technical concepts contained herein are proprietary and confidential
# to, and are trade secrets of Crosswalk Data and may be covered by U.S. and foreign
# patents, or patents in process, and are protected by trade secret and
# copyright laws. The receipt or possession of this source code and/or related
# information does not convey or imply any rights to reproduce, disclose or
# distribute its contents, or to manufacture, use, or sell anything that it
# may describe, in whole or in part. Any reproduction, modification, distribution,
# or public display of this information without the express written authorization
# from Crosswalk Data is strictly prohibited and in violation of applicable laws and
# international treaties. Access to the source code contained herein is strictly
# prohibited to anyone except those individuals and entities who have executed
# confidentiality and non-disclosure agreements or other agreements with Crosswalk Data,
# explicitly covering such access.

INITIALDIR="`pwd`"
BASEDIR="`dirname $0`"
export LIBSPATH="plugins/spark-execution-plugin"
cd "$BASEDIR"
DIR="`pwd`"
cd - > /dev/null

if [ -z "$PENTAHO_DI_JAVA_OPTIONS" ]; then
	export PENTAHO_DI_JAVA_OPTIONS="-Xms1024m -Xmx3072m"
fi

"$DIR/spoon.sh" -lib "../$LIBSPATH" -main com.pentaho.di.engine.spark.driver.app.builder.SparkDriverAppBuilder "$@"
