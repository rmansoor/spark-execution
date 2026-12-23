#!/bin/bash

#  CROSSWALK DATA PROPRIETARY AND CONFIDENTIAL
#
#  Copyright 2017 - 2019 Crosswalk Data. All rights reserved.
#
#  NOTICE: All information including source code contained herein is, and
#  remains the sole property of Crosswalk Data and its licensors. The intellectual
#  and technical concepts contained herein are proprietary and confidential
#  to, and are trade secrets of Crosswalk Data and may be covered by U.S. and foreign
#  patents, or patents in process, and are protected by trade secret and
#  copyright laws. The receipt or possession of this source code and/or related
#  information does not convey or imply any rights to reproduce, disclose or
#  distribute its contents, or to manufacture, use, or sell anything that it
#  may describe, in whole or in part. Any reproduction, modification, distribution,
#  or public display of this information without the express written authorization
#  from Crosswalk Data is strictly prohibited and in violation of applicable laws and
#  international treaties. Access to the source code contained herein is strictly
#  prohibited to anyone except those individuals and entities who have executed
#  confidentiality and non-disclosure agreements or other agreements with Crosswalk Data,
#  explicitly covering such access.

DIR="$( cd "$( dirname $( realpath "${BASH_SOURCE[0]}" ) )" && pwd )"

# Script execute a KTR in the spark engine via spark-submit.

# If using custom paths, create a file in this directory named run-engine.env.sh
envFile=${DIR}/run-engine.env.sh
if [[ -f ${envFile} ]]; then
  echo "loading environment: $envFile"
  source ${envFile}
else
  echo "environment file not found: $envFile"
fi

if [ "$#" -lt 1 ]; then
    echo "Usage:  run-engine.sh  path_to_ktr"
    echo " E.g. ./run-engine.sh /home/jacko/pentaho/trans/myTransformation.ktr"
    echo "Make sure to set SPOON_DIR and SPARK_DIR at the top of this file."
    exit
fi

origdir=$(pwd)
ktrFile=$(realpath ${1})
logging=${2:-BASIC}

propfile=$(tempfile -p spark. -s .properties)

pushd ${SPOON_DIR?}

# write out temporary spark .properties file
echo spark.jars=$(find lib -type f -name \*.jar | grep -v pdi-spark-driver | paste -d, -s) > ${propfile}
[[ ${JAVA_OPT} ]] && echo spark.driver.extraJavaOptions=${JAVA_OPT} >> ${propfile}

sparkdriver=$(find ${DIR} -name "pdi-spark-driver*.jar" | grep -v sources.jar | head -1)

${SPARK_DIR?}/bin/spark-submit --master "local[*]" \
--properties-file=${propfile} \
 --class org.pentaho.pdi.spark.driver.StandaloneSparkMain  \
 --verbose \
 $sparkdriver \
   -ktrFile=${ktrFile} \
   -logLevel=${logging} \

popd
rm -vf ${propfile}
