#!/usr/bin/env bash

# CROSSWALK DATA PROPRIETARY AND CONFIDENTIAL
#
# Copyright 2018 - 2024 Crosswalk Data. All rights reserved.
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

# FIND JAR DIRECTORY
# ---------------------------
# Helper function to validate a jars directory exists and write its wildcard
# path into the caller's named variable (printf -v; works on bash 3.2, the macOS default).
# Args: $1 = output variable name, $2 = directory path, $3 = description for messages
function find_jar_dir(){
  local _out_name=$1
  local dir_path="$2"
  local dir_description="${3:-$2}"
  local _real_dir
  _real_dir=$(realpath "$dir_path" 2>/dev/null)

  if [ -z "$_real_dir" ] || [ ! -d "$_real_dir" ]; then
    echo "[ERROR]: ${dir_description} not found. Please ensure the directory exists at ${dir_path}." >&2
    exit 1
  fi

  echo "found jar directory \"${dir_description}\": ${_real_dir}/*" >&2
  printf -v "$_out_name" '%s' "${_real_dir}/*"
}

# FIND JAR
# ---------------------------
# Helper function to find the first jar file matching a prefix in a directory.
# Excludes classifier JARs (-tests, -sources, -test-sources, -javadoc) to
# ensure only production bytecode JARs are matched.
# Args: $1 = directory path, $2 = jar name prefix
# Returns: Absolute path to the jar file
function find_jar(){
  local search_dir="$1"
  local name_prefix="$2"
  local jar_path=$(find "$search_dir" -type f -name "${name_prefix}*.jar" \
    ! -name "*-tests.jar" ! -name "*-sources.jar" \
    ! -name "*-test-sources.jar" ! -name "*-javadoc.jar" | head -1)
  if [ -n "$jar_path" ]; then
    realpath "$jar_path"
  fi
}

# FIND AND VALIDATE JAR
# ---------------------------
# Helper function to find, display, and validate a jar file exists. Writes
# the result into the caller's named variable (printf -v; works on bash 3.2, the macOS default).
# Args: $1 = output variable name, $2 = directory path, $3 = jar name prefix, $4 = jar description (optional, defaults to $3)
function find_and_validate_jar(){
  local _out_name=$1
  local search_dir="$2"
  local name_prefix="$3"
  local jar_description="${4:-$name_prefix}"

  local _jar_path
  _jar_path=$(find_jar "$search_dir" "$name_prefix")

  if [ -z "$_jar_path" ]; then
    echo "[ERROR]: ${jar_description} not found. Please ensure ${name_prefix}*.jar is present under ${search_dir}." >&2
    exit 1
  fi

  echo "found jar \"${jar_description}\": ${_jar_path}" >&2
  printf -v "$_out_name" '%s' "$_jar_path"
}

# FIND ALL AND VALIDATE JARS
# ---------------------------
# Helper function to find, display, and validate multiple jar files exist.
# Writes the colon-separated result into the caller's named variable (printf -v; works on bash 3.2, the macOS default).
# Args: $1 = output variable name, $2 = directory path, $3 = space-separated list of jar name prefixes
function find_all_and_validate_jars(){
  local _out_name=$1
  local search_dir="$2"
  local name_prefixes="$3"
  local _jar_paths=""

  for _name_prefix in $name_prefixes; do
    local _single_jar
    find_and_validate_jar _single_jar "$search_dir" "$_name_prefix"

    if [ -z "$_jar_paths" ]; then
      _jar_paths="$_single_jar"
    else
      _jar_paths="${_jar_paths}:${_single_jar}"
    fi
  done

  printf -v "$_out_name" '%s' "$_jar_paths"
}

# VALIDATE HOME DIRECTORY
# ---------------------------
# Validates that a required *_HOME environment variable is set and points to an existing directory.
# Args: $1 = variable name (e.g. "SPARK_HOME"), $2 = human-readable description for error messages
function validate_home_dir() {
  local var_name="$1"
  # not named "description": Maven filters this file and would put the POM's description in its place
  local home_description="${2:-$1}"
  local dir_value="${!var_name}"

  if [ -z "$dir_value" ]; then
    echo "[ERROR]: ${var_name} is not set. ${home_description} must be configured before starting the daemon." >&2
    exit 1
  fi
  if [ ! -d "$dir_value" ]; then
    echo "[ERROR]: ${var_name} directory does not exist: ${dir_value}" >&2
    exit 1
  fi
}

# DETECT KUBERNETES DEPLOYMENT
# ---------------------------
# Determines if the deployment is Kubernetes based on spark.master configuration
# Reads spark.master from config/application.properties and checks for k8s:// prefix
# Returns: 0 (exit code 0 = success/true) if Kubernetes, 1 (exit code 1 = failure/false) if not
function is_kubernetes_deployment() {
  local spark_master=""

  # Read spark.master from application.properties if file exists
  if [ -f "config/application.properties" ]; then
    spark_master=$(grep "^spark\.master" "config/application.properties" | cut -d '=' -f 2 | tr -d ' ')
  fi

  # Check if spark.master starts with k8s:// (Kubernetes prefix)
  if [[ "$spark_master" == k8s://* ]]; then
    echo "Kubernetes deployment detected (spark.master: $spark_master)" >&2
    return 0
  else
    echo "Non-Kubernetes deployment detected (spark.master: $spark_master)" >&2
    return 1
  fi
}

# DETECT YARN DEPLOYMENT
# ---------------------------
# Determines if the deployment is YARN based on sparkMaster configuration.
# Reads sparkMaster from config/application.properties and checks for 'yarn' value.
# Returns: 0 (exit code 0 = success/true) if YARN, 1 (exit code 1 = failure/false) if not
function is_yarn_deployment() {
  local spark_master=""

  if [ -f "config/application.properties" ]; then
    spark_master=$(grep "^spark\.master" "config/application.properties" | cut -d '=' -f 2 | tr -d ' ')
  fi

  if [[ "$spark_master" == yarn ]]; then
    echo "YARN deployment detected (spark.master: $spark_master)" >&2
    return 0
  else
    return 1
  fi
}

# START
# ---------------------------
# If 0 is passed in then the Daemon will run in the forground.
# If 1 is passed in it will run in the backgroud and redirect logs to daemon.log.  A .pid file is created so we can track which process to kill when stop is used.
function start(){

  # Set to your Spark installation directory, if not set in environment variables
  #local sparkHome=/usr/local/spark

  # Set SPARK_HOME from the local variable only when it is explicitly configured
  # (sparkHome is commented out by default). If neither is set, fail fast with a
  # clear message rather than silently using an empty path.
  if [ -z "$SPARK_HOME" ]; then
    if [ -n "$sparkHome" ]; then
      export SPARK_HOME="$sparkHome"
    else
      echo "[ERROR]: SPARK_HOME is not set. Set SPARK_HOME in your environment or uncomment and set 'sparkHome' in this script." >&2
      exit 1
    fi
  fi

  validate_home_dir SPARK_HOME "Spark installation directory (spark-submit cannot be run without it)"

  local daemonJar
  find_and_validate_jar daemonJar "." "pdi-websocket-daemon-" "Daemon JAR"

  local daemonLibDir="$(realpath lib)/*"

  local sparkExecutionCoreJar
  find_and_validate_jar sparkExecutionCoreJar "../" "spark-execution-core-" "Spark Execution Core JAR"

  # Determine appropriate JAR resolution strategy based on deployment type.
  # K8s: uses $SPARK_HOME/jars/* wildcard — spark-kubernetes and its Fabric8 transitive
  #   dependencies cannot be cleanly enumerated individually.
  # YARN: sources Hadoop JARs directly from $HADOOP_HOME/share/hadoop/ subdirectories.
  #   Specifically:
  #     hadoop-common            → $HADOOP_HOME/share/hadoop/common/
  #     hadoop-yarn-{client,api,common} → $HADOOP_HOME/share/hadoop/yarn/
  #     websocket-api            → $HADOOP_HOME/share/hadoop/yarn/lib/
  #       (transitive dep of hadoop-yarn-client required by YarnClient.init())
  #     woodstox-core, stax2-api, commons-configuration2, hadoop-auth, hadoop-shaded-guava,
  #     hadoop-shaded-protobuf → $HADOOP_HOME/share/hadoop/common/lib/
  #       (what YarnClient needs to reach the ResourceManager: Configuration's XML parser, metrics, the shaded
  #       Guava and protobuf of its RPC; without them cancelling a YARN run fails with NoClassDefFoundError)
  # Local/Standalone: only the minimal Spark Launcher, Core, and Scala jars are needed.
  local deploymentSpecificJars
  if is_kubernetes_deployment; then
    echo "Using JAR directory wildcard approach for Kubernetes" >&2
    find_jar_dir deploymentSpecificJars "$SPARK_HOME/jars" "Spark Home JAR directory"
  elif is_yarn_deployment; then
    echo "Using individual JAR validation approach for YARN deployment" >&2

    validate_home_dir HADOOP_HOME "Hadoop installation directory (required for YARN deployments)"

    local sparkJars
    find_all_and_validate_jars sparkJars "$SPARK_HOME/jars" "spark-launcher spark-core scala-library"

    local hadoopCommonJar
    find_and_validate_jar hadoopCommonJar "$HADOOP_HOME/share/hadoop/common" "hadoop-common" "Hadoop Common JAR"

    local hadoopYarnJars
    find_all_and_validate_jars hadoopYarnJars "$HADOOP_HOME/share/hadoop/yarn" "hadoop-yarn-client hadoop-yarn-api hadoop-yarn-common"

    local websocketApiJar
    find_and_validate_jar websocketApiJar "$HADOOP_HOME/share/hadoop/yarn/lib" "websocket-api" "Jetty WebSocket API JAR"

    local hadoopClientLibJars
    find_all_and_validate_jars hadoopClientLibJars "$HADOOP_HOME/share/hadoop/common/lib" "woodstox-core stax2-api commons-configuration2 hadoop-auth hadoop-shaded-guava hadoop-shaded-protobuf"

    deploymentSpecificJars="${sparkJars}:${hadoopCommonJar}:${hadoopYarnJars}:${websocketApiJar}:${hadoopClientLibJars}"
  else
    echo "Using individual JAR validation approach for local/standalone deployment" >&2
    find_all_and_validate_jars deploymentSpecificJars "$SPARK_HOME/jars" "spark-launcher spark-core scala-library"
  fi

  local root_command="java -cp ${daemonJar}:${daemonLibDir}:${sparkExecutionCoreJar}:${deploymentSpecificJars} com.pentaho.di.engine.spark.daemon.DaemonMain"

  if [ -f $PID_FILE ]; then
    local pid=$(cat $PID_FILE)
    # Must not use local to pick up the Exit code from ps command
    result="$(ps -p $pid)"
    local runstate=$?
    # If not running  remove the pid file
    if [ $runstate -eq 1 ]; then
      rm $PID_FILE
    else
      echo "AEL Daemon Running (PID: ${pid}) is still running."
      echo "Unable to start a new AEL Daemon Process."
      exit 1; ## return error exit code
    fi
  fi


  echo "Starting process"
  # If true start as a background process
  if [ $1 -eq 0 ]; then
    set -m
    $root_command &
    echo $! > $PID_FILE
    fg > /dev/null
    test -f "$PID_FILE" && rm "$PID_FILE"
  else
    echo Starting PDI Daemon in the background
    $root_command > /dev/null &
    local app_pid=$!
    echo $app_pid > $PID_FILE
    echo Daemon started with process ID: $app_pid
  fi

}

# STATUS
# ---------------------------
# Check to see if a pid file is present and echo the pid if it exists
function status(){
  if [ -f $PID_FILE ]; then
    local pid=`cat .pid`
    # Must not use local to pick up the Exit code from ps command
    result="$(ps -p $pid)"
    local runstate=$?
    if [ $runstate -eq 1 ]; then
      echo "AEL Daemon is Not Running (PID: $pid) but the $PID_FILE exists."
    else
      echo "AEL Daemon is Running (PID: $pid)."
    fi
  else
    echo "The .pid file does not exist; assuming daemon is not running."
    exit
  fi
}

# STOP
# ---------------------------
# Read the pid file and kill the daemon
function stop(){
  if [ -f $PID_FILE ]; then
    local pid=`cat $PID_FILE`
    kill $pid
    local kill_status=$?
    if [ $kill_status -ne 0 ]; then
      echo "[WARN]: kill $pid failed (exit $kill_status); escalating to kill -9" >&2
      kill -9 $pid
    fi
    rm "$PID_FILE"
    echo "AEL Daemon Stopped (PID: $pid)"
  else
    echo "The .pid file does not exist; unable to find process to stop daemon."
    exit
  fi
}

# HELP
# ---------------------------
# Prints the command usage.
function printHelp() {
  echo "usage: $PROGNAME                     - Runs in the current console"
  echo "       $PROGNAME [start|status|stop] - Runs as a background process"
}

# MAIN PROGRAM
# ---------------------------
# Current working directory
PROGNAME=daemon.sh
PID_FILE=".pid"
pushd $(pwd)

# Directory this script resides
cd $(dirname "$0")

# If no parameters are found; then start daemon in forground
if [ $# -eq 0 ]; then
    start 0
fi

while [[ $# -gt 0 ]] ; do
  opt="$1"; shift;
  case "$opt" in
    "-h"|"--help" )
      printHelp
      exit 0;;
    "start" )
      start 1
      exit 0;;
    "status" )
      status
      exit 0;;
    "stop" )
      stop
      exit 0;;
    * )
      echo "Invalid option \"$opt\"" >&2
      printHelp
      exit 1;;
  esac
done

popd
