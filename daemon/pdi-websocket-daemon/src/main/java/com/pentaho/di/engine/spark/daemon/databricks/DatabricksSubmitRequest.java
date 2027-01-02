/*
 *  * ! CROSSWALK DATA PROPRIETARY AND CONFIDENTIAL
 *  *
 *  *  Copyright 2027 Crosswalk Data. All rights reserved.
 *  *
 *  *  NOTICE: All information including source code contained herein is, and
 *  *  remains the sole property of Crosswalk Data and its licensors. The intellectual
 *  *  and technical concepts contained herein are proprietary and confidential
 *  *  to, and are trade secrets of Crosswalk Data and may be covered by U.S. and foreign
 *  *  patents, or patents in process, and are protected by trade secret and
 *  *  copyright laws. The receipt or possession of this source code and/or related
 *  *  information does not convey or imply any rights to reproduce, disclose or
 *  *  distribute its contents, or to manufacture, use, or sell anything that it
 *  *  may describe, in whole or in part. Any reproduction, modification, distribution,
 *  *  or public display of this information without the express written authorization
 *  *  from Crosswalk Data is strictly prohibited and in violation of applicable laws and
 *  *  international treaties. Access to the source code contained herein is strictly
 *  *  prohibited to anyone except those individuals and entities who have executed
 *  *  confidentiality and non-disclosure agreements or other agreements with Crosswalk Data,
 *  *  explicitly covering such access.
 *  *
 *  */

package com.pentaho.di.engine.spark.daemon.databricks;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.List;
import java.util.Map;

/**
 * The body of a Jobs API {@code runs/submit} (one-time run) for one execution request: one task on a new job cluster
 * that runs the PDI Spark driver's main class with the driver's usual arguments (design 6.2, step 3).
 */
public final class DatabricksSubmitRequest {
  private static final ObjectMapper JSON = new ObjectMapper();
  static final String TASK_KEY = "pdi_transformation";

  private DatabricksSubmitRequest() {
  }

  /**
   * @param runName       shown in the Databricks UI: the transformation's name and the request ID
   * @param mainClass     the driver's main class (sparkAppClass)
   * @param arguments     the driver's program arguments
   * @param sparkConf     Spark properties for the cluster
   * @param envVars       environment variables for driver and executors; a value may be a Databricks secret
   *                      reference such as {{secrets/pdi/license}}, which Databricks resolves on the cluster
   * @param idempotencyToken the request ID: a retried submit for the same request starts no second run
   * @param libraries     jars on volumes for the task, in order
   * @param initScripts   cluster init scripts on volumes, in order
   */
  public static ObjectNode build( DatabricksLaunchSettings settings, String runName, String mainClass,
                                  List<String> arguments, Map<String, String> sparkConf, Map<String, String> envVars,
                                  String idempotencyToken, List<String> libraries, List<String> initScripts ) {
    ObjectNode body = JSON.createObjectNode();
    body.put( "run_name", runName );
    body.put( "idempotency_token", idempotencyToken );
    if ( settings.getTimeoutSeconds() > 0 ) {
      body.put( "timeout_seconds", settings.getTimeoutSeconds() );
    }
    ObjectNode task = body.putArray( "tasks" ).addObject();
    task.put( "task_key", TASK_KEY );

    ObjectNode cluster = task.putObject( "new_cluster" );
    cluster.put( "spark_version", settings.getSparkVersion() );
    cluster.put( "node_type_id", settings.getNodeType() );
    cluster.put( "num_workers", settings.getWorkers() );
    cluster.put( "data_security_mode", "SINGLE_USER" ); // dedicated access mode: the MVP's only mode
    if ( settings.getPolicyId() != null ) {
      cluster.put( "policy_id", settings.getPolicyId() );
    }
    ObjectNode conf = cluster.putObject( "spark_conf" );
    if ( settings.getWorkers() == 0 ) {
      // a single-node cluster: without these Databricks starts a driver with no executors, where no task can run
      conf.put( "spark.databricks.cluster.profile", "singleNode" );
      conf.put( "spark.master", "local[*,4]" );
      cluster.putObject( "custom_tags" ).put( "ResourceClass", "SingleNode" );
    }
    sparkConf.forEach( conf::put );
    ObjectNode env = cluster.putObject( "spark_env_vars" );
    envVars.forEach( env::put );
    if ( settings.getClusterLogVolume() != null ) {
      cluster.putObject( "cluster_log_conf" ).putObject( "volumes" ).put( "destination",
        settings.getClusterLogVolume() );
    }
    if ( !initScripts.isEmpty() ) {
      ArrayNode scripts = cluster.putArray( "init_scripts" );
      initScripts.forEach( script -> scripts.addObject().putObject( "volumes" ).put( "destination", script ) );
    }

    ArrayNode jars = task.putArray( "libraries" );
    libraries.forEach( jar -> jars.addObject().put( "jar", jar ) );

    ObjectNode jarTask = task.putObject( "spark_jar_task" );
    jarTask.put( "main_class_name", mainClass );
    ArrayNode parameters = jarTask.putArray( "parameters" );
    arguments.forEach( parameters::add );
    return body;
  }
}
