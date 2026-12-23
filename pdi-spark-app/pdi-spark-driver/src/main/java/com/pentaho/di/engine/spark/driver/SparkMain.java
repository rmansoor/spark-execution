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

package com.pentaho.di.engine.spark.driver;

import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.sql.SparkSession;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.platform.servicecoordination.api.IServiceBarrier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This is the main class for Spark Driver program execution. It's responsible for initializing the classic kettle
 * environment and creating the Spark Session.
 * <p>
 * Actual execution is handled by the spark-app-bundle. This class waits for execution to complete by blocking on
 * a service barrier with the ID: SPARK_DRIVER available via the constant SPARK_DRIVER_SERVICE_BARRIER_ID
 */
public class SparkMain {
  private static final Logger LOG = LoggerFactory.getLogger( SparkMain.class );
  //messages
  private static final String SPARK_SESSION_FAILURE = "SparkMain.SparkSessionFailure";
  private static final String EXECUTING_SERVICE_ID = "SparkMain.ExecutingServiceId";
  private static final String SERVICE_BARRIER_RELEASED = "SparkMain.ServiceBarrierReleased";
  private static final String SERVICE_BARRIER_FAILED = "SparkMain.ServiceBarrierFailed";
  private static final String SHUTTING_DOWN = "SparkMain.ShuttingDown";
  private static final String PDI_SPARK_EXECUTION_ID = "PDI_SPARK_EXECUTION_ID";
  private static Class<?> PKG = SparkMain.class;

  public static void main( String[] args ) throws Exception {
    SparkSession spark = null;
    int returnStatus = 1;  // assume failure until proven otherwise

    try {
      spark = Util.getSparkSession();
    } catch ( Exception e ) {
      LOG.error( BaseMessages.getString( PKG, SPARK_SESSION_FAILURE ), e );
      System.exit( returnStatus );
    }

    String serviceId = args[ 0 ];
    LOG.info( BaseMessages.getString( PKG, EXECUTING_SERVICE_ID, serviceId ) );
    System.setProperty( PDI_SPARK_EXECUTION_ID, serviceId );

    try {
      // Create a barrier and place a hold on it.
      IServiceBarrier serviceBarrier = SystemManager.getInstance().getServiceBarrier();
      serviceBarrier.hold();
      // The barrier will be released by the Spark Driver Bundle in OSGI when it's finished.
      serviceBarrier.awaitAvailability();
    } catch ( InterruptedException ie ) {
      LOG.debug( BaseMessages.getString( PKG, SERVICE_BARRIER_RELEASED ) );
      returnStatus = 0;
    } catch ( Exception e ) {
      LOG.error( BaseMessages.getString( PKG, SERVICE_BARRIER_FAILED ), e );
    } finally {
      // Temporary fix to close app
      LOG.debug( BaseMessages.getString( PKG, SHUTTING_DOWN ) );
      spark.stop();
      KettleEnvironment.shutdown();
      System.exit( returnStatus );
    }
  }
}
