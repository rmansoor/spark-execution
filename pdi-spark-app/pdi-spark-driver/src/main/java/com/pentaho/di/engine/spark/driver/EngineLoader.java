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
import org.apache.spark.SparkConf;
import org.pentaho.di.engine.api.Engine;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.NoSuchElementException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class EngineLoader {

  private static final Logger LOG = LoggerFactory.getLogger( EngineLoader.class );
  private static final Class<?> PKG = EngineLoader.class;
  private static final long ENGINE_LOAD_TIMEOUT = 120;
  private static final String SPARK = "spark";
  private static final String SPARK_ENGINE_TIMEOUT = "spark.engine.timeout";
  //messages
  private static final String FAILED_TO_LOAD_SPARK_ENGINE = "EngineLoader.FailedToLoadSparkEngine";
  private static final String UNABLE_TO_PRASE_TIMEOUT = "Unable to parse engine timeout.  Using default value of '%s.'";

  private EngineLoader() {
  }

  @SuppressWarnings( { "squid:S00112", "squid:S2142" } ) // This need to be runtime exception to make it back to the PDI
  public static Engine load() {
    try {
      return SystemManager.getInstance().loadEngine( SPARK ).get( fetchTimeout(), TimeUnit.SECONDS );
    } catch ( InterruptedException | ExecutionException | TimeoutException e ) {
      throw new RuntimeException( BaseMessages.getString( PKG, FAILED_TO_LOAD_SPARK_ENGINE ), e );
    }
  }

  static long fetchTimeout() {
    try {
      // Read in the "spark" properties
      SparkConf sparkConf = new SparkConf();
      String timeout = sparkConf.get( SPARK_ENGINE_TIMEOUT );
      return safeParseTimeout( timeout );
    } catch ( NoSuchElementException e ) {
      return ENGINE_LOAD_TIMEOUT;
    }
  }

  static long safeParseTimeout( String timeout ) {
    try {
      return Integer.parseInt( timeout );
    } catch ( Exception e ) {
      LOG.warn( String.format( UNABLE_TO_PRASE_TIMEOUT, ENGINE_LOAD_TIMEOUT ), e );
      return ENGINE_LOAD_TIMEOUT;
    }
  }

}
