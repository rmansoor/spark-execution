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

package com.pentaho.di.engine.spark.daemon.rest.v1.converter;

import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import org.apache.spark.launcher.SparkAppHandle;
import org.springframework.stereotype.Component;

/**
 * Utility class for converting SparkAppHandle objects to SparkAppInfo POJOs.
 * This class provides factory methods and converters for creating SparkAppInfo objects
 * from SparkAppHandle objects or other application information.
 *
 * Note: SparkAppInfo is a simple POJO containing only appId and state.
 * All other SparkAppHandle operations are not supported in the POJO.
 *
 * @author Hoth Team
 */
@Component
public class SparkAppConverter {

  /**
   * Converts a SparkAppHandle object to a SparkAppInfo POJO.
   * This method safely handles null inputs by returning null.
   *
   * Extracts only:
   * - appId (SparkAppHandle.getAppId())
   * - state (SparkAppHandle.getState())
   *
   * @param sparkAppHandle the SparkAppHandle to convert
   * @return a SparkAppInfo object containing the app's id and state, or null if sparkAppHandle is null
   */
  public SparkAppInfo toSparkAppInfo( SparkAppHandle sparkAppHandle ) {
    if ( sparkAppHandle == null ) {
      return null;
    }
    return new SparkAppInfo( sparkAppHandle );
  }

  /**
   * Converts a SparkAppHandle object to a SparkAppInfo POJO with explicit parameters.
   * This method provides an alternative way to create SparkAppInfo when you have explicit values.
   *
   * @param sparkAppHandle the SparkAppHandle to extract appId and state from
   * @return a SparkAppInfo object with the same appId and state, or null if sparkAppHandle is null
   */
  public SparkAppInfo createSparkAppInfo( SparkAppHandle sparkAppHandle ) {
    return toSparkAppInfo( sparkAppHandle );
  }

  /**
   * Creates a SparkAppInfo object from explicit application properties.
   * Useful when you have the application properties but not a SparkAppHandle object.
   *
   * @param appId the application identifier
   * @param state the current state of the application
   * @return a SparkAppInfo object with the specified properties
   */
  public SparkAppInfo createSparkAppInfo( String appId, SparkAppHandle.State state ) {
    return new SparkAppInfo( appId, state );
  }

  /**
   * Converts a SparkAppInfo object to another SparkAppInfo object (creates a defensive copy).
   * This is useful for creating immutable copies of SparkAppInfo objects.
   *
   * @param sparkAppInfo the SparkAppInfo to copy
   * @return a new SparkAppInfo object with the same values, or null if input is null
   */
  public SparkAppInfo copySparkAppInfo( SparkAppInfo sparkAppInfo ) {
    if ( sparkAppInfo == null ) {
      return null;
    }
    return new SparkAppInfo( sparkAppInfo.getAppId(), sparkAppInfo.getState() );
  }

  /**
   * Safely extracts Spark application information without throwing exceptions.
   * Returns null if the sparkAppHandle is null.
   *
   * @param sparkAppHandle the SparkAppHandle to extract information from
   * @return a SparkAppInfo object, or null if input is null
   */
  public SparkAppInfo toSparkAppInfoSafe( SparkAppHandle sparkAppHandle ) {
    return toSparkAppInfo( sparkAppHandle );
  }

  /**
   * Safely extracts Spark application information with a default value.
   * Returns a default SparkAppInfo with UNKNOWN state if the sparkAppHandle is null.
   *
   * @param sparkAppHandle the SparkAppHandle to extract information from
   * @param defaultAppId the default app ID to use if sparkAppHandle is null
   * @return a SparkAppInfo object, never null
   */
  public SparkAppInfo toSparkAppInfoSafe( SparkAppHandle sparkAppHandle, String defaultAppId ) {
    if ( sparkAppHandle != null ) {
      return new SparkAppInfo( sparkAppHandle );
    }
    return new SparkAppInfo( defaultAppId, SparkAppHandle.State.UNKNOWN );
  }
}

