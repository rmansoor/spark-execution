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

package com.pentaho.di.engine.spark.daemon.spark;

/**
 * Enum containing all spark properties that will be blacklisted.
 * <p>
 * We allow users to specify any number of standard spark config properties to control how they want their spark jobs to
 * be configured. . However, some properties are set by AEL and allowing users to add / modify them could destablize
 * AEL. This enum contains all the properties that can not be set by the user and will be ignored.
 * <p>
 * Created by: Joe Rice
 */
public enum SparkPropertyBlacklistEnum {
  SPARK_MASTER_PROP( "spark.master" ),
  SPARK_JARS_PROP( "spark.jars" ),
  SPARK_APP_NAME( "spark.app.name" ),
  SPARK_KUBERNETES_DRIVER_LABEL_REQUEST_ID( "spark.kubernetes.driver.label.spark-execution-request-id" ),
  SPARK_KUBERNETES_EXECUTOR_LABEL_REQUEST_ID( "spark.kubernetes.executor.label.spark-execution-request-id" );


  private String sparkPropertyName;

  /**
   * Constructor
   *
   * @param sparkPropertyName - the spark property name to set for this enumeration
   */
  SparkPropertyBlacklistEnum( String sparkPropertyName ) {
    this.sparkPropertyName = sparkPropertyName;
  }

  /**
   * Checks if a given sparkPropertyName is blacklisted or not.
   *
   * @param sparkPropertyName - the name of the spark property to check
   * @return true if sparkPropertyName is one of the blacklisted spark property enums.  False if sparkPropertyName is
   * NOT one of the blacklisted spark properties
   */
  public static boolean isSparkPropertyBlacklisted( String sparkPropertyName ) {
    return getSparkPropBlacklistEnum( sparkPropertyName ) != null;
  }

  /**
   * Returns an enumeration for a given sparkPropertyName
   *
   * @param sparkPropertyName - a string of the spark property name to get the enumeration for
   * @return the enumeration representing the spark property name passed in.  Returns null if there is no Enumeration
   * for the spark property name.
   */
  public static SparkPropertyBlacklistEnum getSparkPropBlacklistEnum( String sparkPropertyName ) {
    SparkPropertyBlacklistEnum[] enumValues = values();

    if ( sparkPropertyName == null || sparkPropertyName.trim().isEmpty() ) {
      return null;
    }

    for ( SparkPropertyBlacklistEnum blacklistProp : enumValues ) {
      if ( blacklistProp.getSparkPropertyName().equalsIgnoreCase( sparkPropertyName ) ) {
        return blacklistProp;
      }
    }

    return null;
  }

  /**
   * Getter for spark property name
   *
   * @return spark property name for this enumeration
   */
  public String getSparkPropertyName() {
    return sparkPropertyName;
  }

}
