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

package com.pentaho.di.engine.spark.daemon.resourcemanager;

import org.apache.spark.SparkMasterRegex;

/**
 * Identifies the Spark resource manager in use, derived from the {@code spark.master} property.
 * <p>
 * Placed in the {@code resourcemanager} package alongside the service interfaces it supports,
 * rather than in the REST transport layer.
 *
 * @author Hoth Team
 */
public enum ResourceManagerType {

  /** {@code spark.master=local} or {@code spark.master=local[*]} — dev/test only */
  LOCAL,

  /** {@code spark.master=yarn} */
  YARN,

  /** {@code spark.master=k8s://...} — detected via {@link SparkMasterRegex#KUBERNETES_REGEX()} */
  KUBERNETES,

  /** {@code spark.master=spark://...} */
  SPARK,

  /** Unrecognised or null master value */
  UNKNOWN;

  /**
   * Derives the resource manager type from a {@code spark.master} value.
   *
   * @param sparkMaster the value of the {@code spark.master} Spark property; may be {@code null}
   * @return the matching {@link ResourceManagerType}, never {@code null}
   */
  public static ResourceManagerType fromSparkMaster( String sparkMaster ) {
    if ( sparkMaster == null || sparkMaster.isBlank() ) {
      return UNKNOWN;
    } else if ( "local".equalsIgnoreCase( sparkMaster ) || SparkMasterRegex.LOCAL_N_REGEX().findFirstIn( sparkMaster )
      .isDefined() || SparkMasterRegex.LOCAL_N_FAILURES_REGEX().findFirstIn( sparkMaster ).isDefined()
      || SparkMasterRegex.LOCAL_CLUSTER_REGEX().findFirstIn( sparkMaster ).isDefined() ) {
      return LOCAL;
    } else if ( "yarn".equalsIgnoreCase( sparkMaster ) ) {
      return YARN;
    } else if ( SparkMasterRegex.KUBERNETES_REGEX().findFirstIn( sparkMaster ).isDefined() ) {
      return KUBERNETES;
    } else if ( SparkMasterRegex.SPARK_REGEX().findFirstIn( sparkMaster ).isDefined() ) {
      return SPARK;
    } return UNKNOWN;
  }
}
