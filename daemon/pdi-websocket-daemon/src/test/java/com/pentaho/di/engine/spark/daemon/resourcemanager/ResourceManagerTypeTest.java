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

import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * Unit tests for {@link ResourceManagerType#fromSparkMaster(String)}.
 *
 * @author Hoth Team
 */
public class ResourceManagerTypeTest {

  @Test
  public void fromSparkMaster_local_returnsLocal() {
    assertEquals( ResourceManagerType.LOCAL, ResourceManagerType.fromSparkMaster( "local" ) );
  }

  @Test
  public void fromSparkMaster_localStar_returnsLocal() {
    assertEquals( ResourceManagerType.LOCAL, ResourceManagerType.fromSparkMaster( "local[*]" ) );
  }

  @Test
  public void fromSparkMaster_localN_returnsLocal() {
    assertEquals( ResourceManagerType.LOCAL, ResourceManagerType.fromSparkMaster( "local[4]" ) );
  }

  @Test
  public void fromSparkMaster_yarn_returnsYarn() {
    assertEquals( ResourceManagerType.YARN, ResourceManagerType.fromSparkMaster( "yarn" ) );
  }

  @Test
  public void fromSparkMaster_yarnUpperCase_returnsYarn() {
    assertEquals( ResourceManagerType.YARN, ResourceManagerType.fromSparkMaster( "YARN" ) );
  }

  @Test
  public void fromSparkMaster_k8sUrl_returnsKubernetes() {
    assertEquals( ResourceManagerType.KUBERNETES,
      ResourceManagerType.fromSparkMaster( "k8s://https://my-cluster:6443" ) );
  }

  @Test
  public void fromSparkMaster_sparkUrl_returnsStandalone() {
    assertEquals( ResourceManagerType.SPARK,
      ResourceManagerType.fromSparkMaster( "spark://master:7077" ) );
  }

  @Test
  public void fromSparkMaster_null_returnsUnknown() {
    assertEquals( ResourceManagerType.UNKNOWN, ResourceManagerType.fromSparkMaster( null ) );
  }

  @Test
  public void fromSparkMaster_blank_returnsUnknown() {
    assertEquals( ResourceManagerType.UNKNOWN, ResourceManagerType.fromSparkMaster( "   " ) );
  }

  @Test
  public void fromSparkMaster_empty_returnsUnknown() {
    assertEquals( ResourceManagerType.UNKNOWN, ResourceManagerType.fromSparkMaster( "" ) );
  }

  @Test
  public void fromSparkMaster_unrecognised_returnsUnknown() {
    assertEquals( ResourceManagerType.UNKNOWN, ResourceManagerType.fromSparkMaster( "mesos://host:5050" ) );
  }
}
