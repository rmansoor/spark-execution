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

package com.pentaho.di.engine.spark.daemon.rest.v1.response;

import com.pentaho.di.engine.spark.daemon.resourcemanager.ResourceManagerType;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for {@link CancelV1Response} static factory methods.
 *
 * @author Hoth Team
 */
public class CancelV1ResponseTest {

  private static final String REQUEST_UUID = "ff035d09-472b-4f7d-8cdf-916899d8d7d0";
  private static final String APP_ID = "application_1758641641747_0001";

  // ---------------------------------------------------------------------------
  // success()
  // ---------------------------------------------------------------------------

  @Test
  public void success_setsSuccessTrue() {
    CancelV1Response r = CancelV1Response.success( REQUEST_UUID, APP_ID, ResourceManagerType.YARN );
    assertTrue( r.isSuccess() );
  }

  @Test
  public void success_setsStatusType() {
    CancelV1Response r = CancelV1Response.success( REQUEST_UUID, APP_ID, ResourceManagerType.YARN );
    assertEquals( CancelV1Response.StatusType.SUCCESS, r.getStatusType() );
  }

  @Test
  public void success_setsRequestUUID() {
    CancelV1Response r = CancelV1Response.success( REQUEST_UUID, APP_ID, ResourceManagerType.YARN );
    assertEquals( REQUEST_UUID, r.getRequestUUID() );
  }

  @Test
  public void success_setsResourceManager() {
    CancelV1Response r = CancelV1Response.success( REQUEST_UUID, APP_ID, ResourceManagerType.KUBERNETES );
    assertEquals( "kubernetes", r.getResourceManager() );
  }

  @Test
  public void success_nullAppId_sparkAppIsNull() {
    CancelV1Response r = CancelV1Response.success( REQUEST_UUID, null, ResourceManagerType.KUBERNETES );
    assertNull( r.getSparkApp() );
  }

  @Test
  public void success_withAppId_sparkAppIsSet() {
    CancelV1Response r = CancelV1Response.success( REQUEST_UUID, APP_ID, ResourceManagerType.YARN );
    assertNotNull( r.getSparkApp() );
    assertEquals( APP_ID, r.getSparkApp().getAppId() );
  }

  // ---------------------------------------------------------------------------
  // notFound()
  // ---------------------------------------------------------------------------

  @Test
  public void notFound_setsSuccessFalse() {
    CancelV1Response r = CancelV1Response.notFound( REQUEST_UUID );
    assertFalse( r.isSuccess() );
  }

  @Test
  public void notFound_setsStatusType() {
    CancelV1Response r = CancelV1Response.notFound( REQUEST_UUID );
    assertEquals( CancelV1Response.StatusType.NOT_FOUND, r.getStatusType() );
  }

  @Test
  public void notFound_setsRequestUUID() {
    CancelV1Response r = CancelV1Response.notFound( REQUEST_UUID );
    assertEquals( REQUEST_UUID, r.getRequestUUID() );
  }

  @Test
  public void notFound_messageIsNotBlank() {
    CancelV1Response r = CancelV1Response.notFound( REQUEST_UUID );
    assertNotNull( r.getMessage() );
    assertFalse( r.getMessage().isBlank() );
  }

  // ---------------------------------------------------------------------------
  // alreadyTerminal()
  // ---------------------------------------------------------------------------

  @Test
  public void alreadyTerminal_setsSuccessFalse() {
    CancelV1Response r = CancelV1Response.alreadyTerminal( REQUEST_UUID, null, ResourceManagerType.LOCAL );
    assertFalse( r.isSuccess() );
  }

  @Test
  public void alreadyTerminal_setsStatusType() {
    CancelV1Response r = CancelV1Response.alreadyTerminal( REQUEST_UUID, null, ResourceManagerType.LOCAL );
    assertEquals( CancelV1Response.StatusType.ALREADY_TERMINAL, r.getStatusType() );
  }

  @Test
  public void alreadyTerminal_setsRequestUUID() {
    CancelV1Response r = CancelV1Response.alreadyTerminal( REQUEST_UUID, null, ResourceManagerType.YARN );
    assertEquals( REQUEST_UUID, r.getRequestUUID() );
  }

  // ---------------------------------------------------------------------------
  // error()
  // ---------------------------------------------------------------------------

  @Test
  public void error_setsSuccessFalse() {
    CancelV1Response r = CancelV1Response.error( REQUEST_UUID, "something went wrong", ResourceManagerType.YARN );
    assertFalse( r.isSuccess() );
  }

  @Test
  public void error_setsStatusType() {
    CancelV1Response r = CancelV1Response.error( REQUEST_UUID, "msg", ResourceManagerType.YARN );
    assertEquals( CancelV1Response.StatusType.ERROR, r.getStatusType() );
  }

  @Test
  public void error_messageContainsErrorDetail() {
    CancelV1Response r = CancelV1Response.error( REQUEST_UUID, "timeout", ResourceManagerType.YARN );
    assertTrue( r.getMessage().contains( "timeout" ) );
  }

  @Test
  public void error_nullRmType_resourceManagerIsNull() {
    CancelV1Response r = CancelV1Response.error( REQUEST_UUID, "msg", null );
    assertNull( r.getResourceManager() );
  }

  // ---------------------------------------------------------------------------
  // version
  // ---------------------------------------------------------------------------

  @Test
  public void success_versionIsSet() {
    CancelV1Response r = CancelV1Response.success( REQUEST_UUID, null, ResourceManagerType.LOCAL );
    assertNotNull( r.getVersion() );
    assertFalse( r.getVersion().isBlank() );
  }
}
