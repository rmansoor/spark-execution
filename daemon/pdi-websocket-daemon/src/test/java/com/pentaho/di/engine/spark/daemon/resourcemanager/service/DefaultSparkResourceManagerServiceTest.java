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

package com.pentaho.di.engine.spark.daemon.resourcemanager.service;

import com.pentaho.di.engine.spark.daemon.rest.v1.response.SparkAppInfo;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link DefaultSparkResourceManagerService}.
 * <p>
 * The default service is a pass-through / no-op implementation used for
 * local, YARN, and Spark standalone resource managers.
 *
 * @author Hoth Team
 */
public class DefaultSparkResourceManagerServiceTest {

  private DefaultSparkResourceManagerService service;

  @Before
  public void setUp() {
    service = new DefaultSparkResourceManagerService();
  }

  // =========================================================================
  // resolveSparkAppInfo
  // =========================================================================

  @Test
  public void resolveSparkAppInfo_returnsDefaultSparkAppInfo_whenBothProvided() {
    RequestData requestData = mock( RequestData.class );
    SparkAppInfo defaultInfo = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );

    SparkAppInfo result = service.resolveSparkAppInfo( requestData, defaultInfo );

    assertSame( "Default implementation must return the defaultSparkAppInfo unchanged", defaultInfo, result );
  }

  @Test
  public void resolveSparkAppInfo_returnsNull_whenDefaultIsNull() {
    RequestData requestData = mock( RequestData.class );

    SparkAppInfo result = service.resolveSparkAppInfo( requestData, null );

    assertNull( result );
  }

  @Test
  public void resolveSparkAppInfo_returnsDefault_whenRequestDataIsNull() {
    SparkAppInfo defaultInfo = new SparkAppInfo( "app-456", SparkAppHandle.State.FINISHED );

    SparkAppInfo result = service.resolveSparkAppInfo( null, defaultInfo );

    assertSame( defaultInfo, result );
  }

  // =========================================================================
  // postSparkLaunch
  // =========================================================================

  @Test
  public void postSparkLaunch_isNoOp_doesNotRegisterListener() {
    RequestData requestData = mock( RequestData.class );
    SparkAppHandle sparkAppHandle = mock( SparkAppHandle.class );

    service.postSparkLaunch( requestData, sparkAppHandle, "req-001" );

    assertFalse( "postSparkLaunch must not register a listener for the default service",
      service.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void postSparkLaunch_isNoOp_withNullArgs_doesNotRegisterListener() {
    service.postSparkLaunch( null, null, null );

    assertFalse( "postSparkLaunch with null args must not register a listener",
      service.isListenerAlreadyRegistered( null ) );
  }

  // =========================================================================
  // isListenerAlreadyRegistered
  // =========================================================================

  @Test
  public void isListenerAlreadyRegistered_alwaysReturnsFalse() {
    RequestData requestData = mock( RequestData.class );

    assertFalse( service.isListenerAlreadyRegistered( requestData ) );
  }

  @Test
  public void isListenerAlreadyRegistered_returnsFalse_whenRequestDataIsNull() {
    assertFalse( service.isListenerAlreadyRegistered( null ) );
  }

  // =========================================================================
  // enrichSparkProperties (default interface method)
  // =========================================================================

  @Test
  public void enrichSparkProperties_isNoOp_doesNotModifyMap() {
    Map<String, String> sparkProperties = new HashMap<>();
    sparkProperties.put( "spark.existing.key", "existingValue" );

    service.enrichSparkProperties( sparkProperties, "req-001" );

    assertEquals( "Default implementation must not modify spark properties", 1, sparkProperties.size() );
    assertEquals( "existingValue", sparkProperties.get( "spark.existing.key" ) );
  }

  @Test
  public void enrichSparkProperties_isNoOp_onEmptyMap() {
    Map<String, String> sparkProperties = new HashMap<>();

    service.enrichSparkProperties( sparkProperties, "req-001" );

    assertEquals( 0, sparkProperties.size() );
  }

  // =========================================================================
  // cleanupRequest (default interface method)
  // =========================================================================

  @Test
  public void cleanupRequest_isNoOp_doesNotAffectResolve() {
    SparkAppInfo defaultInfo = new SparkAppInfo( "app-1", SparkAppHandle.State.RUNNING );
    RequestData requestData = mock( RequestData.class );

    service.cleanupRequest( "req-001" );

    // resolveSparkAppInfo still returns the default unchanged — cleanup had no effect
    assertSame( defaultInfo, service.resolveSparkAppInfo( requestData, defaultInfo ) );
  }

  @Test
  public void cleanupRequest_isNoOp_withNullRequestId_doesNotAffectResolve() {
    SparkAppInfo defaultInfo = new SparkAppInfo( "app-1", SparkAppHandle.State.RUNNING );
    RequestData requestData = mock( RequestData.class );

    service.cleanupRequest( null );

    assertSame( defaultInfo, service.resolveSparkAppInfo( requestData, defaultInfo ) );
  }

  // =========================================================================
  // cancelRequest
  // =========================================================================

  @Test
  public void cancelRequest_withHandle_callsKill() throws Exception {
    SparkAppHandle handle = mock( SparkAppHandle.class );

    service.cancelRequest( "req-1", null, handle );

    verify( handle ).kill();
  }

  @Test
  public void cancelRequest_nullHandle_throwsCancelRequestException() {
    assertThrows( CancelRequestException.class,
      () -> service.cancelRequest( "req-1", null, null ) );
  }
}

