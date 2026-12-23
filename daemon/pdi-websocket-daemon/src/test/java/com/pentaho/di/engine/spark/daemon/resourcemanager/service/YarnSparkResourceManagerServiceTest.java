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

import com.pentaho.di.engine.spark.daemon.resourcemanager.service.CancelRequestException;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.client.api.YarnClient;
import org.apache.hadoop.yarn.exceptions.YarnException;
import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Test;

import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link YarnSparkResourceManagerService}.
 * <p>
 * Uses a package-private test subclass to supply a mock {@link YarnClient} via
 * {@link YarnSparkResourceManagerService#createAndStartYarnClient()}, which avoids
 * a real Hadoop cluster connection while still exercising all three cancel paths.
 *
 * @author Hoth Team
 */
public class YarnSparkResourceManagerServiceTest {

  private static final String REQUEST_ID = "9405ac55-af12-4672-a9e9-b108b008f52f";
  private static final String APP_ID     = "application_1234567890_0001";

  // =========================================================================
  // cancelRequest — appId present: delegates to YarnClient.killApplication
  // =========================================================================

  @Test
  public void cancelRequest_withAppId_killsApplicationViaYarnClient() throws Exception {
    YarnClient mockYarnClient = mock( YarnClient.class );
    YarnSparkResourceManagerService service = serviceWithMockClient( mockYarnClient );

    service.cancelRequest( REQUEST_ID, APP_ID, null );

    verify( mockYarnClient ).killApplication( ApplicationId.fromString( APP_ID ) );
    verify( mockYarnClient ).stop();
  }

  @Test
  public void cancelRequest_withAppId_stopsClientInFinallyOnFailure() throws Exception {
    YarnClient mockYarnClient = mock( YarnClient.class );
    doThrow( new YarnException( "RM unreachable" ) )
      .when( mockYarnClient ).killApplication( any( ApplicationId.class ) );
    YarnSparkResourceManagerService service = serviceWithMockClient( mockYarnClient );

    try {
      service.cancelRequest( REQUEST_ID, APP_ID, null );
      fail( "Expected CancelRequestException" );
    } catch ( CancelRequestException e ) {
      // expected
    }

    // YarnClient.stop() must be called even when killApplication throws
    verify( mockYarnClient ).stop();
  }

  @Test( expected = CancelRequestException.class )
  public void cancelRequest_yarnClientThrowsYarnException_wrapsCancelRequestException() throws Exception {
    YarnClient mockYarnClient = mock( YarnClient.class );
    doThrow( new YarnException( "RM unreachable" ) )
      .when( mockYarnClient ).killApplication( any( ApplicationId.class ) );
    YarnSparkResourceManagerService service = serviceWithMockClient( mockYarnClient );

    service.cancelRequest( REQUEST_ID, APP_ID, null );
  }

  @Test( expected = CancelRequestException.class )
  public void cancelRequest_yarnClientThrowsIOException_wrapsCancelRequestException() throws Exception {
    YarnClient mockYarnClient = mock( YarnClient.class );
    doThrow( new IOException( "connection reset" ) )
      .when( mockYarnClient ).killApplication( any( ApplicationId.class ) );
    YarnSparkResourceManagerService service = serviceWithMockClient( mockYarnClient );

    service.cancelRequest( REQUEST_ID, APP_ID, null );
  }

  // =========================================================================
  // cancelRequest — appId null, handle present: delegates to SparkAppHandle
  // =========================================================================

  @Test
  public void cancelRequest_withNullAppIdAndHandle_killsViaSparkAppHandle() throws Exception {
    SparkAppHandle mockHandle = mock( SparkAppHandle.class );
    YarnSparkResourceManagerService service = serviceWithMockClient( mock( YarnClient.class ) );

    service.cancelRequest( REQUEST_ID, null, mockHandle );

    verify( mockHandle ).kill();
  }

  @Test
  public void cancelRequest_withNullAppIdAndHandle_doesNotContactYarnClient() throws Exception {
    YarnClient mockYarnClient = mock( YarnClient.class );
    SparkAppHandle mockHandle = mock( SparkAppHandle.class );
    YarnSparkResourceManagerService service = serviceWithMockClient( mockYarnClient );

    service.cancelRequest( REQUEST_ID, null, mockHandle );

    verify( mockYarnClient, never() ).killApplication( any( ApplicationId.class ) );
  }

  // =========================================================================
  // cancelRequest — both null: throws IllegalStateException
  // =========================================================================

  @Test
  public void cancelRequest_nullAppIdAndNullHandle_throwsCancelRequestException() throws Exception {
    YarnSparkResourceManagerService service = serviceWithMockClient( mock( YarnClient.class ) );

    try {
      service.cancelRequest( REQUEST_ID, null, null );
      fail( "Expected CancelRequestException" );
    } catch ( CancelRequestException e ) {
      assertEquals(
        "Cannot cancel YARN request '" + REQUEST_ID + "': no appId or SparkAppHandle available.",
        e.getMessage() );
    }
  }

  // =========================================================================
  // helpers
  // =========================================================================

  /**
   * Returns a {@link YarnSparkResourceManagerService} whose
   * {@link YarnSparkResourceManagerService#createAndStartYarnClient()} is overridden
   * to return the supplied mock, bypassing the real Hadoop cluster connection.
   */
  private YarnSparkResourceManagerService serviceWithMockClient( YarnClient mockYarnClient ) {
    return new YarnSparkResourceManagerService() {
      @Override
      YarnClient createAndStartYarnClient() {
        return mockYarnClient;
      }
    };
  }
}
