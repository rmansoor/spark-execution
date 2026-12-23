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

package com.pentaho.di.engine.spark.daemon.rest.v1.endpoint;

import com.pentaho.di.engine.spark.daemon.rest.v1.controller.RequestV1Controller;
import com.pentaho.di.engine.spark.daemon.rest.v1.response.CancelV1Response;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;
import org.mockito.quality.Strictness;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the cancel endpoint in {@link RequestServerV1Endpoint}.
 * Verifies delegation to the controller and HTTP status mapping via {@link CancelV1Response.StatusType}.
 *
 * @author Hoth Team
 */
public class RequestServerV1CancelEndpointTest {

  @Rule
  public MockitoRule mockitoRule = MockitoJUnit.rule().strictness( Strictness.STRICT_STUBS );

  private static final String REQUEST_UUID = "ff035d09-472b-4f7d-8cdf-916899d8d7d0";

  @InjectMocks
  private RequestServerV1Endpoint endpoint;

  @Mock
  private RequestV1Controller requestV1Controller;

  @Test
  public void cancelRequest_success_returns200() {
    CancelV1Response successResponse = CancelV1Response.success( REQUEST_UUID, "app_123", null );
    when( requestV1Controller.cancelRequest( REQUEST_UUID ) ).thenReturn( successResponse );

    ResponseEntity<CancelV1Response> result = endpoint.cancelRequest( REQUEST_UUID );

    assertEquals( HttpStatus.OK, result.getStatusCode() );
    assertEquals( successResponse, result.getBody() );
    verify( requestV1Controller ).cancelRequest( REQUEST_UUID );
  }

  @Test
  public void cancelRequest_notFound_returns404() {
    when( requestV1Controller.cancelRequest( REQUEST_UUID ) )
      .thenReturn( CancelV1Response.notFound( REQUEST_UUID ) );

    ResponseEntity<CancelV1Response> result = endpoint.cancelRequest( REQUEST_UUID );

    assertEquals( HttpStatus.NOT_FOUND, result.getStatusCode() );
  }

  @Test
  public void cancelRequest_alreadyTerminal_returns409() {
    when( requestV1Controller.cancelRequest( REQUEST_UUID ) )
      .thenReturn( CancelV1Response.alreadyTerminal( REQUEST_UUID, null, null ) );

    ResponseEntity<CancelV1Response> result = endpoint.cancelRequest( REQUEST_UUID );

    assertEquals( HttpStatus.CONFLICT, result.getStatusCode() );
  }

  @Test
  public void cancelRequest_error_returns500() {
    when( requestV1Controller.cancelRequest( REQUEST_UUID ) )
      .thenReturn( CancelV1Response.error( REQUEST_UUID, "YARN unavailable", null ) );

    ResponseEntity<CancelV1Response> result = endpoint.cancelRequest( REQUEST_UUID );

    assertEquals( HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode() );
  }

  @Test
  public void cancelRequest_controllerThrowsException_returns500() {
    when( requestV1Controller.cancelRequest( REQUEST_UUID ) )
      .thenThrow( new RuntimeException( "unexpected" ) );

    ResponseEntity<CancelV1Response> result = endpoint.cancelRequest( REQUEST_UUID );

    assertEquals( HttpStatus.INTERNAL_SERVER_ERROR, result.getStatusCode() );
    assertNotNull( result.getBody() );
    assertEquals( CancelV1Response.StatusType.ERROR, result.getBody().getStatusType() );
  }
}
