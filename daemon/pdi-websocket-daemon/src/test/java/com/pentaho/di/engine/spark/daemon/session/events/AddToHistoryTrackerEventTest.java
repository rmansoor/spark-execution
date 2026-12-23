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

package com.pentaho.di.engine.spark.daemon.session.events;

import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTrackerHistory;
import jakarta.websocket.Session;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.pentaho.di.engine.api.remote.ExecutionRequest;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for AddToHistoryTrackerEvent.
 * Tests that removed requests are properly added to the session history.
 *
 * @author njordan
 */
public class AddToHistoryTrackerEventTest {

  private static final String REQUEST_ID = "test-request-123";
  private static final String USER_ID = "testUser";
  private static final String DRIVER_MEMORY = "4g";
  private static final String EXECUTOR_MEMORY = "2g";

  private AddToHistoryTrackerEvent addToHistoryTrackerEvent;

  @Mock
  private SessionTrackerHistory sessionTrackerHistory;

  @Mock
  private Session clientSession;

  @Mock
  private ExecutionRequest executionRequest;

  private AutoCloseable closeable;

  @Before
  public void setUp() {
    closeable = MockitoAnnotations.openMocks( this );
    addToHistoryTrackerEvent = new AddToHistoryTrackerEvent();
  }

  @After
  public void tearDown() throws Exception {
    if ( closeable != null ) {
      closeable.close();
    }
  }

  /**
   * Test that afterRemoveRequest adds request to history when sessionTrackerHistory is set
   */
  @Test
  public void testAfterRemoveRequestAddsToHistory() {
    // Arrange
    RequestData requestData = createRequestData( REQUEST_ID );
    setSessionTrackerHistory( addToHistoryTrackerEvent, sessionTrackerHistory );

    // Act
    addToHistoryTrackerEvent.afterRemoveRequest( REQUEST_ID, requestData );

    // Assert
    verify( sessionTrackerHistory ).addRequestToHistory( REQUEST_ID, requestData );
  }

  /**
   * Test that afterRemoveRequest does nothing when sessionTrackerHistory is null
   */
  @Test
  public void testAfterRemoveRequestWithNullSessionTrackerHistory() {
    // Arrange
    RequestData requestData = createRequestData( REQUEST_ID );
    // Don't set sessionTrackerHistory - it should be null by default

    // Act - should not throw exception
    addToHistoryTrackerEvent.afterRemoveRequest( REQUEST_ID, requestData );

    // Assert - no interaction with sessionTrackerHistory since it's null
    // No exception means test passes
  }

  /**
   * Test that afterRemoveRequest handles null requestId
   */
  @Test
  public void testAfterRemoveRequestWithNullRequestId() {
    // Arrange
    RequestData requestData = createRequestData( REQUEST_ID );
    setSessionTrackerHistory( addToHistoryTrackerEvent, sessionTrackerHistory );

    // Act
    addToHistoryTrackerEvent.afterRemoveRequest( null, requestData );

    // Assert
    verify( sessionTrackerHistory ).addRequestToHistory( null, requestData );
  }

  /**
   * Test that afterRemoveRequest handles null requestData
   */
  @Test
  public void testAfterRemoveRequestWithNullRequestData() {
    // Arrange
    setSessionTrackerHistory( addToHistoryTrackerEvent, sessionTrackerHistory );

    // Act
    addToHistoryTrackerEvent.afterRemoveRequest( REQUEST_ID, null );

    // Assert
    verify( sessionTrackerHistory ).addRequestToHistory( REQUEST_ID, null );
  }

  /**
   * Test that afterRemoveRequest handles both null requestId and requestData
   */
  @Test
  public void testAfterRemoveRequestWithNullRequestIdAndRequestData() {
    // Arrange
    setSessionTrackerHistory( addToHistoryTrackerEvent, sessionTrackerHistory );

    // Act
    addToHistoryTrackerEvent.afterRemoveRequest( null, null );

    // Assert
    verify( sessionTrackerHistory ).addRequestToHistory( null, null );
  }

  /**
   * Test that afterAddRequest does nothing (inherited from BaseSessionTrackerEvent)
   */
  @Test
  public void testAfterAddRequestDoesNothing() {
    // Arrange
    RequestData requestData = createRequestData( REQUEST_ID );
    setSessionTrackerHistory( addToHistoryTrackerEvent, sessionTrackerHistory );

    // Act
    addToHistoryTrackerEvent.afterAddRequest( REQUEST_ID, requestData );

    // Assert - addRequestToHistory should not be called
    verify( sessionTrackerHistory, never() ).addRequestToHistory( REQUEST_ID, requestData );
  }

  /**
   * Test that multiple consecutive afterRemoveRequest calls all add to history
   */
  @Test
  public void testMultipleAfterRemoveRequestCalls() {
    // Arrange
    RequestData requestData1 = createRequestData( "request-1" );
    RequestData requestData2 = createRequestData( "request-2" );
    RequestData requestData3 = createRequestData( "request-3" );
    setSessionTrackerHistory( addToHistoryTrackerEvent, sessionTrackerHistory );

    // Act
    addToHistoryTrackerEvent.afterRemoveRequest( "request-1", requestData1 );
    addToHistoryTrackerEvent.afterRemoveRequest( "request-2", requestData2 );
    addToHistoryTrackerEvent.afterRemoveRequest( "request-3", requestData3 );

    // Assert
    verify( sessionTrackerHistory ).addRequestToHistory( "request-1", requestData1 );
    verify( sessionTrackerHistory ).addRequestToHistory( "request-2", requestData2 );
    verify( sessionTrackerHistory ).addRequestToHistory( "request-3", requestData3 );
  }

  /**
   * Test that afterRemoveRequest passes the exact same RequestData object to history
   */
  @Test
  public void testAfterRemoveRequestPassesSameRequestDataObject() {
    // Arrange
    RequestData requestData = createRequestData( REQUEST_ID );
    setSessionTrackerHistory( addToHistoryTrackerEvent, sessionTrackerHistory );

    // Act
    addToHistoryTrackerEvent.afterRemoveRequest( REQUEST_ID, requestData );

    // Assert - verify the exact same object reference is passed
    verify( sessionTrackerHistory ).addRequestToHistory( REQUEST_ID, requestData );
  }

  /**
   * Helper method to create a RequestData object for testing
   */
  private RequestData createRequestData( String requestId ) {
    when( executionRequest.getRequestId() ).thenReturn( requestId );

    RequestData.Builder builder = new RequestData.Builder();
    builder.withRequestID( requestId )
           .withUserID( USER_ID )
           .withClientSession( clientSession )
           .withExecutionRequest( executionRequest )
           .withReuseSparkContext( true )
           .withDriverMemory( DRIVER_MEMORY )
           .withExecutorMemory( EXECUTOR_MEMORY );

    return builder.build();
  }

  /**
   * Helper method to set the sessionTrackerHistory field using reflection
   * since it's @Autowired(required = false) and not exposed via setter
   */
  private void setSessionTrackerHistory( AddToHistoryTrackerEvent event, SessionTrackerHistory history ) {
    try {
      java.lang.reflect.Field field = AddToHistoryTrackerEvent.class.getDeclaredField( "sessionTrackerHistory" );
      field.setAccessible( true );
      field.set( event, history );
    } catch ( Exception e ) {
      throw new RuntimeException( "Failed to set sessionTrackerHistory field", e );
    }
  }
}

