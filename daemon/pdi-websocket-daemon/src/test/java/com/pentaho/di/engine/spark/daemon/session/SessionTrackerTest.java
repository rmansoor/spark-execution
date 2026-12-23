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

package com.pentaho.di.engine.spark.daemon.session;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.session.events.SessionTrackerEvent;
import com.pentaho.di.engine.spark.daemon.spark.ExecutionRequestUtil;
import jakarta.websocket.Session;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;
import org.mockito.quality.Strictness;
import org.pentaho.di.core.Const;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.engine.model.ActingPrincipal;

import java.security.Principal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

/**
 * Unit tests for SessionTracker.
 *
 * @author fcamara
 */
public class SessionTrackerTest {

  @Rule
  public MockitoRule mockitoRule = MockitoJUnit.rule().strictness( Strictness.LENIENT );
  private static final String REQ_ID = "request1";
  private static final String SPARK_4GB = "4gb";
  private static final String SPARK_5GB = "5gb";
  private static final String SPARK_6GB = "6gb";
  private static final String SPARK_7GB = "7gb";
  private static final String ANONYMOUS_CLIENT_SESSION = "anonymousClientSession";
  private static final String ANONYMOUS_DRIVER_SESSION = "anonymousDriverSession";
  private static final String ANONYMOUS_DRIVER_SESSION2 = "anonymousDriverSession2";
  private static final String SUZY_CLIENT_SESSION = "suzyClientSession";
  private static final String SUZY_DRIVER_SESSION = "suzyDriverSession";
  private static final String SUZY_CLIENT_SESSION_NREUSE = "suzyClientSessionNoReuse";
  private static final String SUZY_DRIVER_SESSION_NREUSE = "suzyDriverSessionNoReuse";
  private static final String SUZY = "suzy";
  private static final String BOB = "bob";

  @InjectMocks
  private SessionTracker sessionTracker;

  @Mock
  private SessionHelper sessionHelper;

  @Mock
  private ExecutionRequestUtil executionRequestUtil;

  @Mock private ApplicationProperties applicationProperties4gb;
  @Mock private ApplicationProperties applicationProperties5gb;
  @Mock private ApplicationProperties applicationProperties6gb;
  @Mock private ApplicationProperties applicationPropertiesDiffMem;
  @Mock private ApplicationProperties applicationPropertiesDiffMem2;
  @Mock private Principal suzyPrincipal;
  @Mock private Session anonymousClientSession;
  @Mock private Session anonymousDriverSession;
  @Mock private Session anonymousDriverSession2;
  @Mock private Session suzyClientSession;
  @Mock private Session suzyDriverSession;
  @Mock private Session suzyClientSessionNoReuse;
  @Mock private Session suzyDriverSessionNoReuse;

  private ExecutionRequest anonymousExecutionRequest1;
  private ExecutionRequest anonymousExecutionRequest2;
  private ExecutionRequest suzyExecutionRequest1;
  private ExecutionRequest suzyExecutionRequestNoReuse;

  /**
   * Test helper class that implements SessionTrackerEvent to capture and verify event calls.
   * Can track both afterAddRequest and afterRemoveRequest calls.
   */
  static class TestSessionTrackerEvent implements SessionTrackerEvent {
    private String capturedAddRequestId;
    private RequestData capturedAddRequestData;
    private int addCallCount = 0;

    private String capturedRemoveRequestId;
    private RequestData capturedRemoveRequestData;
    private int removeCallCount = 0;

    @Override
    public void afterAddRequest( String requestId, RequestData requestData ) {
      this.capturedAddRequestId = requestId;
      this.capturedAddRequestData = requestData;
      this.addCallCount++;
    }

    @Override
    public void afterRemoveRequest( String requestId, RequestData requestData ) {
      this.capturedRemoveRequestId = requestId;
      this.capturedRemoveRequestData = requestData;
      this.removeCallCount++;
    }

    public String getCapturedAddRequestId() {
      return capturedAddRequestId;
    }

    public RequestData getCapturedAddRequestData() {
      return capturedAddRequestData;
    }

    public int getAddCallCount() {
      return addCallCount;
    }

    public String getCapturedRemoveRequestId() {
      return capturedRemoveRequestId;
    }

    public RequestData getCapturedRemoveRequestData() {
      return capturedRemoveRequestData;
    }

    public int getRemoveCallCount() {
      return removeCallCount;
    }
  }

  @Before
  public void setUp() {
    //principal settings
    when( suzyPrincipal.getName() ).thenReturn( SUZY );

    //requests - create execution requests with environment maps
    Map<String, Object> env1 = new HashMap<>();
    env1.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, "anonymousTransformation1" );
    anonymousExecutionRequest1 =
      new ExecutionRequest( null, env1, null, null, LogLevel.DEBUG, ActingPrincipal.ANONYMOUS );

    Map<String, Object> env2 = new HashMap<>();
    env2.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, "anonymousTransformation2" );
    anonymousExecutionRequest2 =
      new ExecutionRequest( null, env2, null, null, LogLevel.DEBUG, ActingPrincipal.ANONYMOUS );

    Map<String, Object> env3 = new HashMap<>();
    env3.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, "suzyTransformation1" );
    suzyExecutionRequest1 = new ExecutionRequest( null, env3, null, null, LogLevel.DEBUG, suzyPrincipal );

    Map<String, Object> env4 = new HashMap<>();
    env4.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, "suzyTransformationNoReuse" );
    suzyExecutionRequestNoReuse = new ExecutionRequest( null, env4, null, null, LogLevel.DEBUG, suzyPrincipal );

    anonymousExecutionRequest1.setReuseSparkContext( true );
    anonymousExecutionRequest2.setReuseSparkContext( true );
    suzyExecutionRequest1.setReuseSparkContext( true );
    suzyExecutionRequestNoReuse.setReuseSparkContext( false );

    //sessionHelper setup
    when( sessionHelper.getUserId( applicationProperties4gb, ActingPrincipal.ANONYMOUS ) )
      .thenReturn( SessionHelper.ANONYMOUS_USER );
    when( sessionHelper.getUserId( applicationProperties5gb, ActingPrincipal.ANONYMOUS ) )
      .thenReturn( SessionHelper.ANONYMOUS_USER );
    when( sessionHelper.getUserId( applicationProperties6gb, ActingPrincipal.ANONYMOUS ) )
      .thenReturn( SessionHelper.ANONYMOUS_USER );
    when( sessionHelper.getUserId( applicationPropertiesDiffMem, ActingPrincipal.ANONYMOUS ) )
      .thenReturn( SessionHelper.ANONYMOUS_USER );
    when( sessionHelper.getUserId( applicationPropertiesDiffMem2, ActingPrincipal.ANONYMOUS ) )
      .thenReturn( SessionHelper.ANONYMOUS_USER );
    when( sessionHelper.getUserId( applicationProperties4gb, suzyPrincipal ) )
      .thenReturn( SUZY );
    when( sessionHelper.getUserId( applicationProperties5gb, suzyPrincipal ) )
      .thenReturn( SUZY );
    when( sessionHelper.getUserId( applicationProperties4gb, anonymousExecutionRequest1.getActingPrincipal() ) )
      .thenReturn( SessionHelper.ANONYMOUS_USER );
    when( sessionHelper.getUserId( applicationProperties4gb, suzyExecutionRequest1.getActingPrincipal() ) )
      .thenReturn( SUZY );

    //enable proxy
    when( applicationProperties4gb.isDisableProxyUser() ).thenReturn( false );
    when( applicationProperties5gb.isDisableProxyUser() ).thenReturn( false );
    when( applicationProperties6gb.isDisableProxyUser() ).thenReturn( false );
    when( applicationPropertiesDiffMem.isDisableProxyUser() ).thenReturn( false );
    when( applicationPropertiesDiffMem2.isDisableProxyUser() ).thenReturn( false );

    //set spark properties
    when( applicationProperties4gb.getSparkDriverMemory() ).thenReturn( SPARK_4GB );
    when( applicationProperties4gb.getSparkExecutorMemory() ).thenReturn( SPARK_4GB );
    when( applicationProperties4gb.getSparkMaster() ).thenReturn( "spark://localhost:7077" );
    when( applicationProperties5gb.getSparkDriverMemory() ).thenReturn( SPARK_5GB );
    when( applicationProperties5gb.getSparkExecutorMemory() ).thenReturn( SPARK_5GB );
    when( applicationProperties5gb.getSparkMaster() ).thenReturn( "spark://localhost:7077" );
    when( applicationProperties6gb.getSparkDriverMemory() ).thenReturn( SPARK_6GB );
    when( applicationProperties6gb.getSparkExecutorMemory() ).thenReturn( SPARK_6GB );
    when( applicationProperties6gb.getSparkMaster() ).thenReturn( "spark://localhost:7077" );
    when( applicationPropertiesDiffMem.getSparkDriverMemory() ).thenReturn( SPARK_4GB );
    when( applicationPropertiesDiffMem.getSparkExecutorMemory() ).thenReturn( SPARK_7GB );
    when( applicationPropertiesDiffMem.getSparkMaster() ).thenReturn( "spark://localhost:7077" );
    when( applicationPropertiesDiffMem2.getSparkDriverMemory() ).thenReturn( SPARK_7GB );
    when( applicationPropertiesDiffMem2.getSparkMaster() ).thenReturn( "spark://localhost:7077" );

    //set websocket session
    when( anonymousClientSession.getId() ).thenReturn( ANONYMOUS_CLIENT_SESSION );
    when( anonymousDriverSession.getId() ).thenReturn( ANONYMOUS_DRIVER_SESSION );
    when( anonymousDriverSession2.getId() ).thenReturn( ANONYMOUS_DRIVER_SESSION2 );
    when( suzyClientSession.getId() ).thenReturn( SUZY_CLIENT_SESSION );
    when( suzyDriverSession.getId() ).thenReturn( SUZY_DRIVER_SESSION );
    when( suzyClientSessionNoReuse.getId() ).thenReturn( SUZY_CLIENT_SESSION_NREUSE );
    when( suzyDriverSessionNoReuse.getId() ).thenReturn( SUZY_DRIVER_SESSION_NREUSE );

    //set transformation name mocks for executionRequestUtil
    when( executionRequestUtil.getTransformationName( anonymousExecutionRequest1 ) )
      .thenReturn( "anonymousTransformation1" );
    when( executionRequestUtil.getTransformationName( anonymousExecutionRequest2 ) )
      .thenReturn( "anonymousTransformation2" );
    when( executionRequestUtil.getTransformationName( suzyExecutionRequest1 ) )
      .thenReturn( "suzyTransformation1" );
    when( executionRequestUtil.getTransformationName( suzyExecutionRequestNoReuse ) )
      .thenReturn( "suzyTransformationNoReuse" );
  }

  @Test
  public void testRequestDataMethods() {
    //search with empty cache
    assertNull( sessionTracker.fetchClientSessionByRequestId( REQ_ID ) );
    assertNull( sessionTracker.fetchRequestMessageByRequestId( REQ_ID ) );

    //add request1
    sessionTracker.addRequest( applicationProperties4gb, anonymousClientSession, anonymousExecutionRequest1 );
    assertEquals( 1, sessionTracker.totalRequestsData() );

    //add the same request
    sessionTracker.addRequest( applicationProperties4gb, anonymousClientSession, anonymousExecutionRequest1 );
    assertEquals( 1, sessionTracker.totalRequestsData() );

    //find now the session
    assertEquals( anonymousClientSession,
      sessionTracker.fetchClientSessionByRequestId( anonymousExecutionRequest1.getRequestId() ) );
    assertEquals( anonymousExecutionRequest1,
      sessionTracker.fetchRequestMessageByRequestId( anonymousExecutionRequest1.getRequestId() ) );

    //inexistent request
    assertNull( sessionTracker.fetchClientSessionByRequestId( anonymousExecutionRequest2.getRequestId() ) );
    assertNull( sessionTracker.fetchRequestMessageByRequestId( anonymousExecutionRequest2.getRequestId() ) );

    //setDriverSession
    //wrong request id
    assertNull( sessionTracker.getRequestData( REQ_ID ) );
    assertEquals( anonymousExecutionRequest1,
      sessionTracker.getRequestData( anonymousExecutionRequest1.getRequestId() ).getExecutionRequest() );
    assertNull( sessionTracker.getRequestData( anonymousExecutionRequest1.getRequestId() ).getDriverSession() );
    //just to ensure not NPE
    sessionTracker.setDriverSession( REQ_ID, anonymousDriverSession );
    sessionTracker.setDriverSession( anonymousExecutionRequest1.getRequestId(), anonymousDriverSession );
    assertEquals( anonymousDriverSession,
      sessionTracker.getRequestData( anonymousExecutionRequest1.getRequestId() ).getDriverSession() );

    //add request2
    sessionTracker.addRequest( applicationProperties4gb, anonymousClientSession, anonymousExecutionRequest2 );
    assertEquals( 2, sessionTracker.totalRequestsData() );
    assertEquals( anonymousClientSession,
      sessionTracker.fetchClientSessionByRequestId( anonymousExecutionRequest2.getRequestId() ) );
    assertEquals( anonymousExecutionRequest2,
      sessionTracker.fetchRequestMessageByRequestId( anonymousExecutionRequest2.getRequestId() ) );

    //try to remove inexistent request
    sessionTracker.removeRequest( REQ_ID );
    assertEquals( 2, sessionTracker.totalRequestsData() );

    //remove request1
    sessionTracker.removeRequest( anonymousExecutionRequest1.getRequestId() );
    assertEquals( 1, sessionTracker.totalRequestsData() );
    assertNull( sessionTracker.fetchRequestMessageByRequestId( anonymousExecutionRequest1.getRequestId() ) );

    //remove request2
    sessionTracker.removeRequest( anonymousExecutionRequest2.getRequestId() );
    assertEquals( 0, sessionTracker.totalRequestsData() );
    assertNull( sessionTracker.fetchRequestMessageByRequestId( anonymousExecutionRequest2.getRequestId() ) );
  }

  @Test
  public void testDriverSessionMethods() {
    //search with empty cache
    assertNull( sessionTracker.getDriverSession( applicationProperties4gb, ActingPrincipal.ANONYMOUS ) );
    assertNull( sessionTracker.getDriverSession( anonymousClientSession ) );

    //add driver sessions
    //if no request data then the driver session should not be add to the cache
    sessionTracker.addDriverSession( anonymousExecutionRequest1.getRequestId(), anonymousDriverSession );
    assertEquals( 0, sessionTracker.totalDriverSessions() );
    sessionTracker.addRequest( applicationProperties5gb, anonymousClientSession, anonymousExecutionRequest1 );
    sessionTracker.addDriverSession( anonymousExecutionRequest1.getRequestId(), anonymousDriverSession );
    assertEquals( 1, sessionTracker.totalDriverSessions() );
    assertTrue( sessionTracker.executeWithSparkContextReuse( anonymousExecutionRequest1.getRequestId() ) );

    //requestId
    assertNull( sessionTracker.getRequestId( anonymousDriverSession ) );
    assertEquals( anonymousExecutionRequest1.getRequestId(), sessionTracker.getRequestId( anonymousClientSession ) );

    //search now
    assertEquals( anonymousDriverSession,
      sessionTracker.getDriverSession( applicationProperties5gb, ActingPrincipal.ANONYMOUS ) );
    assertEquals( anonymousDriverSession, sessionTracker.getDriverSession( anonymousClientSession ) );
    assertNull( sessionTracker.getDriverSession( applicationProperties4gb, suzyPrincipal ) );
    assertNull( sessionTracker.getDriverSession( suzyClientSession ) );
    assertNull( sessionTracker.getDriverSession( applicationProperties6gb, ActingPrincipal.ANONYMOUS ) );
    assertNull( sessionTracker.getDriverSession( applicationPropertiesDiffMem, ActingPrincipal.ANONYMOUS ) );
    assertNull( sessionTracker.getDriverSession( applicationPropertiesDiffMem2, ActingPrincipal.ANONYMOUS ) );
    //if the memory asked is less than the driver memory then return the driver
    assertEquals( anonymousDriverSession,
      sessionTracker.getDriverSession( applicationProperties4gb, ActingPrincipal.ANONYMOUS ) );

    //getRequestsData
    assertEquals( 0, sessionTracker.getRequestsData( suzyDriverSession ).size() );
    assertEquals( 1, sessionTracker.getRequestsData( anonymousDriverSession ).size() );
    assertEquals( anonymousDriverSession,
      sessionTracker.getRequestsData( anonymousDriverSession ).get( 0 ).getDriverSession() );

    // new anonymous request with spark config
    assertEquals( 1, sessionTracker.totalDriverSessions() );
    sessionTracker.addRequest( applicationProperties6gb, anonymousClientSession, anonymousExecutionRequest2 );
    sessionTracker.addDriverSession( anonymousExecutionRequest2.getRequestId(), anonymousDriverSession2 );
    assertEquals( 2, sessionTracker.totalDriverSessions() );
    assertEquals( 2, sessionTracker.totalDriverSessions( SessionHelper.ANONYMOUS_USER ) );

    // new suzy request with spark config
    sessionTracker.addRequest( applicationProperties4gb, suzyClientSession, suzyExecutionRequest1 );
    sessionTracker.addDriverSession( suzyExecutionRequest1.getRequestId(), suzyDriverSession );
    assertTrue( sessionTracker.userInDriverCache( SUZY ) );
    assertEquals( 3, sessionTracker.totalDriverSessions() );
    assertEquals( 2, sessionTracker.totalDriverSessions( SessionHelper.ANONYMOUS_USER ) );
    assertEquals( 1, sessionTracker.totalDriverSessions( SUZY ) );
    assertEquals( sessionTracker.getRequestId( suzyClientSession ), suzyExecutionRequest1.getRequestId() );

    assertEquals( 1, sessionTracker.getRequestsData( suzyDriverSession ).size() );
    assertEquals( 1, sessionTracker.getRequestsData( anonymousDriverSession ).size() );
    assertEquals( 1, sessionTracker.getRequestsData( anonymousDriverSession2 ).size() );

    // new suzy request no reuse context
    sessionTracker.addRequest( applicationProperties4gb, suzyClientSessionNoReuse, suzyExecutionRequestNoReuse );
    sessionTracker.addDriverSession( suzyExecutionRequest1.getRequestId(), suzyDriverSessionNoReuse );
    assertFalse( sessionTracker.executeWithSparkContextReuse( suzyExecutionRequestNoReuse.getRequestId() ) );
    assertEquals( 4, sessionTracker.totalDriverSessions() );
    assertEquals( 2, sessionTracker.totalDriverSessions( SUZY ) );
    assertEquals( sessionTracker.getRequestId( suzyClientSessionNoReuse ), suzyExecutionRequestNoReuse.getRequestId() );
    assertEquals( 1, sessionTracker.getRequestsData( suzyDriverSessionNoReuse ).size() );

    //remove
    sessionTracker.removeDriverSession( BOB, suzyDriverSession.getId() );
    assertEquals( 4, sessionTracker.totalDriverSessions() );
    sessionTracker.removeDriverSession( SUZY, anonymousClientSession.getId() );
    assertEquals( 4, sessionTracker.totalDriverSessions() );
    sessionTracker.removeDriverSession( SUZY, suzyDriverSession.getId() );
    assertEquals( 3, sessionTracker.totalDriverSessions() );
    assertEquals( 1, sessionTracker.totalDriverSessions( SUZY ) );
    sessionTracker.removeDriverSession( SUZY, suzyDriverSessionNoReuse.getId() );
    assertEquals( 0, sessionTracker.totalDriverSessions( SUZY ) );
    assertFalse( sessionTracker.userInDriverCache( SUZY ) );
    sessionTracker.removeDriverSession( SessionHelper.ANONYMOUS_USER, anonymousDriverSession.getId() );
    assertEquals( 1, sessionTracker.totalDriverSessions() );
    sessionTracker.removeDriverSession( SessionHelper.ANONYMOUS_USER, anonymousDriverSession2.getId() );
    assertEquals( 0, sessionTracker.totalDriverSessions() );
  }

  @Test
  public void testDriverSessionNoReuse() {

    sessionTracker.addRequest( applicationProperties5gb, suzyClientSessionNoReuse, suzyExecutionRequestNoReuse );
    sessionTracker.addDriverSession( suzyExecutionRequestNoReuse.getRequestId(), suzyDriverSessionNoReuse );
    assertFalse( sessionTracker.getRequestData( suzyExecutionRequestNoReuse.getRequestId() ).isReuseSparkContext() );
    assertFalse( sessionTracker.executeWithSparkContextReuse( suzyExecutionRequestNoReuse.getRequestId() ) );
    assertEquals( 1, sessionTracker.totalDriverSessions() );
    assertNull( sessionTracker.getDriverSession( applicationProperties4gb, suzyPrincipal ) );
  }

  @Test
  public void testCreateRequestData() {
    // Setup
    final String expectedSparkMaster = "spark://localhost:7077";
    final String expectedTransformationName = "anonymousTransformation1";


    // Execute - call createRequestData directly
    RequestData requestData = sessionTracker.createRequestData(
      applicationProperties4gb,
      anonymousClientSession,
      anonymousExecutionRequest1
    );

    // Verify all fields are set correctly
    assertNotNull( requestData );

    // Verify request ID
    assertEquals( anonymousExecutionRequest1.getRequestId(), requestData.getRequestID() );

    // Verify user ID
    assertEquals( SessionHelper.ANONYMOUS_USER, requestData.getUserID() );

    // Verify client session
    assertSame( anonymousClientSession, requestData.getClientSession() );

    // Verify execution request
    assertSame( anonymousExecutionRequest1, requestData.getExecutionRequest() );

    // Verify reuse spark context
    assertTrue( requestData.isReuseSparkContext() );

    // Verify executor memory
    assertEquals( SPARK_4GB, requestData.getExecutorMemory() );

    // Verify driver memory
    assertEquals( SPARK_4GB, requestData.getDriverMemory() );

    // Verify spark configuration map
    assertNotNull( requestData.getSparkConfig() );
    assertEquals( 2, requestData.getSparkConfig().size() );
    assertEquals( expectedSparkMaster, requestData.getSparkConfig().get( "spark.master" ) );
    assertEquals( expectedTransformationName, requestData.getSparkConfig().get( "spark.app.name" ) );
  }

  @Test
  public void testSessionTrackerEventsCalledOnAddRequest() {
    // Create two instances of the test event tracker
    TestSessionTrackerEvent eventTracker1 = new TestSessionTrackerEvent();
    TestSessionTrackerEvent eventTracker2 = new TestSessionTrackerEvent();
    List<SessionTrackerEvent> eventTrackers = Arrays.asList( eventTracker1, eventTracker2 );

    // Create a new SessionTracker instance with the event trackers
    SessionTracker trackerWithEvents = new SessionTracker( executionRequestUtil, sessionHelper, eventTrackers );

    // Add a request
    RequestData addedRequestData = trackerWithEvents.addRequest(
      applicationProperties4gb,
      anonymousClientSession,
      anonymousExecutionRequest1
    );

    // Verify that both event trackers were called exactly once
    assertEquals( 1, eventTracker1.getAddCallCount() );
    assertEquals( 1, eventTracker2.getAddCallCount() );

    // Verify that both event trackers received the correct requestId
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker1.getCapturedAddRequestId() );
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker2.getCapturedAddRequestId() );

    // Verify that both event trackers received the correct RequestData
    assertNotNull( eventTracker1.getCapturedAddRequestData() );
    assertNotNull( eventTracker2.getCapturedAddRequestData() );
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker1.getCapturedAddRequestData().getRequestID() );
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker2.getCapturedAddRequestData().getRequestID() );

    // Verify that the RequestData passed to the events matches the one returned by addRequest
    assertSame( addedRequestData, eventTracker1.getCapturedAddRequestData() );
    assertSame( addedRequestData, eventTracker2.getCapturedAddRequestData() );
  }

  @Test
  public void testSessionTrackerEventsCalledOnRemoveRequest() {
    // Create two instances of the test event tracker
    TestSessionTrackerEvent eventTracker1 = new TestSessionTrackerEvent();
    TestSessionTrackerEvent eventTracker2 = new TestSessionTrackerEvent();
    List<SessionTrackerEvent> eventTrackers = Arrays.asList( eventTracker1, eventTracker2 );

    // Create a new SessionTracker instance with the event trackers
    SessionTracker trackerWithEvents = new SessionTracker( executionRequestUtil, sessionHelper, eventTrackers );

    // First add a request to the tracker
    RequestData addedRequestData = trackerWithEvents.addRequest(
      applicationProperties4gb,
      anonymousClientSession,
      anonymousExecutionRequest1
    );

    // Now remove the request
    RequestData removedRequestData = trackerWithEvents.removeRequest( anonymousExecutionRequest1.getRequestId() );

    // Verify that both event trackers were called exactly once
    assertEquals( 1, eventTracker1.getRemoveCallCount() );
    assertEquals( 1, eventTracker2.getRemoveCallCount() );

    // Verify that both event trackers received the correct requestId
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker1.getCapturedRemoveRequestId() );
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker2.getCapturedRemoveRequestId() );

    // Verify that both event trackers received the correct RequestData
    assertNotNull( eventTracker1.getCapturedRemoveRequestData() );
    assertNotNull( eventTracker2.getCapturedRemoveRequestData() );
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker1.getCapturedRemoveRequestData().getRequestID() );
    assertEquals( anonymousExecutionRequest1.getRequestId(), eventTracker2.getCapturedRemoveRequestData().getRequestID() );

    // Verify that the RequestData passed to the events matches the one that was added and removed
    assertSame( addedRequestData, eventTracker1.getCapturedRemoveRequestData() );
    assertSame( addedRequestData, eventTracker2.getCapturedRemoveRequestData() );
    assertSame( removedRequestData, eventTracker1.getCapturedRemoveRequestData() );
    assertSame( removedRequestData, eventTracker2.getCapturedRemoveRequestData() );
  }
}
