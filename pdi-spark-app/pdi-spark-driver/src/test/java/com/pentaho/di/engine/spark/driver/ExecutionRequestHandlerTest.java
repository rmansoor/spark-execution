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

package com.pentaho.di.engine.spark.driver;

import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import com.pentaho.di.engine.spark.driver.test.PdiSparkDriverTestUtil;
import com.pentaho.di.engine.spark.impl.SparkEngine;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import org.apache.spark.SparkException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.ExecutionResult;
import org.pentaho.di.engine.api.model.ModelType;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.api.remote.Message;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.engine.api.reporting.SubTransCreation;
import org.pentaho.di.engine.model.ActingPrincipal;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;

import jakarta.websocket.EncodeException;
import jakarta.websocket.RemoteEndpoint;
import jakarta.websocket.Session;

import java.io.IOException;
import java.io.Serializable;
import java.security.Principal;
import java.util.Collections;
import java.util.LinkedList;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for ExecutionRequestHandler.
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class ExecutionRequestHandlerTest {
  private static final String USERNAME = "suzy";
  private static final String STOP_REASON = "ExecutionRequestHandlerTest.StopReason";
  private static final String LOG_ENTRY_CLS = "LogEntry";
  private static final String ERROR = "on Error";
  private static Class<?> PKG = ExecutionRequestHandlerTest.class;
  @Mock private Map<String, Object> parameters;
  @Mock private Map<String, Object> environment;
  @Mock private Map<String, Set<Class<? extends Serializable>>> reportingTopics;
  @Mock private Transformation transformation;
  @Mock private SparkContextDriver sparkContextDriver;
  @Mock private Session session;
  @Mock private RemoteEndpoint.Basic basic;
  private ExecutionRequest executionRequest;
  @Mock private ExecutionContext executionContext;
  @Mock private Principal principal;
  @Captor private ArgumentCaptor<StopMessage> events;
  @Captor private ArgumentCaptor<Message> baseEvents;
  @Mock private SparkEngine sparkEngine;
  @Mock private Operation operation;
  @Mock private ExecutionResult result;
  @Mock private LogEntry logEntry;
  @Captor private ArgumentCaptor<Consumer> onNext;
  @Captor private ArgumentCaptor<Consumer<Throwable>> onError;

  SparkSession sparkSession;
  JavaSparkContext javaSparkContext;

  @Before
  public void setUp() {

    sparkSession = PdiSparkDriverTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .getOrCreate();

    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );

    // set execution request
    executionRequest =
      new ExecutionRequest( parameters, environment, transformation, reportingTopics, LogLevel.DEBUG, principal );
    when( sparkContextDriver.isDisableProxyUser() ).thenReturn( false );
    when( principal.getName() ).thenReturn( USERNAME );
    when( sparkContextDriver.getEngine() ).thenReturn( sparkEngine );
    when( sparkEngine.prepare( transformation ) ).thenReturn( executionContext );
    when( session.getBasicRemote() ).thenReturn( basic );
    when( session.isOpen() ).thenReturn( true );
    doReturn( Collections.singletonList( operation ) ).when( transformation ).getOperations();
    CompletableFuture<ExecutionResult> execResult = new
      CompletableFuture<>();
    execResult.complete( result );
    when( executionContext.execute() ).thenReturn( execResult );
  }

  @After
  public void tearDown() throws Exception {
    PdiSparkDriverTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
  }

  @Test
  public void testUserID() {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    verify( sparkContextDriver ).setUserId( USERNAME );

    when( principal.getName() ).thenReturn( null );
    executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    verify( sparkContextDriver, times( 1 ) ).setUserId( ExecutionRequestHandler.ANONYMOUS_USER );

    //disable proxy
    when( sparkContextDriver.isDisableProxyUser() ).thenReturn( true );
    executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    verify( sparkContextDriver, times( 2 ) ).setUserId( ExecutionRequestHandler.ANONYMOUS_USER );

    //enable proxy
    when( sparkContextDriver.isDisableProxyUser() ).thenReturn( false );
    executionRequest =
      new ExecutionRequest( parameters, environment, transformation, reportingTopics, LogLevel.DEBUG,
        ActingPrincipal.ANONYMOUS );
    executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    verify( sparkContextDriver, times( 3 ) ).setUserId( ExecutionRequestHandler.ANONYMOUS_USER );

    //enable proxy
    when( sparkContextDriver.isDisableProxyUser() ).thenReturn( false );
    executionRequest =
      new ExecutionRequest( parameters, environment, transformation, reportingTopics, LogLevel.DEBUG, null );
    executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    verify( sparkContextDriver, times( 4 ) ).setUserId( ExecutionRequestHandler.ANONYMOUS_USER );
  }

  @Test
  public void testGetMethod() {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    verify( sparkContextDriver ).setUserId( USERNAME );
    assertEquals( executionRequestHandler.getRequestId(), executionRequest.getRequestId() );
    assertEquals( executionRequestHandler.getActingPrincipal(), principal );
    assertFalse( executionRequestHandler.isFinished() );
  }

  @Test
  public void testSuccessfulExecution() throws IOException, EncodeException {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    when( session.isOpen() ).thenReturn( true );
    execute( executionRequestHandler, ExecutionRequestHandler.TRANSF_COMPLETE_SUC, false );
  }

  @Test
  public void testFailedExecution() throws IOException, EncodeException {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    when( session.isOpen() ).thenReturn( true );
    doThrow( new RuntimeException() ).when( executionContext ).execute();
    execute( executionRequestHandler, ExecutionRequestHandler.TRANSF_FAILED, false );
    executionRequestHandler.execute();
  }

  @Test
  public void testStopExecution() throws IOException, EncodeException {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    executionRequestHandler.setCancelReason( BaseMessages.getString( PKG, STOP_REASON ) );
    when( session.isOpen() ).thenReturn( true );
    doThrow( new RuntimeException() ).when( executionContext ).execute();
    execute( executionRequestHandler, STOP_REASON, false );
  }

  @Test
  public void testErrorHandlingOnStop() {
    // verifies that errors on the driver after a user initiated cancel are not
    // sent back to the client.
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    executionRequestHandler.setCancelReason( "CancelReason" );
    when( logEntry.getLogLogLevel() ).thenReturn( LogLevel.ERROR );
    executionRequestHandler.handleEvent( session, LogEntry.class, ModelType.TRANSFORMATION,
      null, transformation, logEntry );
    // verify the error is not sent over the websocket
    verify( session, never() ).getBasicRemote();
  }

  @Test
  public void testSessionClosed() throws IOException, EncodeException {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    when( session.isOpen() ).thenReturn( false );
    execute( executionRequestHandler, null, true );
  }

  @Test
  public void testNullSession() throws IOException, EncodeException {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, null, executionRequest );
    execute( executionRequestHandler, null, true );
  }

  @Test
  public void testExceptionWhileSendingMsg() throws IOException, EncodeException {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    when( session.isOpen() ).thenReturn( true );
    doThrow( new RuntimeException() ).when( session ).getBasicRemote();
    execute( executionRequestHandler, ExecutionRequestHandler.TRANSF_COMPLETE_SUC, true );
  }

  @Test
  public void testExecuteTrans() throws Exception {

    executionRequest = new ExecutionRequest( Collections.emptyMap(),
      Collections.emptyMap(), transformation, Collections.emptyMap(),
      LogLevel.DETAILED, principal );

    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    executionRequestHandler.execute();

    verify( executionContext ).setLoggingLogLevel( LogLevel.DETAILED );
    verify( executionContext ).setActingPrincipal( principal );
    verify( executionContext ).setParameters( Collections.emptyMap() );
    verify( executionContext ).setEnvironment( Collections.emptyMap() );

    verify( executionContext, times( 2 ) )
      .subscribe( any(), eq( LogEntry.class ), onNext.capture(),
        onError.capture() );
    onNext.getValue().accept( logEntry );
    onError.getValue().accept( new RuntimeException( ERROR ) );
    // 2 invocations -> LogEntry & StopMessage
    verify( basic, times( 2 ) ).sendObject( baseEvents.capture() );

    // should contain the logEntry above, and an error log
    baseEvents.getAllValues().stream()
      .filter( event -> LOG_ENTRY_CLS.equals( event.getClass().getName() ) )
      .collect( Collectors.toList() )
      .forEach( eventData -> assertTrue( eventData.equals( logEntry )
        || ( (LogEntry) eventData ).getLogLogLevel().equals( LogLevel.ERROR ) ) );
  }

  @Test
  public void testSubTransOperationLogging()
    throws ExecutionException, InterruptedException, IOException, EncodeException {
    LinkedList<Operation> operations = new LinkedList<>();
    operations.add( operation );
    when( transformation.getOperations() ).thenReturn( operations );

    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    executionRequestHandler.execute();

    verify( executionContext, times( 1 ) )
      .subscribe( any(), eq( SubTransCreation.class ), onNext.capture() );

    Transformation subTrans = mock( Transformation.class );
    Operation subTransOperation = mock( Operation.class );
    LinkedList<Operation> subTransOperations = new LinkedList<>();
    subTransOperations.add( subTransOperation );
    when( subTrans.getOperations() ).thenReturn( subTransOperations );
    ExecutionContext subTransContext = mock( ExecutionContext.class );
    SubTransCreation subTransCreation = new SubTransCreation();
    subTransCreation.setTransformation( subTrans );
    subTransCreation.setContext( subTransContext );

    onNext.getValue().accept( subTransCreation );
    verify( subTransContext ).setLoggingLogLevel( executionContext.getLoggingLogLevel() );

    ArgumentCaptor<Consumer> subTransOnNext = ArgumentCaptor.forClass( Consumer.class );
    verify( subTransContext, times( 2 ) ).subscribe( any(), eq( LogEntry.class ),
      subTransOnNext.capture(),
      onError.capture() );

    subTransOnNext.getValue().accept( logEntry );

    verify( subTransContext, times( 1 ) ).subscribe( any(), eq( Metrics.class ),
      subTransOnNext.capture(),
      onError.capture() );
    // 2 invocations -> LogEntry & StopMessage
    verify( basic, times( 2 ) ).sendObject( baseEvents.capture() );

    // should contain the logEntry above
    baseEvents.getAllValues().stream()
      .filter( event -> LOG_ENTRY_CLS.equals( event.getClass().getName() ) )
      .collect( Collectors.toList() )
      .forEach( eventData -> assertEquals( logEntry, eventData ) );
  }

  @Test
  public void testShouldCallShutdown() {
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );
    executionRequestHandler.execute();

    verify( sparkContextDriver ).unlockShutDown();
  }

  private void execute( ExecutionRequestHandler executionRequestHandler, String finalMessageCode,
                        boolean sessionClosed )
    throws IOException, EncodeException {
    String finalMessage = finalMessageCode != null ? BaseMessages.getString( PKG, finalMessageCode ) : null;

    executionRequestHandler.execute();
    // validate subscriptions
    verify( executionContext, times( 2 ) )
      .subscribe( any(), eq( Status.class ), onNext.capture(), onError.capture() );
    verify( executionContext, times( 2 ) )
      .subscribe( any(), eq( LogEntry.class ), onNext.capture(), onError.capture() );
    verify( executionContext, times( 1 ) )
      .subscribe( any(), eq( Metrics.class ), onNext.capture(), onError.capture() );
    verify( executionContext, times( 1 ) )
      .subscribe( any(), eq( SubTransCreation.class ), onNext.capture() );

    if ( !sessionClosed ) {
      verify( basic ).sendObject( events.capture() );

      events.getAllValues().forEach(
        stopMessage -> assertTrue(
          finalMessage.equals( stopMessage.getReasonPhrase() ) && executionRequest
            .getRequestId()
            .equals( ( stopMessage.getRequestUUID() ) ) ) );
    } else {
      verify( basic, never() ).sendObject( events.capture() );
    }

    // should run always the SparkContextDriver.finishedExecutingRequest method in the end
    verify( sparkContextDriver ).finishedExecutingRequest( executionRequest.getRequestId() );
  }

  @Test
  public void testSparkMapFunctionException() {
    // Verifies that the SparkMapFunctionException is handled correctly and OperationErrorEvent.sendEvent is called
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );

    String operationUuid = UUID.randomUUID().toString();
    when( logEntry.getLogLogLevel() ).thenReturn( LogLevel.ERROR );
    SparkMapFunctionException sparkMapFunctionException =
      new SparkMapFunctionException( operationUuid, "Function failed", new Exception( "Generic Exception" ) );
    when( logEntry.getThrowable() ).thenReturn( new SparkException( "Spark Exception", sparkMapFunctionException ) );

    ExecutionRequestHandler.EventFactory eventFactoryMock = mock( ExecutionRequestHandler.EventFactory.class );

    try ( MockedStatic<OperationErrorEvent> operationErrorEventMock = Mockito.mockStatic( OperationErrorEvent.class ) ) {
      executionRequestHandler.handleEvent( session, LogEntry.class, ModelType.OPERATION, eventFactoryMock,
        transformation, logEntry );

      // Verify OperationErrorEvent.sendEvent was called with the correct parameters
      operationErrorEventMock.verify( () -> OperationErrorEvent.sendEvent(
        any( JavaSparkContext.class ), eq( operationUuid ), eq( sparkMapFunctionException ) ) );
    }

    verify( session, times( 1 ) ).getBasicRemote();
    verify( eventFactoryMock, times( 1 ) ).apply( any( RemoteSource.class ), any() );
  }

  @Test
  public void testSparkMapFunctionExceptionWithEmptyGuid() throws Exception {
    // Verifies that when SparkMapFunctionException has empty GUID, fail path is taken
    ExecutionRequestHandler executionRequestHandler =
      new ExecutionRequestHandler( sparkContextDriver, session, executionRequest );

    when( logEntry.getLogLogLevel() ).thenReturn( LogLevel.ERROR );
    SparkMapFunctionException sparkMapFunctionException =
      new SparkMapFunctionException( "", "Function failed", new Exception( "Generic Exception" ) );
    when( logEntry.getThrowable() ).thenReturn( new SparkException( "Spark Exception", sparkMapFunctionException ) );

    ExecutionRequestHandler.EventFactory eventFactoryMock = mock( ExecutionRequestHandler.EventFactory.class );

    try ( MockedStatic<OperationErrorEvent> operationErrorEventMock = Mockito.mockStatic( OperationErrorEvent.class ) ) {
      executionRequestHandler.handleEvent( session, LogEntry.class, ModelType.OPERATION, eventFactoryMock,
        transformation, logEntry );

      // Verify OperationErrorEvent.sendEvent was NOT called (empty GUID triggers fail path)
      operationErrorEventMock.verifyNoInteractions();
    }

    // Verify fail path was taken by checking session.getBasicRemote().sendObject(...) was called
    // sendObject is called twice: once in fail() and once in sendEventToDaemon()
    verify( session, times( 2 ) ).getBasicRemote(); // Once in fail, once in sendEventToDaemon
    verify( basic, times( 2 ) ).sendObject( any() ); // Once in fail method, once in sendEventToDaemon
    verify( eventFactoryMock, times( 1 ) ).apply( any( RemoteSource.class ), any() );
  }
}
