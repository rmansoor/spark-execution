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

package com.pentaho.di.engine.spark.trans.websocket;

import com.pentaho.di.engine.spark.trans.websocket.exception.HandlerRegistrationException;
import com.pentaho.di.engine.spark.trans.websocket.exception.MessageEventFireEventException;
import com.pentaho.di.engine.spark.trans.websocket.handler.MessageEventHandler;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.events.MetricsEvent;
import org.pentaho.di.engine.api.events.StatusEvent;
import org.pentaho.di.engine.api.model.ModelType;
import org.pentaho.di.engine.api.remote.Message;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.engine.api.reporting.LogEntry;

import java.util.UUID;

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.pentaho.di.core.util.Assert.assertFalse;
import static org.pentaho.di.core.util.Assert.assertTrue;

@RunWith( MockitoJUnitRunner.class )
public class MessageEventServiceTest {

  private LogEvent transformationMessageEvent;
  private LogEvent operationMessageEvent;
  private MetricsEvent otherOpMessageEvent;
  private StatusEvent otherTransMessageEvent;
  @Mock private MessageEventHandler messageEventHandler;
  @Mock private MessageEventHandler messageEventHandler2;
  @Mock private MessageEventHandler eventHandler;
  @Mock private MessageEventHandler duplicateEventHandler;
  @Mock private LogEntry logEntry;
  private MessageEventService messageEventService;

  @Before
  public void before() {
    messageEventService = new MessageEventService();
    doReturn( "Handler_ID" ).when( messageEventHandler ).getIdentifier();
    doReturn( "Handler_ID2" ).when( messageEventHandler2 ).getIdentifier();

    transformationMessageEvent = Util.getTransformationLogEvent();
    operationMessageEvent = Util.getOperationLogEvent( "Operation_ID" );
    otherOpMessageEvent = Util.getMetricEvents( "Metrics_ID" );
    otherTransMessageEvent = Util.getTransformationStatusEvent();
  }

  @Test
  public void testTranformationAddHandler() throws KettleException {
    messageEventService.addHandler( transformationMessageEvent, messageEventHandler );

    assertTrue( messageEventService.getHandlersFor( transformationMessageEvent ).size() == 1 );
    assertTrue( messageEventHandler.getIdentifier()
      .equals( messageEventService.getHandlersFor( transformationMessageEvent ).get( 0 ).getIdentifier() ) );
  }

  @Test
  public void testTranformationDuplicateAddHandler() {
    assertThrows( HandlerRegistrationException.class, () -> {
      messageEventService.addHandler( transformationMessageEvent, messageEventHandler );
      messageEventService.addHandler( transformationMessageEvent, messageEventHandler );
    } );
  }

  @Test
  public void testTranformationAddDiffHandlersForSameEvent() throws KettleException {
    testAddDiffHandlersForSameEvent( transformationMessageEvent, messageEventHandler, messageEventHandler2 );
  }

  @Test
  public void testTransformationHasHandler() throws KettleException {
    addHandlers( transformationMessageEvent, messageEventHandler, messageEventHandler2 );
    assertTrue( messageEventService.hasHandlers( transformationMessageEvent ) );
  }

  @Test
  public void testTransformationHasHandlerFalseTrans() throws KettleException {
    addHandlers( transformationMessageEvent, messageEventHandler, messageEventHandler2 );
    assertFalse( messageEventService.hasHandlers( otherTransMessageEvent ) );
  }

  @Test
  public void testTransformationHasHandlerFalseOp() throws KettleException {
    addHandlers( transformationMessageEvent, messageEventHandler, messageEventHandler2 );
    assertFalse( messageEventService.hasHandlers( otherOpMessageEvent ) );
  }

  @Test
  public void testOperationAddHandler() throws KettleException {
    messageEventService.addHandler( operationMessageEvent, messageEventHandler );

    assertTrue( messageEventService.getHandlersFor( operationMessageEvent ).size() == 1 );
    assertTrue( messageEventHandler.getIdentifier()
      .equals( messageEventService.getHandlersFor( operationMessageEvent ).get( 0 ).getIdentifier() ) );
  }

  @Test
  public void testOperationDuplicateAddHandler() {
    assertThrows( HandlerRegistrationException.class, () -> {
      messageEventService.addHandler( operationMessageEvent, messageEventHandler );
      messageEventService.addHandler( operationMessageEvent, messageEventHandler );
    } );
  }

  @Test
  public void testRegistedOperationsWithSameNameShouldHaveUniqueKeys() throws KettleException {
    LogEvent dupicateOperationMessageEvent = Util.getOperationLogEvent( "Operation_ID" );
    doReturn( "Operation_ID" + UUID.randomUUID() ).when( eventHandler ).getIdentifier();
    doReturn( "Operation_ID" + UUID.randomUUID() ).when( duplicateEventHandler ).getIdentifier();

    messageEventService.addHandler( operationMessageEvent, eventHandler );
    messageEventService.addHandler( dupicateOperationMessageEvent, duplicateEventHandler );
  }

  @Test
  public void testOperationAddDiffHandlersForSameEvent() throws KettleException {
    testAddDiffHandlersForSameEvent( operationMessageEvent, messageEventHandler, messageEventHandler2 );
  }

  @Test
  public void testOperationHasHandler() throws KettleException {
    addHandlers( operationMessageEvent, messageEventHandler, messageEventHandler2 );
    assertTrue( messageEventService.hasHandlers( operationMessageEvent ) );
  }

  @Test
  public void testOperationHasHandlerFalseTrans() throws KettleException {
    addHandlers( operationMessageEvent, messageEventHandler, messageEventHandler2 );
    assertFalse( messageEventService.hasHandlers( otherTransMessageEvent ) );
  }

  @Test
  public void testOperationHasHandlerFalseOp() throws KettleException {
    addHandlers( operationMessageEvent, messageEventHandler, messageEventHandler2 );
    assertFalse( messageEventService.hasHandlers( otherOpMessageEvent ) );
  }

  @Test
  public void testMsgEventTypeNull() {
    assertThrows( HandlerRegistrationException.class,
      () -> messageEventService.addHandler( null, messageEventHandler ) );
  }

  @Test
  public void testMsgHandlerNull() {
    assertThrows( HandlerRegistrationException.class,
      () -> messageEventService.addHandler( operationMessageEvent, null ) );
  }

  @Test
  public void testbothNull() {
    assertThrows( HandlerRegistrationException.class, () -> messageEventService.addHandler( null, null ) );
  }

  @Test
  public void testFireEventNull() {
    assertThrows( MessageEventFireEventException.class, () -> messageEventService.fireEvent( null ) );
  }

  @Test
  public void testOperationFireEvent() throws KettleException {
    addHandlers( operationMessageEvent, messageEventHandler, messageEventHandler2 );

    LogEvent logEvent = new LogEvent<>( new RemoteSource( ModelType.OPERATION, "Operation_ID" ), logEntry );
    messageEventService.fireEvent( logEvent );
    verify( messageEventHandler ).execute( logEvent );
    verify( messageEventHandler2 ).execute( logEvent );
  }

  @Test
  public void testOperationFireEventThrowException() throws KettleException {
    addHandlers( operationMessageEvent, messageEventHandler, messageEventHandler2 );
    doThrow( new RuntimeException( "Test" ) ).when( messageEventHandler ).execute( any( Message.class ) );

    LogEvent logEvent = new LogEvent<>( new RemoteSource( ModelType.OPERATION, "Operation_ID" ), logEntry );
    assertThrows( MessageEventFireEventException.class, () -> messageEventService.fireEvent( logEvent ) );
    verify( messageEventHandler ).execute( logEvent );
    verify( messageEventHandler2 ).execute( logEvent );
  }

  @Test
  public void testStopMessageFireEvent() throws KettleException {
    addHandlers( new StopMessage( "" ), messageEventHandler, messageEventHandler2 );

    StopMessage msg = new StopMessage( "User request" );
    messageEventService.fireEvent( msg );
    verify( messageEventHandler ).execute( msg );
    verify( messageEventHandler2 ).execute( msg );
  }

  @Test
  public void testTransformationFireEvent() throws Exception {
    addHandlers( transformationMessageEvent, messageEventHandler, messageEventHandler2 );

    LogEvent logEvent = new LogEvent<>( new RemoteSource( ModelType.TRANSFORMATION, "Operation_ID" ), logEntry );
    messageEventService.fireEvent( logEvent );
    verify( messageEventHandler ).execute( logEvent );
    verify( messageEventHandler2 ).execute( logEvent );
  }

  public void addHandlers( Message messageEvent, MessageEventHandler handler,
                           MessageEventHandler handler2 ) throws KettleException {
    messageEventService.addHandler( messageEvent, handler );
    messageEventService.addHandler( messageEvent, handler2 );
  }

  private void testAddDiffHandlersForSameEvent( Message messageEvent, MessageEventHandler handler,
                                                MessageEventHandler handler2 ) throws KettleException {
    messageEventService.addHandler( messageEvent, handler );
    messageEventService.addHandler( messageEvent, handler2 );

    assertTrue( messageEventService.getHandlersFor( messageEvent ).size() == 2 );
    assertTrue( handler.getIdentifier()
      .equals( messageEventService.getHandlersFor( messageEvent ).get( 0 ).getIdentifier() ) );
    assertTrue( handler2.getIdentifier()
      .equals( messageEventService.getHandlersFor( messageEvent ).get( 1 ).getIdentifier() ) );
  }
}
