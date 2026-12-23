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

package com.pentaho.di.engine.spark.trans.websocket.handler;

import com.pentaho.di.engine.spark.trans.websocket.DaemonMessagesClientEndpoint;
import com.pentaho.di.engine.spark.trans.websocket.TransWebSocketEngineAdapter;
import com.pentaho.di.engine.spark.trans.websocket.exception.MessageEventHandlerExecutionException;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelFileWriterBuffer;
import org.pentaho.di.core.logging.LogLevel;
import org.pentaho.di.core.logging.LogMessageInterface;
import org.pentaho.di.core.logging.LoggingRegistry;
import org.pentaho.di.engine.api.remote.StopMessage;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


public class StopMessageEventHandlerTest {

  private LogChannel logChannel;
  private String logChannelSubject = "pdi";
  private String channelId = "1234-5678-abcd-efgh";

  private LogMessageInterface logMsgInterface;
  private LogChannelFileWriterBuffer logChFileWriterBuffer;

  private AtomicInteger errors = new AtomicInteger( 1 );
  private CountDownLatch transFinishSignal = new CountDownLatch( 1 );
  private boolean cancelling = false;
  private String id;

  private StopMessageEventHandler handlerUnderTest;

  @Before
  public void setUp() throws Exception {
    KettleLogStore.init();
    this.id = UUID.randomUUID().toString();
    logChFileWriterBuffer = Mockito.mock( LogChannelFileWriterBuffer.class );

    LoggingRegistry regInstance = Mockito.mock( LoggingRegistry.class );
    Mockito.when( regInstance.registerLoggingSource( logChannelSubject ) ).thenReturn( channelId );
    Mockito.when( regInstance.getLogChannelFileWriterBuffer( channelId ) ).thenReturn( logChFileWriterBuffer );
    try ( MockedStatic<LoggingRegistry> loggingRegistry = mockStatic( LoggingRegistry.class ) ) {
      loggingRegistry.when( LoggingRegistry::getInstance ).thenReturn( regInstance );
    }

    logMsgInterface = Mockito.mock( LogMessageInterface.class );
    Mockito.when( logMsgInterface.getLevel() ).thenReturn( LogLevel.BASIC );

    logChannel = spy( new LogChannel( logChannelSubject ) );
    TransWebSocketEngineAdapter transWebSocketEngineAdapter = mock( TransWebSocketEngineAdapter.class );
    DaemonMessagesClientEndpoint daemonMessagesClientEndpoint = mock( DaemonMessagesClientEndpoint.class );
    handlerUnderTest = new StopMessageEventHandler( logChannel,
      errors,
      transFinishSignal,
      transWebSocketEngineAdapter,
      cancelling );

    when( transWebSocketEngineAdapter.getDaemonEndpoint() ).thenReturn( daemonMessagesClientEndpoint );
  }

  @Test
  public void stopMessageWithFailureTest() throws MessageEventHandlerExecutionException {
    StopMessage stubStopMessage = StopMessage.builder()
      .reasonPhrase( "Stub Fail Message" )
      .status( StopMessage.Status.FAILED )
      .requestUUID( this.id )
      .build();

    handlerUnderTest.execute( stubStopMessage );

    verify( logChannel, times( 2 ) ).logError( anyString() );
    verify( logChannel, times( 1 ) )
      .logError( "Please check with cluster administrator." );
    // a failed stop counts as an error, so Pan and Kitchen exit with a failure code
    org.junit.Assert.assertEquals( 2, errors.get() );
  }

  @Test
  public void stopMessageWithSessionKilledTest() throws MessageEventHandlerExecutionException {
    StopMessage stubStopMessage = StopMessage.builder()
      .reasonPhrase( "Stub Fail Message" )
      .status( StopMessage.Status.SESSION_KILLED )
      .requestUUID( this.id )
      .build();

    handlerUnderTest.execute( stubStopMessage );

    verify( logChannel, times( 1 ) ).logError( anyString() );
  }

  @Test
  public void stopMessageWithSuccessTest() throws MessageEventHandlerExecutionException {
    StopMessage stubStopMessage = StopMessage.builder()
      .reasonPhrase( "Stub Fail Message" )
      .status( StopMessage.Status.SUCCESS )
      .requestUUID( this.id )
      .build();

    handlerUnderTest.execute( stubStopMessage );

    verify( logChannel, times( 1 ) ).logBasic( anyString() );
    org.junit.Assert.assertEquals( 1, errors.get() );
  }

}
