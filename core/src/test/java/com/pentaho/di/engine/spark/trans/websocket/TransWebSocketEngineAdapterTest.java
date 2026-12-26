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

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.mockito.ArgumentMatcher;
import org.pentaho.di.core.KettleClientEnvironment;
import org.pentaho.di.core.Props;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.logging.LogChannelInterfaceFactory;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.model.ModelType;
import org.pentaho.di.engine.api.remote.Message;
import org.pentaho.di.engine.api.remote.RemoteSource;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.junit.rules.RestorePDIEngineEnvironment;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMetaDataCombi;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransWebSocketEngineAdapterTest {
  @ClassRule public static RestorePDIEngineEnvironment env = new RestorePDIEngineEnvironment();
  private LogChannelInterfaceFactory logChannelFactory = mock( LogChannelInterfaceFactory.class );
  private LogChannelInterface logChannel = mock( LogChannelInterface.class );

  @BeforeClass
  public static void init() throws Exception {
    KettleClientEnvironment.init();
    PluginRegistry.addPluginType( StepPluginType.getInstance() );
    PluginRegistry.init();
    if ( !Props.isInitialized() ) {
      Props.init( 0 );
    }
  }

  @Before
  public void setUp() throws Exception {
    KettleLogStore.setLogChannelInterfaceFactory( logChannelFactory );
    when( logChannelFactory.create( any(), any() ) ).thenReturn( logChannel );
  }

  @Test
  public void testOpsIncludeSubTrans() throws Exception {
    TransMeta transMeta = new TransMeta( getClass().getResource( "grid-to-subtrans.ktr" ).getPath() );
    TransWebSocketEngineAdapter adapter =
      new TransWebSocketEngineAdapter( transMeta, "", -1, false );
    adapter.prepareExecution( new String[] {} );
    List<StepMetaDataCombi> steps = adapter.getSteps();
    steps.sort( Comparator.comparing( s -> s.stepname ) );
    assertEquals( 2, steps.size() );
    assertEquals( 0, steps.get( 0 ).step.subStatuses().size() );
    assertEquals( 2, steps.get( 1 ).step.subStatuses().size() );
  }

  @Test
  public void testLoggingOnStep() throws KettleException {
    TransMeta transMeta = new TransMeta( getClass().getResource( "grid-to-subtrans.ktr" ).getPath() );
    TransWebSocketEngineAdapter adapter =
      new TransWebSocketEngineAdapter( transMeta, "", 0, false );
    adapter.setLog( logChannel );
    adapter.prepareExecution( new String[] {} );
    StepInterface stepInterface = adapter.getStepInterface( "Data Grid", 0 );
    LogEntry errorLog = LogEntry.LogEntryBuilder.aLogEntry().withLogLevel( LogLevel.BASIC ).build();
    Message errorMessage =
      new LogEvent( new RemoteSource( ModelType.OPERATION, stepInterface.getStepname() ), errorLog );
    adapter.messageEventService.fireEvent( errorMessage );

    assertEquals( 0, stepInterface.getErrors() );
    assertFalse( stepInterface.isStopped() );
  }

  @Test
  public void testErrorLoggingOnStep() throws KettleException {
    TransMeta transMeta = new TransMeta( getClass().getResource( "grid-to-subtrans.ktr" ).getPath() );
    TransWebSocketEngineAdapter adapter =
      new TransWebSocketEngineAdapter( transMeta, "", 0, false );
    adapter.setLog( logChannel );
    adapter.prepareExecution( new String[] {} );
    StepInterface stepInterface = adapter.getStepInterface( "Data Grid", 0 );
    LogEntry errorLog = LogEntry.LogEntryBuilder.aLogEntry().withLogLevel( LogLevel.ERROR ).build();
    Message errorMessage =
      new LogEvent( new RemoteSource( ModelType.OPERATION, stepInterface.getStepname() ), errorLog );
    adapter.messageEventService.fireEvent( errorMessage );

    assertEquals( 1, stepInterface.getErrors() );
    assertTrue( stepInterface.isStopped() );
  }

  @Test
  public void parametersOfTheTransformationCanBeSet() throws Exception {
    TransMeta transMeta = new TransMeta( getClass().getResource( "grid-to-subtrans.ktr" ).getPath() );
    transMeta.addParameterDefinition( "OUTPUT_DIR", "/tmp", "Folder for result.csv" );
    TransWebSocketEngineAdapter adapter = new TransWebSocketEngineAdapter( transMeta, "", -1, false );
    // what Pan does with -param:OUTPUT_DIR=/data/out (PanCommandExecutor.configureParameters)
    assertTrue( java.util.Arrays.asList( adapter.listParameters() ).contains( "OUTPUT_DIR" ) );
    adapter.setParameterValue( "OUTPUT_DIR", "/data/out" );
    adapter.getTransMeta().setParameterValue( "OUTPUT_DIR", "/data/out" );
    adapter.prepareExecution( new String[] {} );
    assertEquals( "/data/out", adapter.getTransMeta().getVariable( "OUTPUT_DIR" ) );
  }

  @Test
  public void runningFromStartUntilTheRunEnds() throws Exception {
    TransMeta transMeta = new TransMeta( getClass().getResource( "grid-to-subtrans.ktr" ).getPath() );
    DaemonMessagesClientEndpoint daemonEndpoint = mock( DaemonMessagesClientEndpoint.class );
    TransWebSocketEngineAdapter adapter =
      new TransWebSocketEngineAdapter( transMeta, "", -1, false ) {
        @Override public DaemonMessagesClientEndpoint getDaemonEndpoint() throws KettleException {
          return daemonEndpoint;
        }
      };
    adapter.prepareExecution( new String[] {} );
    assertFalse( "not running before the request is sent", adapter.isRunning() );
    adapter.startThreads();
    assertTrue( "running once the request is sent (Pan waits only then)", adapter.isRunning() );
    adapter.finishProcess( true );
    assertFalse( "not running once the run ended", adapter.isRunning() );
    adapter.closeSessionMonitor();
  }

  @Test
  public void testSafeStopStaysRunningUntilStopped() throws Exception {
    TransMeta transMeta = new TransMeta( getClass().getResource( "grid-to-subtrans.ktr" ).getPath() );
    DaemonMessagesClientEndpoint daemonEndpoint = mock( DaemonMessagesClientEndpoint.class );
    CountDownLatch latch = new CountDownLatch( 1 );
    TransWebSocketEngineAdapter adapter =
      new TransWebSocketEngineAdapter( transMeta, "", -1, false ) {
        @Override public DaemonMessagesClientEndpoint getDaemonEndpoint() throws KettleException {
          return daemonEndpoint;
        }

        @Override public void waitUntilFinished() {
          try {
            latch.await( 5, TimeUnit.SECONDS );
          } catch ( InterruptedException e ) {
            fail( e.getMessage() );
          }
        }
      };
    adapter.prepareExecution( new String[] {} );
    adapter.getSteps().stream().map( stepMetaDataCombi -> stepMetaDataCombi.step )
      .forEach( step -> step.setRunning( true ) );
    adapter.safeStop();
    StopMessage.builder()
      .reasonPhrase( "User Request" )
      .safeStop( true )
      .build();
    verify( daemonEndpoint ).sendMessage( argThat( matchesSafeStop() ) );
    List<StepMetaDataCombi> steps = adapter.getSteps();
    steps.stream().map( s -> s.step ).forEach( step -> assertEquals( "Halting", step.getStatus().getDescription() ) );
    latch.countDown();
  }

  private ArgumentMatcher<StopMessage> matchesSafeStop() {
    return new ArgumentMatcher<StopMessage>() {
      @Override
      public boolean matches( StopMessage stopMessage ) {
        return stopMessage.isSafeStop();
      }

      @Override
      public Class<?> type() {
        return ArgumentMatcher.super.type();
      }
    };
  }
}
