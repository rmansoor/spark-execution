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

package com.pentaho.di.engine.spark.daemon;

import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.events.MetricsEvent;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.api.remote.Message;
import org.pentaho.di.engine.api.remote.StopMessage;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.trans.TransMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.SpringBootTest;
//import org.springframework.boot.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import jakarta.websocket.ContainerProvider;
import jakarta.websocket.Session;
import jakarta.websocket.WebSocketContainer;

import java.io.Serializable;
import java.net.URI;
import java.security.Principal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Created by ccaspanello on 7/31/17.
 */
@RunWith( SpringJUnit4ClassRunner.class )
@SpringBootTest( webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, classes = DaemonMain.class )
@ActiveProfiles( "test" )
public class DaemonMainTest {

  private static final Logger LOG = LoggerFactory.getLogger( DaemonMainTest.class );
  private static final int TIMEOUT = 5;
  private static WebSocketContainer client;
  //  @LocalServerPort
  private String port;

  @BeforeClass
  public static void beforeClass() {
    client = ContainerProvider.getWebSocketContainer();
  }

  //TODO this test has been disabled and broken for a long time. If we want to fix it, we should do so in another
  // effort.

  //@Repeat(20)
  @Ignore // needs to be moved to an integration test suite
  @Test
  public void testExecutionEndpoint() throws Exception {
    KettleEnvironment.init();
    CompletableFuture<List<Message>> result = new CompletableFuture<>();


    TransMeta meta = new TransMeta( getClass().getClassLoader().getResource( "DataGridOnly.ktr" ).getFile() );
    Transformation transformation = TransMetaConverter.convert( meta );

    Session session = client.connectToServer( new MessageTestEndpoint( result ),
      jakarta.websocket.ClientEndpointConfig.Builder.create()
        .encoders( java.util.Collections.singletonList( com.pentaho.di.engine.spark.remote.MessageEncoder.class ) )
        .decoders( java.util.Collections.singletonList( com.pentaho.di.engine.spark.remote.MessageDecoder.class ) )
        .build(),
      new URI( "ws://localhost:" + port + "/execution" ) );
    session.setMaxTextMessageBufferSize( 50000 );

    Map<String, Object> parameters = new HashMap<>();
    Map<String, Object> environment = new HashMap<>();

    Map<String, Set<Class<? extends Serializable>>> reportingTopics = new HashMap<>();
    LogLevel loggingLogLevel = LogLevel.BASIC;
    Principal actingPrincipal = null;

    ExecutionRequest requestMessage =
      new ExecutionRequest( parameters, environment, transformation, reportingTopics, loggingLogLevel,
        actingPrincipal );
    session.getAsyncRemote().sendObject( requestMessage );
    //List<Message> messages = result.get(TIMEOUT, TimeUnit.SECONDS);
    List<Message> messages = result.get( 1500, TimeUnit.SECONDS );
    session.close();

    assertThat( messages.size(), equalTo( 3 ) );

    MetricsEvent metricMessage = (MetricsEvent) messages.get( 0 );
    assertThat( messages.get( 0 ), instanceOf( MetricsEvent.class ) );
    //assertThat( metricMessage.getType(), equalTo( Type.METRIC ) );
    //    assertThat( metricMessage.getObject(), equalTo( "Something from Spark" ) );
    //
    StopMessage stopMessage = (StopMessage) messages.get( 2 );
    assertThat( stopMessage.getReasonPhrase(), equalTo( "Transformation Complete" ) );
  }

}
