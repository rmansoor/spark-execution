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

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.File;
import java.io.IOException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.when;

/**
 * Unit tests for SparkContextDriver.
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class SparkContextDriverTest {

  private static final String REQUEST_ID = "requestID";
  SparkContextDriver sparkContextDriver = null;
  File temp = null;
  @Mock private RequestHandler requestHandler;

  @Before
  public void setUp() throws IOException {
    temp = File.createTempFile( SparkWebSocketMainTest.ARGTEST, SparkWebSocketMainTest.KEYTAB_EXT );
    String[] testArgs = SparkWebSocketMainTest
      .getArguments( SparkWebSocketMainTest.REQUEST_ID, SparkWebSocketMainTest.DAEMON_URL,
        SparkWebSocketMainTest.DSP, temp.getAbsolutePath(), SparkWebSocketMainTest.KP,
        temp.getAbsolutePath(),
        Boolean.toString( false ), SparkWebSocketMainTest.VL_LIVING, SparkWebSocketMainTest.VL_IDLE,
        SparkWebSocketMainTest.VL_REQ_THREADS, SparkWebSocketMainTest.VL_MAX_MSG_BUFF_SIZE,
        SparkWebSocketMainTest.VL_FIRST_REQ_TOUT, SparkWebSocketMainTest.VL_SESS_MONT_TIME_INTRVL );

    SparkWebSocketMain.ArgHandler argHandler = new SparkWebSocketMain.ArgHandler( testArgs );
    sparkContextDriver = new SparkContextDriver( argHandler );
  }

  @Test
  public void driverInit() {
    assertFalse( sparkContextDriver.isContextReady() );
    assertFalse( sparkContextDriver.isDisableProxyUser() );
    assertEquals( temp.getAbsolutePath(), sparkContextDriver.getProxyKeyTab() );
    assertEquals( SparkWebSocketMainTest.DAEMON_URL, sparkContextDriver.getDaemonURL() );
    assertEquals( temp.getAbsolutePath(), sparkContextDriver.getDriverSecurityKeyTab() );
    assertEquals( SparkWebSocketMainTest.DSP, sparkContextDriver.getDriverSecurityPrincipal() );
    assertEquals( SparkWebSocketMainTest.VL_REQ_THREADS, String.valueOf( sparkContextDriver.getMaxRequestThread() ) );
    assertNull( sparkContextDriver.getActingPrincipal() );
  }

  @Test
  public void driverActive() {
    when( requestHandler.getRequestId() ).thenReturn( REQUEST_ID );
    sparkContextDriver.newExecuteRequest( requestHandler );

    assertEquals( requestHandler, sparkContextDriver.getRequestHandler( REQUEST_ID ) );
    sparkContextDriver.finishedExecutingRequest( REQUEST_ID );
    assertNull( sparkContextDriver.getRequestHandler( REQUEST_ID ) );
  }

  @Test
  public void theDriverStopsOnlyASparkSessionItCreated() {
    org.apache.spark.sql.SparkSession mine = org.mockito.Mockito.mock( org.apache.spark.sql.SparkSession.class );
    SparkContextDriver driver = org.mockito.Mockito.mock( SparkContextDriver.class,
      org.mockito.Mockito.CALLS_REAL_METHODS );
    driver.useSparkSession( mine, true );
    driver.stopSparkSession();
    org.mockito.Mockito.verify( mine ).stop();

    org.apache.spark.sql.SparkSession runtimes = org.mockito.Mockito.mock( org.apache.spark.sql.SparkSession.class );
    driver.useSparkSession( runtimes, false );
    driver.stopSparkSession();
    org.mockito.Mockito.verify( runtimes, org.mockito.Mockito.never() ).stop();
  }
}
