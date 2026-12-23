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

import org.apache.commons.lang3.StringUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Unit tests for SparkWebSocketMain.
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class SparkWebSocketMainTest {
  static final String REQUEST_ID = "requestId";
  static final String DAEMON_URL = "daemonURL";
  static final String ARGTEST = "argTest";
  static final String KEYTAB_EXT = ".keytab";
  static final String DSP = "dsp";
  static final String KP = "kp";
  static final String VL_LIVING = "1000";
  static final String VL_IDLE = "20000";
  static final String VL_REQ_THREADS = "5";
  static final String VL_MAX_MSG_BUFF_SIZE = "500000";
  static final String VL_FIRST_REQ_TOUT = "12345";
  static final String VL_SESS_MONT_TIME_INTRVL = "3333";
  private static final String DRV_SECURITY_PRNC = "driver.security.principal=%s";
  private static final String DRV_SECURITY_KTABLOC = "driver.security.keytabLocation=%s";
  private static final String KRB_PRINCIPAL = "kerberosPrincipal=%s";
  private static final String KEYTABLOC = "keytabLocation=%s";
  private static final String DSB_PRXUSER = "disableProxyUser=%s";
  private static final String DRV_MX_LV_TOUT = "driverMaxLivingTimeout=%s";
  private static final String DRV_MX_IDL_TOUT = "driverMaxIdleTimeout=%s";
  private static final String MX_REQ_THREADS = "maxRequestThreads=%s";
  private static final String DRV_MAX_MSG_BUFFER_SIZE = "driverWebsocketMaxMessageBufferSize=%s";
  private static final String DRV_FIRST_REQUEST_TOUT = "driver.firstRequest.timeout=%s";
  private static final String DRV_SESSION_MONITOR_TIME_INTERVAL = "driver.session.monitor.time.interval=%s";
  private static final String TEMP_FILE_PATH = "%stemp%stest-%s";
  private static final String FAIL_MSG_FILE_NOTFOUND = "Should have thrown a FileNotFoundException.";

  public static String[] getArguments( String requestId, String daemonUrl, String drvSecurityPrincipal,
                                       String drvSecurityKeytabLoc, String krbPrincipal, String keytabLoc,
                                       String disableProxy, String driverMaxLiving, String driverMaxIdle,
                                       String maxReqThreads, String driverMaxMessageBufferSize,
                                       String driverFirstRequestTimeout, String driverSessionMonitorTimeInterval ) {
    return new String[] { requestId, daemonUrl,
      String.format( DRV_SECURITY_PRNC, drvSecurityPrincipal ),
      String.format( DRV_SECURITY_KTABLOC, drvSecurityKeytabLoc ),
      String.format( KRB_PRINCIPAL, krbPrincipal ),
      String.format( KEYTABLOC, keytabLoc ),
      String.format( DSB_PRXUSER, disableProxy ),
      String.format( DRV_MX_LV_TOUT, driverMaxLiving ),
      String.format( DRV_MX_IDL_TOUT, driverMaxIdle ),
      String.format( MX_REQ_THREADS, maxReqThreads ),
      String.format( DRV_MAX_MSG_BUFFER_SIZE, driverMaxMessageBufferSize ),
      String.format( DRV_FIRST_REQUEST_TOUT, driverFirstRequestTimeout ),
      String.format( DRV_SESSION_MONITOR_TIME_INTERVAL, driverSessionMonitorTimeInterval )
    };
  }

  @Test
  public void wrongParamsNumber() {
    String[] testArgs = new String[] { REQUEST_ID, DAEMON_URL };
    assertThrows( IllegalArgumentException.class, () -> new SparkWebSocketMain.ArgHandler( testArgs ) );
  }

  @Test
  public void argHandlerExtractsParams() throws IOException {
    File temp = File.createTempFile( ARGTEST, KEYTAB_EXT );
    String[] testArgs = getArguments( REQUEST_ID, DAEMON_URL, DSP, temp.getAbsolutePath(), KP, temp.getAbsolutePath(),
      Boolean.toString( false ), VL_LIVING, VL_IDLE, VL_REQ_THREADS, VL_MAX_MSG_BUFF_SIZE, VL_FIRST_REQ_TOUT,
      VL_SESS_MONT_TIME_INTRVL );

    SparkWebSocketMain.ArgHandler args = new SparkWebSocketMain.ArgHandler( testArgs );
    assertEquals( DAEMON_URL, args.daemonURL );
    assertEquals( REQUEST_ID, args.requestId );
    assertEquals( KP, args.proxyingUser );
    assertEquals( temp.getAbsolutePath(), args.proxyKeytab );
    assertEquals( temp.getAbsolutePath(), args.driverSecurityKeytab );
    assertEquals( DSP, args.driverSecurityPrincipal );
    assertFalse( args.disableProxyUser );
    assertEquals( 1000, args.maxDriverLivingTime );
    assertEquals( 20000, args.maxDriverIdleTime );
    assertEquals( 5, args.maxRequestThreads );
    assertEquals( 12345L, args.driverFirstRequestTimeout );
    assertEquals( 3333L, args.driverSessionMonitorTimeInterval );
  }

  @Test
  public void testArgToString() throws IOException {
    File temp = File.createTempFile( ARGTEST, KEYTAB_EXT );
    String[] testArgs = getArguments( REQUEST_ID, DAEMON_URL, DSP, temp.getAbsolutePath(), KP, temp.getAbsolutePath(),
      Boolean.toString( false ), VL_LIVING, VL_IDLE, VL_REQ_THREADS, VL_MAX_MSG_BUFF_SIZE, VL_FIRST_REQ_TOUT,
      VL_SESS_MONT_TIME_INTRVL );

    SparkWebSocketMain.ArgHandler args =
      new SparkWebSocketMain.ArgHandler( testArgs );
    assertEquals( SparkWebSocketMain.ArgHandler.NUM_ARGS, args.toString().split( "," ).length );
    assertEquals( temp.getAbsolutePath(), args.driverSecurityKeytab );
    assertTrue( "driverSecurityKeytab property and/or value not found",
      args.toString().contains( "driverSecurityKeytab=" + temp.getAbsolutePath() ) );
    assertTrue( "driverSecurityPrincipal property and/or value not found",
      args.toString().contains( "driverSecurityPrincipal=" + DSP ) );
    assertTrue( "requestId property and/or value not found",
      args.toString().contains( "requestId=" + REQUEST_ID ) );
    assertTrue( "daemonURL property and/or value not found",
      args.toString().contains( "daemonURL=" + DAEMON_URL ) );
    assertTrue( "proxyingUser property and/or value not found",
      args.toString().contains( "proxyingUser=" + KP ) );
    assertTrue( "proxyKeytab property and/or value not found",
      args.toString().contains( "proxyKeytab=" + temp.getAbsolutePath() ) );
    assertTrue( "disableProxyUser property and/or value not found",
      args.toString().contains( "disableProxyUser=" + Boolean.toString( false ) ) );
    assertTrue( "maxDriverLivingTime property and/or value not found",
      args.toString().contains( "driverMaxLivingTimeout=" + VL_LIVING ) );
    assertTrue( "maxDriverIdleTime property and/or value not found",
      args.toString().contains( "driverMaxIdleTimeout=" + VL_IDLE ) );
    assertTrue( "maxRequestThreads property and/or value not found",
      args.toString().contains( "maxRequestThreads=" + VL_REQ_THREADS ) );
    assertTrue( "driverWebsocketMaxMessageBufferSize property and/or value not found",
      args.toString().contains( "driverWebsocketMaxMessageBufferSize=" + VL_MAX_MSG_BUFF_SIZE ) );
    assertTrue( "driverFirstRequestTimeout property and/or value not found",
      args.toString().contains( "driverFirstRequestTimeout=" + VL_FIRST_REQ_TOUT ) );
    assertTrue( "driverSessionMonitorTimeInterval property and/or value not found",
      args.toString().contains( "driverSessionMonitorTimeInterval=" + VL_SESS_MONT_TIME_INTRVL ) );

  }

  @Test
  public void argHandlerWithUnsetValues() throws IOException {
    String[] testArgs =
      getArguments( REQUEST_ID, DAEMON_URL, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY,
        StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, VL_MAX_MSG_BUFF_SIZE,
        StringUtils.EMPTY, StringUtils.EMPTY );

    SparkWebSocketMain.ArgHandler args =
      new SparkWebSocketMain.ArgHandler( testArgs );
    assertEquals( DAEMON_URL, args.daemonURL );
    assertEquals( REQUEST_ID, args.requestId );
    assertTrue( args.proxyingUser.isEmpty() );
    assertTrue( args.proxyKeytab.isEmpty() );
    assertTrue( args.driverSecurityKeytab.isEmpty() );
    assertTrue( args.driverSecurityPrincipal.isEmpty() );
    assertFalse( args.disableProxyUser );
    assertEquals( SparkWebSocketMain.DFT_DRV_MAX_LIV_TOUT, args.maxDriverLivingTime );
    assertEquals( SparkWebSocketMain.DFT_DRV_MAX_IDLE_TOUT, args.maxDriverIdleTime );
    assertEquals( SparkWebSocketMain.DFT_MAX_REQ_THREADS, args.maxRequestThreads );
    assertEquals( SparkWebSocketMain.DFT_DRV_FIRST_REQ_TOUT, args.driverFirstRequestTimeout );
    assertEquals( SparkWebSocketMain.DFT_DRV_SESSION_MONITOR_TIME_INTERVAL, args.driverSessionMonitorTimeInterval );
  }

  @Test
  public void argHandlerValidatesKeytabExistence() {
    String nonExistentFileName =
      String.format( TEMP_FILE_PATH, File.pathSeparator, File.pathSeparator, UUID.randomUUID() );
    String[] testArgs = getArguments( REQUEST_ID, DAEMON_URL, DSP, nonExistentFileName, KP, nonExistentFileName,
      Boolean.toString( false ), StringUtils.EMPTY, StringUtils.EMPTY, StringUtils.EMPTY, VL_MAX_MSG_BUFF_SIZE,
      VL_FIRST_REQ_TOUT, VL_SESS_MONT_TIME_INTRVL );
    try {
      new SparkWebSocketMain.ArgHandler( testArgs );
      fail( FAIL_MSG_FILE_NOTFOUND );
    } catch ( FileNotFoundException fnf ) {
      assertTrue( fnf.getMessage().contains( nonExistentFileName ) );
    }
  }

  @Test
  public void testArgHandlerFailsWithMissingArgs() {
    assertThrows( IllegalArgumentException.class,
      () -> new SparkWebSocketMain.ArgHandler( new String[] { "requestId", "daemonURL", "foo=bar" } ) );
  }
}
