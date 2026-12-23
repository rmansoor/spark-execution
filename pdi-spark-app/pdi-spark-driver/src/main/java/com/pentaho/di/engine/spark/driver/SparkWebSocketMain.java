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

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import org.apache.commons.lang3.StringUtils;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static java.util.Arrays.stream;

/**
 * The entry point for the Spark Driver with Spark Context Reuse.
 * Parses command line arguments and instantiates the Spark Context Driver.
 *
 * @author fcamara
 */
public class SparkWebSocketMain {
  static final long DFT_DRV_MAX_LIV_TOUT = 3600000; // 1 hour in ms
  static final long DFT_DRV_MAX_IDLE_TOUT = 900000; // 15 minutes in ms
  static final long DFT_DRV_FIRST_REQ_TOUT =  300000; // 5 minutes in ms
  static final long DFT_DRV_SESSION_MONITOR_TIME_INTERVAL = 5000; // 5 seconds in ms
  //thread pool that creates new threads as needed, but will reuse previously constructed threads when they are
  // available
  static final int DFT_MAX_REQ_THREADS = 0;
  private static final Logger LOG = LoggerFactory.getLogger( SparkWebSocketMain.class );

  //messages
  private static final String EXP_ARG_FORM = "SparkContextBootstrapper.ExpectingArgumentsOfKeyForm";
  private static final String EXP_ARG_NUMBER = "SparkContextBootstrapper.ExpectingArguments";
  private static final String MISSING_FILES = "SparkContextBootstrapper.MissingFiles";
  private static final String KRB_PRINCIPAL = "kerberosPrincipal";
  private static final String KEYYAB_PRINCIPAL = "keytabLocation";
  private static final String DRV_SEC_PRINC = "driver.security.principal";
  private static final String DRV_SEC_KYTAB = "driver.security.keytabLocation";
  private static final String DSB_PRX_USER = "disableProxyUser";
  private static final String DRV_MAX_LIV_TOUT = "driverMaxLivingTimeout";
  private static final String DRV_MAX_IDLE_TOUT = "driverMaxIdleTimeout";
  private static final String MAX_REQ_THREADS = "maxRequestThreads";
  private static final String DRV_MAX_MSG_BUFFER_SIZE = "driverWebsocketMaxMessageBufferSize";
  private static final String DRV_FIRST_REQUEST_TOUT = "driver.firstRequest.timeout";
  private static final String DRV_SESSION_MONITOR_TIME_INTERVAL = "driver.session.monitor.time.interval";
  private static final String EQUAL = "=";
  private static final String NULL = "null";
  private static Class<?> PKG = SparkWebSocketMain.class;

  private SparkWebSocketMain() {
  }

  public static void main( String[] params ) throws Exception {
    ArgHandler args = new ArgHandler( params );
    LOG.debug( args.toString() );

    SparkContextDriver sparkContextDriver = new SparkContextDriver( args );
    sparkContextDriver.run();
  }

  /**
   * Parser for the command line arguments.
   */
  protected static class ArgHandler {
    /**
     * The expected key parameters, used for validation and parsing.  All are expected to be in the form key=value.
     */
    static final java.util.List<String> PARAM_KEYS = List.of(
      KRB_PRINCIPAL, KEYYAB_PRINCIPAL, DRV_SEC_PRINC, DRV_SEC_KYTAB, DSB_PRX_USER,
      DRV_MAX_LIV_TOUT, DRV_MAX_IDLE_TOUT, DRV_FIRST_REQUEST_TOUT, DRV_SESSION_MONITOR_TIME_INTERVAL,
      MAX_REQ_THREADS, DRV_MAX_MSG_BUFFER_SIZE
    );
    /**
     * The expected number of arguments is the 2 required ones ({@link #requestId} and {@link #daemonURL}) plus
     * the number of required key value parameters defined in {@link #PARAM_KEYS}.
     */
    static final int NUM_ARGS = 2 + PARAM_KEYS.size();

    private static final String ARGS_STR =
      "ArgHandler{driverSecurityPrincipal=%s, driverSecurityKeytab=%s, requestId=%s, daemonURL=%s, proxyingUser=%s,"
        + " proxyKeytab=%s, disableProxyUser=%s, driverMaxLivingTimeout=%s, driverMaxIdleTimeout=%s, "
        + "maxRequestThreads=%s, driverWebsocketMaxMessageBufferSize=%s, driverFirstRequestTimeout=%s, driverSessionMonitorTimeInterval=%s}";

    final String driverSecurityPrincipal;
    final String driverSecurityKeytab;
    final String requestId, daemonURL;
    final String proxyingUser, proxyKeytab;
    final long maxDriverLivingTime;
    final long maxDriverIdleTime;
    final long driverFirstRequestTimeout;
    final long driverSessionMonitorTimeInterval;
    final int maxRequestThreads;
    final boolean disableProxyUser;
    final int driverWebsocketMaxMessageBufferSize;

    ArgHandler( String[] args ) throws FileNotFoundException {
      checkArgs( args );

      requestId = args[ 0 ];
      daemonURL = args[ 1 ];

      Map<String, String> mappedParams =
        stream( Arrays.copyOfRange( args, 2, NUM_ARGS ) )
          .collect( Collectors.toMap( getKey(), getVal() ) );

      proxyingUser = mappedParams.get( KRB_PRINCIPAL );
      proxyKeytab = mappedParams.get( KEYYAB_PRINCIPAL );
      driverSecurityPrincipal = mappedParams.get( DRV_SEC_PRINC );
      driverSecurityKeytab = mappedParams.get( DRV_SEC_KYTAB );
      disableProxyUser = Boolean.valueOf( mappedParams.get( DSB_PRX_USER ) );
      maxDriverLivingTime = StringUtils.isNotBlank( mappedParams.get( DRV_MAX_LIV_TOUT ) )
        ? Long.valueOf( mappedParams.get( DRV_MAX_LIV_TOUT ) ) : DFT_DRV_MAX_LIV_TOUT;
      maxDriverIdleTime = StringUtils.isNotBlank( mappedParams.get( DRV_MAX_IDLE_TOUT ) )
        ? Long.valueOf( mappedParams.get( DRV_MAX_IDLE_TOUT ) ) : DFT_DRV_MAX_IDLE_TOUT;
      driverFirstRequestTimeout = StringUtils.isNotBlank( mappedParams.get( DRV_FIRST_REQUEST_TOUT ) )
        ? Long.valueOf( mappedParams.get( DRV_FIRST_REQUEST_TOUT ) ) : DFT_DRV_FIRST_REQ_TOUT;
      driverSessionMonitorTimeInterval = StringUtils.isNotBlank( mappedParams.get( DRV_SESSION_MONITOR_TIME_INTERVAL ) )
        ? Long.valueOf( mappedParams.get( DRV_SESSION_MONITOR_TIME_INTERVAL ) ) : DFT_DRV_SESSION_MONITOR_TIME_INTERVAL;
      maxRequestThreads = StringUtils.isNotBlank( mappedParams.get( MAX_REQ_THREADS ) )
        ? Integer.valueOf( mappedParams.get( MAX_REQ_THREADS ) ) : DFT_MAX_REQ_THREADS;
      driverWebsocketMaxMessageBufferSize = Integer.valueOf( mappedParams.get( DRV_MAX_MSG_BUFFER_SIZE ) );

      checkFilesExistIfSpecified( proxyKeytab, driverSecurityKeytab );
    }

    private void checkFilesExistIfSpecified( String... filenames ) throws FileNotFoundException {
      List<File> missingFiles = Arrays.stream( filenames )
        .filter( ( (Predicate<String>) Strings::isNullOrEmpty ).negate() )
        .map( File::new )
        .filter( ( (Predicate<File>) File::exists ).negate() )
        .collect( Collectors.toList() );
      if ( !missingFiles.isEmpty() ) {
        throw new FileNotFoundException(
          BaseMessages.getString( PKG, MISSING_FILES, Arrays.toString( missingFiles.toArray() ) ) );
      }
    }

    /**
     * Verifies arg count and content.  First 2 args are expected
     * to be requestId and URL, all others are of the form
     * key=value.
     * @param args the command line arguments
     * @throws IllegalArgumentException if the args do not match the expected format or number.
     */
    private void checkArgs( String[] args ) {
      Preconditions.checkArgument( args != null && args.length == NUM_ARGS,
        BaseMessages.getString( PKG, EXP_ARG_NUMBER, NUM_ARGS ) );
      stream( Arrays.copyOfRange( args, 2, NUM_ARGS ) )
        .forEach( arg -> {
          String[] parts = arg.split( EQUAL );
          Preconditions.checkArgument( parts.length == 1 || parts.length == 2,
            BaseMessages.getString( PKG, EXP_ARG_FORM ) );
        } );
    }

    private Function<String, String> getKey() {
      return el -> el.split( EQUAL )[ 0 ];
    }

    private Function<String, String> getVal() {
      return val -> {
        final String[] parts = val.split( EQUAL );
        // the right hand side of the equal, if present and not 'null'
        return parts.length == 2 && !parts[ 1 ].equals( NULL ) ? parts[ 1 ] : StringUtils.EMPTY;
      };
    }

    @Override
    public String toString() {
      return String.format( ARGS_STR, driverSecurityPrincipal, driverSecurityKeytab, requestId, daemonURL, proxyingUser,
        proxyKeytab, Boolean.toString( disableProxyUser ), maxDriverLivingTime, maxDriverIdleTime,
        maxRequestThreads, driverWebsocketMaxMessageBufferSize, driverFirstRequestTimeout, driverSessionMonitorTimeInterval );
    }
  }
}
