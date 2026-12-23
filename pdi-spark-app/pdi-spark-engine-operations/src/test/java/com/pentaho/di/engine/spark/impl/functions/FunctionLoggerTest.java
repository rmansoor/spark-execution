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

package com.pentaho.di.engine.spark.impl.functions;

import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;

import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Created by nbaker on 4/22/2017.
 */
public class FunctionLoggerTest {

  FunctionLogger functionLogger;
  CustomCollectionAccumulator<LogEntry> accumulator;

  @Before
  public void setUp() throws Exception {
    accumulator = new CustomCollectionAccumulator<>();
    functionLogger = new FunctionLogger( accumulator );
  }

  @Test
  public void basic() throws Exception {
    functionLogger.basic( "Testing" );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.BASIC ) );
  }

  @Test
  public void basic1() throws Exception {
    Throwable throwable = mock( Throwable.class );
    functionLogger.basic( "Testing", throwable );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.BASIC ) );
    assertThat( logEntry.getThrowable(), is( throwable ) );
  }

  @Test
  public void error() throws Exception {
    functionLogger.error( "Testing" );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.ERROR ) );
  }

  @Test
  public void error1() throws Exception {
    Throwable throwable = mock( Throwable.class );
    functionLogger.error( "Testing", throwable );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.ERROR ) );
    assertThat( logEntry.getThrowable(), is( throwable ) );
  }

  @Test
  public void minimal() throws Exception {
    functionLogger.minimal( "Testing" );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.MINIMAL ) );
  }

  @Test
  public void minimal1() throws Exception {
    Throwable throwable = mock( Throwable.class );
    functionLogger.minimal( "Testing", throwable );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.MINIMAL ) );
    assertThat( logEntry.getThrowable(), is( throwable ) );
  }

  @Test
  public void detailed() throws Exception {
    functionLogger.detailed( "Testing" );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.DETAILED ) );
  }

  @Test
  public void detailed1() throws Exception {
    Throwable throwable = mock( Throwable.class );
    functionLogger.detailed( "Testing", throwable );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.DETAILED ) );
    assertThat( logEntry.getThrowable(), is( throwable ) );
  }

  @Test
  public void debug() throws Exception {
    functionLogger.debug( "Testing" );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.DEBUG ) );
  }

  @Test
  public void debug1() throws Exception {
    Throwable throwable = mock( Throwable.class );
    functionLogger.debug( "Testing", throwable );
    assertThat( accumulator.value().size(), is( 1 ) );
    LogEntry logEntry = accumulator.value().get( 0 );
    assertThat( logEntry.getMessage(), is( "Testing" ) );
    assertThat( logEntry.getLogLogLevel(), is( LogLevel.DEBUG ) );
    assertThat( logEntry.getThrowable(), is( throwable ) );
  }

}
