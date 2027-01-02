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

package com.crosswalkdata.di.engine.spark.driver;

import org.apache.spark.scheduler.SparkListenerApplicationEnd;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertTrue;

public class DriverDiagnosticsTest {
  @Test
  public void theThreadDumpNamesThisThreadAndItsFrames() {
    String dump = DriverDiagnostics.threadDump();
    assertTrue( dump, dump.contains( "\"" + Thread.currentThread().getName() + "\"" ) );
    assertTrue( dump, dump.contains( "theThreadDumpNamesThisThreadAndItsFrames" ) );
  }

  @Test
  public void theApplicationEndIsReportedWithADump() {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    PrintStream out = new PrintStream( bytes, true, StandardCharsets.UTF_8 );
    DriverDiagnostics.applicationEndListener( out, () -> "\"main\" RUNNABLE\n    at Some.stop\n" )
      .onApplicationEnd( new SparkListenerApplicationEnd( 1234L, scala.Option.empty() ) );
    String text = bytes.toString( StandardCharsets.UTF_8 );
    assertTrue( text, text.contains( "the Spark application ended (1234)" ) );
    assertTrue( text, text.contains( "at Some.stop" ) );
  }
}
