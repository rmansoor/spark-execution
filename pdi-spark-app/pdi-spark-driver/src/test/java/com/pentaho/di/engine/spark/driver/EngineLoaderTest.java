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

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.Appender;
import org.junit.Test;
import org.pentaho.platform.api.util.LogUtil;

import java.io.StringWriter;

import static org.junit.Assert.assertEquals;

public class EngineLoaderTest {


  @Test
  public void testFetchTimeoutDefault() {
    // Test default setting when not set
    long result = EngineLoader.fetchTimeout();
    assertEquals( 120L, result );
  }

  @Test
  public void testFetchTimeoutOverride() {
    System.setProperty( "spark.engine.timeout", "240" );
    long result2 = EngineLoader.fetchTimeout();
    assertEquals( 240l, result2 );
  }

  @Test
  public void testFetchTimeoutParseError() {
    // Setup Test Logger to capture log message
    Appender appender = LogUtil.makeAppender( "test", new StringWriter(), "layout" );
    Logger logger = LogManager.getRootLogger();
    LogUtil.addAppender( appender, LogManager.getLogger(), Level.INFO );

    try {
      // Run Test
      System.setProperty( "spark.engine.timeout", "bad" );
      long result3 = EngineLoader.fetchTimeout();
      assertEquals( 120l, result3 );
    } finally {
      LogUtil.removeAppender( appender, LogManager.getLogger() );
    }
  }

}
