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

package com.pentaho.di.engine.spark.configuration;

import org.junit.Test;
import org.pentaho.di.core.logging.LogChannelInterface;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.Arrays;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class PdiCompatibilityCheckTest {

  @Test
  public void aPdiWithTheHooksPasses() {
    LogChannelInterface log = mock( LogChannelInterface.class );
    PdiCompatibilityCheck check = new PdiCompatibilityCheck( log, getClass().getClassLoader() );
    assertTrue( check.missing().isEmpty() );
    check.onEnvironmentInit();
    verify( log, never() ).logError( anyString() );
  }

  @Test
  public void aPdiWithoutTheHooksGetsOneClearMessage() {
    LogChannelInterface log = mock( LogChannelInterface.class );
    // a class loader that sees only the JDK, like a plugin on a PDI without the hooks
    ClassLoader bare = new URLClassLoader( new URL[ 0 ], ClassLoader.getPlatformClassLoader() );
    PdiCompatibilityCheck check = new PdiCompatibilityCheck( log, bare );
    assertEquals( Arrays.asList( PdiCompatibilityCheck.REQUIRED ), check.missing() );
    check.onEnvironmentInit();
    verify( log ).logError( contains( "Kettle on Spark is not available" ) );
    verify( log ).logError( contains( "org.pentaho.di.trans.DefaultTransFactoryManager" ) );
  }
}
