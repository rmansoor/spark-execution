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

package com.pentaho.di.engine.spark.daemon.config;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Locale;

import static org.junit.Assert.assertEquals;

/**
 * Unit tests for MessageLoader class
 *
 * @author fcamara
 */
@RunWith( MockitoJUnitRunner.class )
public class MessageLoaderTest {
  private static final String ARG1 = "arg1";
  private static final String ARG2 = "arg2";
  private static final String HELLO_WORLD_EN = "Hello World!";
  private static final String HELLO_WORLD_DFT = "Hello World! (default file - french test)";
  private static final String HELLO_WORLD_ARGS_EN = String.format( "Hello %s World %s!", ARG1, ARG2 );
  private static final String HELLO_WORLD_PT = "Olá Mundo!";
  private static final String HELLO_WORLD_ARGS_PT = String.format( "Olá %s Mundo %s!", ARG1, ARG2 );
  private static final String DEFAULT_HELLO_WORLD_EN = "Hello World! (default)";
  private static final String DEFAULT_HELLO_WORLD_ARGS_EN = String.format( "Hello %s World %s! (default)", ARG1, ARG2 );
  private static final String DEFAULT_HELLO_WORLD_PT = "Olá Mundo! (default)";
  private static final String DEFAULT_HELLO_WORLD_ARGS_PT = String.format( "Olá %s Mundo %s! (default)", ARG1, ARG2 );

  private static final Locale PT_LOCALE = new Locale( "pt", "PT" );
  //Localization properties
  private static final String LOC_HELLO_WORLD = "Hello.World";
  private static final String LOC_HELLO_WORLD_ARGS = "Hello.World.Args";
  private static final String DEFAULT_LOC_HELLO_WORLD = "Default.Hello.World";
  private static final String DEFAULT_LOC_HELLO_WORLD_ARGS = "Default.Hello.World.Args";

  @Test
  public void helloWorldEnUs() {
    assertEquals( HELLO_WORLD_EN, getMessage( Locale.US, false, LOC_HELLO_WORLD, ARG1, ARG2 ) );
  }

  @Test
  public void helloWorldArgsEnUs() {
    assertEquals( HELLO_WORLD_ARGS_EN, getMessage( Locale.US, false, LOC_HELLO_WORLD_ARGS, ARG1, ARG2 ) );
  }

  @Test
  public void helloWorldPtPt() {
    assertEquals( HELLO_WORLD_PT, getMessage( PT_LOCALE, false, LOC_HELLO_WORLD ) );
  }

  @Test
  public void helloWorldArgsPtPt() {
    assertEquals( HELLO_WORLD_ARGS_PT, getMessage( PT_LOCALE, false, LOC_HELLO_WORLD_ARGS, ARG1, ARG2 ) );
  }

  // default file
  @Test
  public void defaultHelloWorldEnUs() {
    assertEquals( DEFAULT_HELLO_WORLD_EN, getMessage( Locale.US, true, DEFAULT_LOC_HELLO_WORLD, ARG1, ARG2 ) );
  }

  @Test
  public void defaultHelloWorldArgsEnUs() {
    assertEquals( DEFAULT_HELLO_WORLD_ARGS_EN,
      getMessage( Locale.US, true, DEFAULT_LOC_HELLO_WORLD_ARGS, ARG1, ARG2 ) );
  }

  @Test
  public void defaultHelloWorldPtPt() {
    assertEquals( DEFAULT_HELLO_WORLD_PT, getMessage( PT_LOCALE, true, DEFAULT_LOC_HELLO_WORLD, ARG1, ARG2 ) );
  }

  @Test
  public void defaultHelloWorldArgsPtPt() {
    assertEquals( DEFAULT_HELLO_WORLD_ARGS_PT,
      getMessage( PT_LOCALE, true, DEFAULT_LOC_HELLO_WORLD_ARGS, ARG1, ARG2 ) );
  }

  @Test
  public void helloWorldFranceUnknowLanguage() {
    assertEquals( HELLO_WORLD_DFT, getMessage( Locale.FRANCE, false, LOC_HELLO_WORLD, ARG1, ARG2 ) );
  }

  private String getMessage( Locale useLocale, boolean defaultMsg, String localizedProperty, String... args ) {
    //avoid test error if the default Locale ie not the expected
    Locale defaultLocale = Locale.getDefault();
    Locale.setDefault( useLocale );
    MessageLoader messageLoader = defaultMsg ? new MessageLoader() : new MessageLoader( MessageLoaderTest.class );
    String message;
    if ( args != null && args.length > 0 ) {
      message = messageLoader.get( localizedProperty, args );
    } else {
      message = messageLoader.get( localizedProperty );
    }
    //set back the default locale
    Locale.setDefault( defaultLocale );
    return message;
  }
}
