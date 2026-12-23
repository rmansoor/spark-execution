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

import com.google.common.base.Enums;
import com.google.common.base.Strings;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.pan.CommandLineOption;

import java.io.File;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * Created by hudak on 3/27/17.
 */
public class CLI {
  private static final Class<?> PKG = CLI.class;
  private static final String SPARK = "spark";
  private static final String Y_UPPER = "Y";

  private static final String CMD_LINE_OPT_KTR_FILE = "ktrFile";
  private static final String CMD_LINE_OPT_ENGINE_ID = "engineId";
  private static final String CMD_LINE_OPT_LOG_LEVEL = "logLevel";
  private static final String CMD_LINE_OPT_RUN_IN_DRIVER = "runInDriver";
  private static final String CMD_LINE_OPT_KEEP_ALIVE = "keepAlive";

  //messaged
  private static final String KTR_FILE = "CLI.KtrFile";
  private static final String PLUGIN_ID = "CLI.PluginId";
  private static final String LOG_LEVEL = "CLI.LogLevel";
  private static final String RUN_IN_DRIVER = "CLI.RunInDriver";
  private static final String KEEP_PRC_RUNNING = "CLI.KeepProcessRunning";

  private final StringBuilder ktrFile = new StringBuilder();
  private final StringBuilder engine = new StringBuilder();
  private final StringBuilder logLevel = new StringBuilder();
  private final StringBuilder keepAlive = new StringBuilder();
  private final StringBuilder runInDriver = new StringBuilder();
  private final CommandLineOption[] options = new CommandLineOption[] {
    new CommandLineOption( CMD_LINE_OPT_KTR_FILE, BaseMessages.getString( PKG, KTR_FILE ), ktrFile ),
    new CommandLineOption( CMD_LINE_OPT_ENGINE_ID, BaseMessages.getString( PKG, PLUGIN_ID ), engine ),
    new CommandLineOption( CMD_LINE_OPT_LOG_LEVEL, BaseMessages.getString( PKG, LOG_LEVEL ), logLevel ),
    new CommandLineOption( CMD_LINE_OPT_RUN_IN_DRIVER, BaseMessages.getString( PKG, RUN_IN_DRIVER ), runInDriver, true,
      false ),
    new CommandLineOption( CMD_LINE_OPT_KEEP_ALIVE, BaseMessages.getString( PKG, KEEP_PRC_RUNNING ), keepAlive, true,
      true )
  };

  public void printUsage() {
    CommandLineOption.printUsage( options );
  }

  public boolean parse( List<String> args ) {
    reset();
    return CommandLineOption.parseArguments( args, options, new LogChannel( this ) );
  }

  private void reset() {
    Stream.of( ktrFile, engine, logLevel, runInDriver, keepAlive ).forEach( builder -> builder.setLength( 0 ) );
  }

  public Optional<String> getKtrPath() {
    return Optional.of( ktrFile.toString() ).map( Strings::emptyToNull );
  }

  public Optional<File> getKtrFile() {
    return getKtrPath().map( File::new ).filter( File::isFile );
  }

  public String getEngine() {
    return Optional.of( engine.toString() )
      .map( Strings::emptyToNull )
      .orElse( SPARK );
  }

  public LogLevel getLogLevel() {
    return Enums.getIfPresent( LogLevel.class, Strings.nullToEmpty( logLevel.toString() ) ).or( LogLevel.BASIC );
  }

  public boolean keepAlive() {
    return getBoolean( keepAlive.toString() );
  }

  public boolean runInDriver() {
    return getBoolean( runInDriver.toString() );
  }

  private boolean getBoolean( String value ) {
    return Optional.of( value )
      .filter( Predicate.isEqual( Y_UPPER ) )
      .isPresent();
  }

}
