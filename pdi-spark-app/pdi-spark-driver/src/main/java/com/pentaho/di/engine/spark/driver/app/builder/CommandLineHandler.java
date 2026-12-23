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

package com.pentaho.di.engine.spark.driver.app.builder;

import org.apache.commons.cli.BasicParser;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.CommandLineParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.pentaho.di.i18n.BaseMessages;

import java.io.File;

/**
 * Created by rfellows on 3/30/17.
 */
public class CommandLineHandler {
  private static final Class<?> PKG = CommandLineHandler.class;

  //messages
  private static final String HELP_DESC = "HELP.helpDesc";
  private static final String HELP_PDI_LOC_DESC = "HELP.pdiLocationDesc";
  private static final String HELP_OUTPUT_LOC_DESC = "HELP.outputLocationDesc";
  private static final String HELP_METASTORE_LOC_DESC = "HELP.metaStoreLocationDesc";
  private static final String HELP_SHARED_OBJECTS_LOC_DESC = "HELP.sharedObjectLocDesc";
  private static final String HELP_PLUGIN_EXCLUDE_DESC = "HELP.pluginExcludeDesc";
  private static final String HELP_EXCLUDE_DESC = "HELP.excludeDesc";
  private static final String ERROR_GENERIC = "ERROR.generic";

  private static final String CMD_LINE_SYNTAX =
    "SparkAppDriverBuilder [-h] [-p <path>] [-o <path>] [-m <path>] [-s <path>] [-e <plugin1> ... <pluginN>] [-x <pattern1> ... <patternN>]";
  private static final String NEWLINE = "\n";
  private static final String HELP = "help";
  private static final String PDI_LOCATION = "pdiLocation";
  private static final String OUTPUT_LOCATION = "outputLocation";
  private static final String METASTORE_LOCATION = "metaStoreLocation";
  private static final String SHARED_OBJECTS_LOCATION = "sharedObjectsLocation";
  private static final String EXCLUDE_PLUGINS = "exclude-plugins";
  private static final String EXCLUDE = "exclude";
  //options
  private static final String OPT_HELP = "h";
  private static final String OPT_PDI_LOCATION = "p";
  private static final String OPT_OUTPUT_LOCATION = "o";
  private static final String OPT_METASTORE_LOCATION = "m";
  private static final String OPT_SHARED_OBJECTS_LOCATION = "s";
  private static final String OPT_EXCLUDE_PLUGINS = "e";
  private static final String OPT_EXCLUDE = "x";
  protected HelpFormatter formatter;
  private String[] args;
  private Options options = new Options();
  private CommandLineParser parser = new BasicParser();

  public CommandLineHandler( String[] args ) {
    this.args = args;
    options.addOption( OPT_HELP, HELP, false, BaseMessages.getString( PKG, HELP_DESC ) );
    options.addOption( OPT_PDI_LOCATION, PDI_LOCATION, true, BaseMessages.getString( PKG, HELP_PDI_LOC_DESC ) );
    options.addOption( OPT_OUTPUT_LOCATION, OUTPUT_LOCATION, true,
      BaseMessages.getString( PKG, HELP_OUTPUT_LOC_DESC ) );
    options.addOption( OPT_METASTORE_LOCATION, METASTORE_LOCATION, true,
      BaseMessages.getString( PKG, HELP_METASTORE_LOC_DESC ) );
    options.addOption( OPT_SHARED_OBJECTS_LOCATION, SHARED_OBJECTS_LOCATION, true,
      BaseMessages.getString( PKG, HELP_SHARED_OBJECTS_LOC_DESC ) );

    Option pluginExcludes =
      new Option( OPT_EXCLUDE_PLUGINS, EXCLUDE_PLUGINS, true, BaseMessages.getString( PKG, HELP_PLUGIN_EXCLUDE_DESC ) );
    pluginExcludes.setArgs( Option.UNLIMITED_VALUES );
    options.addOption( pluginExcludes );

    Option excludes = new Option( OPT_EXCLUDE, EXCLUDE, true, BaseMessages.getString( PKG, HELP_EXCLUDE_DESC ) );
    // allow multiple exclude patterns
    excludes.setArgs( Option.UNLIMITED_VALUES );
    options.addOption( excludes );

  }

  public AppBuilderContext parse() {
    try {
      CommandLine cmd = parser.parse( options, args );
      AppBuilderContext context = new AppBuilderContext();

      if ( cmd.hasOption( OPT_HELP ) ) {
        help();
        return null;
      }

      if ( cmd.hasOption( OPT_PDI_LOCATION ) ) {
        context.setPdiLocation( new File( cmd.getOptionValue( OPT_PDI_LOCATION ) ) );
      }

      if ( cmd.hasOption( OPT_OUTPUT_LOCATION ) ) {
        context.setOutputLocation( new File( cmd.getOptionValue( OPT_OUTPUT_LOCATION ) ) );
      }
      if ( cmd.hasOption( OPT_METASTORE_LOCATION ) ) {
        context.setMetaStoreLocation( new File( cmd.getOptionValue( OPT_METASTORE_LOCATION ) ) );
      }
      if ( cmd.hasOption( OPT_SHARED_OBJECTS_LOCATION ) ) {
        context.setSharedObjectsLocation( new File( cmd.getOptionValue( OPT_SHARED_OBJECTS_LOCATION ) ) );
      }

      if ( cmd.hasOption( OPT_EXCLUDE ) ) {
        String[] excludedValues = cmd.getOptionValues( OPT_EXCLUDE );
        if ( excludedValues != null ) {
          context.exclude( excludedValues );
        }
      }

      if ( cmd.hasOption( OPT_EXCLUDE_PLUGINS ) ) {
        String[] excludedPlugins = cmd.getOptionValues( OPT_EXCLUDE_PLUGINS );
        if ( excludedPlugins != null ) {
          context.excludePlugin( excludedPlugins );
        }
      }
      // make sure we have everything we need
      context.validate();

      return context;
    } catch ( Exception e ) {
      System.err.println( BaseMessages.getString( PKG, ERROR_GENERIC, e.getMessage() ) );
      help();
      return null;
    }
  }

  public void help() {
    if ( formatter == null ) {
      formatter = new HelpFormatter();
    }

    formatter.setWidth( 120 );
    formatter.setNewLine( NEWLINE );
    formatter.printHelp( CMD_LINE_SYNTAX, options );
  }

}
