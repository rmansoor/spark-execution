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

import org.apache.commons.lang3.StringUtils;
import org.pentaho.di.i18n.BaseMessages;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Optional;

/**
 * Created by rfellows on 3/30/17.
 */
public class SparkDriverAppBuilder {
  private static final Class<?> PKG = SparkDriverAppBuilder.class;

  //messages
  private static final String INFO_CREATING_ZIP = "INFO.CreatingZip";
  private static final String INFO_PLUGINS_EXCLUDED = "INFO.PluginsExcluded";
  private static final String INFO_PLUGINS_INCLUDED = "INFO.PluginsIncluded";
  private static final String INFO_DONE = "INFO.Done";
  private static final String ERROR_FAILED_BUILD_ZIP = "ERROR.FailedToBuildZip";

  private static final String PLUGINS = "plugins";
  private static final String PRT_SEP = "**************************";

  public static void main( String[] args ) {
    CommandLineHandler commandLineHandler = new CommandLineHandler( args );
    AppBuilderContext context = commandLineHandler.parse();

    if ( context == null || !context.isValid() ) {
      return;
    }

    // Zip up the data-integration folder
    System.out.println( BaseMessages.getString( PKG, INFO_CREATING_ZIP, context.getOutputFilePath() ) );
    SparkDriverAssembly driverAssembly = new SparkDriverAssembly( context, context::getMetaStoreLocation,
      context::getSharedObjectsLocation );

    try {
      driverAssembly.build();

      if ( driverAssembly.driverBuilder.getExcludedPlugins().size() > 0 ) {
        System.out.println( StringUtils.EMPTY );
        System.out.println( PRT_SEP );
        System.out.println( BaseMessages.getString( PKG, INFO_PLUGINS_EXCLUDED ) );
        System.out.println( PRT_SEP );
        driverAssembly.driverBuilder.getExcludedPlugins()
          .stream()
          .sorted()
          .forEach( path -> System.out.println( path.toFile().getName() ) );
      }

      File pluginsfolder = new File( context.getPdiLocation(), PLUGINS );
      if ( pluginsfolder != null && pluginsfolder.listFiles() != null
        && pluginsfolder.listFiles().length > driverAssembly.driverBuilder.getExcludedPlugins().size() ) {

        System.out.println( StringUtils.EMPTY );
        System.out.println( PRT_SEP );
        System.out.println( BaseMessages.getString( PKG, INFO_PLUGINS_INCLUDED ) );
        System.out.println( PRT_SEP );
        Arrays.stream( pluginsfolder.listFiles() )
          .filter( File::isDirectory )
          .filter( file -> {
            // determine what is included by figuring out what was NOT excluded
            Optional<String> first = driverAssembly.driverBuilder.getExcludedPlugins()
              .stream()
              .map( path -> path.toFile().getAbsolutePath() )
              .filter( s -> s.equals( file.getAbsolutePath() ) ).findFirst();
            // if we have a match then it was on the exclude list... filter that out
            return !first.isPresent();
          } )
          .sorted()
          .forEach( file -> System.out.println( file.getName() ) );
      }

      System.out.println( StringUtils.EMPTY );
      System.out.println( BaseMessages.getString( PKG, INFO_DONE, context.getOutputFilePath() ) );
    } catch ( IOException e ) {
      System.err.println( BaseMessages.getString( PKG, ERROR_FAILED_BUILD_ZIP, context.getOutputFilePath() ) );
      e.printStackTrace();
    }

  }

}
