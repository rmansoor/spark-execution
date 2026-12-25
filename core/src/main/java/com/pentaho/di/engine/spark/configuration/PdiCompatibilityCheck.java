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

import org.pentaho.di.core.annotations.KettleLifecyclePlugin;
import org.pentaho.di.core.lifecycle.KettleLifecycleListener;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.i18n.BaseMessages;

import java.util.ArrayList;
import java.util.List;

/**
 * Checks at PDI start-up that PDI has the hooks Kettle on Spark needs: a run configuration type from a plugin and a
 * transformation engine per run configuration (CWDI-422). A PDI 10.1 without them cannot offer the Spark run
 * configuration or run transformations on Spark; instead of class loading errors later, this logs one message that
 * says what is missing.
 */
@KettleLifecyclePlugin( id = "SparkExecutionPdiCheck", name = "Kettle on Spark: PDI compatibility check" )
public class PdiCompatibilityCheck implements KettleLifecycleListener {

  private static final Class<?> PKG = PdiCompatibilityCheck.class;

  /** The PDI classes the Spark run configuration and engine use. */
  static final String[] REQUIRED = {
    "org.pentaho.di.trans.DefaultTransFactoryManager",
    "org.pentaho.di.trans.TransFactory",
    "org.pentaho.di.engine.configuration.api.RunConfigurationProviderFactory",
    "org.pentaho.di.engine.configuration.api.CheckedMetaStoreSupplier" };

  private final LogChannelInterface log;
  private final ClassLoader classLoader;

  public PdiCompatibilityCheck() {
    this( new LogChannel( "Kettle on Spark" ), PdiCompatibilityCheck.class.getClassLoader() );
  }

  PdiCompatibilityCheck( LogChannelInterface log, ClassLoader classLoader ) {
    this.log = log;
    this.classLoader = classLoader;
  }

  /** @return the required PDI classes that this plugin cannot load */
  List<String> missing() {
    List<String> missing = new ArrayList<>();
    for ( String name : REQUIRED ) {
      try {
        Class.forName( name, false, classLoader );
      } catch ( ClassNotFoundException | LinkageError e ) {
        missing.add( name );
      }
    }
    return missing;
  }

  @Override
  public void onEnvironmentInit() {
    List<String> missing = missing();
    if ( !missing.isEmpty() ) {
      log.logError( BaseMessages.getString( PKG, "PdiCompatibilityCheck.Missing", String.join( ", ", missing ) ) );
    }
  }

  @Override
  public void onEnvironmentShutdown() {
    // nothing to do
  }
}
