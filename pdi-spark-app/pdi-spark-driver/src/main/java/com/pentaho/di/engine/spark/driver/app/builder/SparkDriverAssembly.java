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

import com.google.common.io.Files;
import org.pentaho.di.i18n.BaseMessages;

import java.io.File;
import java.io.IOException;
import java.util.function.Supplier;

/**
 * Created by rfellows on 4/17/17.
 */
public class SparkDriverAssembly {

  private static final Class<?> PKG = SparkDriverAssembly.class;

  private static final String INFO_INCLUDE_METASTORE_LOCATION = "INFO.IncludeMetastoreLocation";
  private static final String INFO_INCLUDE_SHARED_OBJECTS_LOCATION = "INFO.IncludeSharedObjectsLocation";
  private static final String INFO_METASTORE_PACKED = "INFO.MetastorePacked";
  private static final String ERROR_METASTORE_NOT_FOUND = "ERROR.MetastoreLocationNotFound";
  private static final String ERROR_SHARED_OBJECTS_NOT_FOUND = "ERROR.SharedObjectsLocationNotFound";
  private static final String PDI_SPARK_EXECUTOR_ZIP = "pdi-spark-executor.zip";
  private static final String PDI_SPARK_METASTORE_ZIP = "pdi-spark-metastore.zip";
  private static final String SCRPT_DAEMON_SH = "spark-execution-daemon/daemon.sh";
  private static final String SCRPT_DAEMON_SH_PATH = "data-integration/spark-execution-daemon/%s";
  private static final String[] EXTRA_EXECUTOR_EXCLUSIONS = {
    "**/data-integration/libswt",
    "**/data-integration/lib",
    "**/data-integration/spark-execution-daemon"
  };

  ZipBuilder driverBuilder;
  ZipBuilder executorBuilder;
  ZipBuilder metaStoreBuilder;
  java.util.List<String> packedMetaStoreEntries = java.util.Collections.emptyList();
  private AppBuilderContext context;
  private Supplier<File> metastoreFileSupplier;
  private Supplier<File> sharedObjectFileSupplier;

  public SparkDriverAssembly( AppBuilderContext context, Supplier<File> metastoreFileSupplier,
                              Supplier<File> sharedObjectFileSupplier ) {
    this.context = context;
    this.metastoreFileSupplier = metastoreFileSupplier;
    this.sharedObjectFileSupplier = sharedObjectFileSupplier;
  }

  @SuppressWarnings( "java:S106" ) // Need to print to System.out (console) for the CLI user
  public void build() throws IOException {
    File tempDir = Files.createTempDir();
    // The metastore zip contains only what was passed with --metaStoreLocation and --sharedObjectsLocation.
    File metaStoreLocation = getMetastoreLocation();
    File sharedObjectLocation = getSharedObjectsLocation();
    AppBuilderContext metaStoreContext = new AppBuilderContext();
    if ( metaStoreLocation != null ) {
      if ( !metaStoreLocation.isDirectory() ) {
        throw new IOException( BaseMessages.getString( PKG, ERROR_METASTORE_NOT_FOUND, metaStoreLocation.getAbsolutePath() ) );
      }
      System.out.println(
        BaseMessages.getString( PKG, INFO_INCLUDE_METASTORE_LOCATION, metaStoreLocation.getAbsolutePath() ) );
      metaStoreContext.setMetaStoreLocation( metaStoreLocation );
    }
    if ( sharedObjectLocation != null ) {
      if ( !sharedObjectLocation.isFile() ) {
        throw new IOException(
          BaseMessages.getString( PKG, ERROR_SHARED_OBJECTS_NOT_FOUND, sharedObjectLocation.getAbsolutePath() ) );
      }
      System.out.println(
        BaseMessages.getString( PKG, INFO_INCLUDE_SHARED_OBJECTS_LOCATION, sharedObjectLocation.getAbsolutePath() ) );
      metaStoreContext.setSharedObjectsLocation( sharedObjectLocation );
    }
    metaStoreContext.setAssemblyName( PDI_SPARK_METASTORE_ZIP );
    metaStoreContext.setOutputLocation( tempDir );
    metaStoreBuilder = new ZipBuilder( metaStoreContext );
    packedMetaStoreEntries = metaStoreBuilder.compressMetaStore();
    System.out.println( BaseMessages.getString( PKG, INFO_METASTORE_PACKED, PDI_SPARK_METASTORE_ZIP,
      packedMetaStoreEntries.size() ) );
    packedMetaStoreEntries.forEach( entry -> System.out.println( "  " + entry ) );

    AppBuilderContext executorContext = context.copy( PDI_SPARK_EXECUTOR_ZIP );
    executorContext.exclude( EXTRA_EXECUTOR_EXCLUSIONS );
    executorContext.setOutputLocation( tempDir );

    executorBuilder = new ZipBuilder( executorContext );
    executorBuilder.compress();

    driverBuilder = new ZipBuilder( context );
    File exeZip = new File( executorContext.getOutputFilePath() );
    File metaStoreZip = new File( metaStoreContext.getOutputFilePath() );

    driverBuilder.addExtraFile( exeZip, exeZip.getName() );
    driverBuilder.addExtraFile( metaStoreZip, metaStoreZip.getName() );

    // Add in new Daemon daemon.sh
    File daemonScript = new File( context.getPdiLocation(), SCRPT_DAEMON_SH );
    daemonScript.setExecutable( true, true );
    driverBuilder.addExtraFile( daemonScript, String.format( SCRPT_DAEMON_SH_PATH, daemonScript.getName() ) );

    driverBuilder.compress();
  }

  /** @return the metastore folder to include, or null to include none */
  protected File getMetastoreLocation() {
    return metastoreFileSupplier == null ? null : metastoreFileSupplier.get();
  }

  /** @return the shared objects file to include as .kettle/shared.xml, or null to include none */
  protected File getSharedObjectsLocation() {
    return sharedObjectFileSupplier == null ? null : sharedObjectFileSupplier.get();
  }

  /** @return the entries written to the metastore zip by the last {@link #build()} */
  public java.util.List<String> getPackedMetaStoreEntries() {
    return packedMetaStoreEntries;
  }
}
