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
import org.pentaho.di.core.Const;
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
    File metaStoreLocation = getMetastoreLocation();
    File sharedObjectLocation = getSharedObjectsLocation();
    AppBuilderContext metaStoreContext = new AppBuilderContext();
    if ( metaStoreLocation.exists() && metaStoreLocation.isDirectory() ) {
      System.out.println(
        BaseMessages.getString( PKG, INFO_INCLUDE_METASTORE_LOCATION, metaStoreLocation.getAbsolutePath() ) );
      metaStoreContext.setMetaStoreLocation( metaStoreLocation );
    }
    if ( sharedObjectLocation.exists() && sharedObjectLocation.isFile() ) {
      System.out.println(
        BaseMessages.getString( PKG, INFO_INCLUDE_SHARED_OBJECTS_LOCATION, sharedObjectLocation.getAbsolutePath() ) );
      metaStoreContext.setSharedObjectsLocation( sharedObjectLocation );
    }
    if ( metaStoreContext.getMetaStoreLocation() != null || metaStoreContext.getSharedObjectsLocation() != null ) {
      metaStoreContext.setAssemblyName( PDI_SPARK_METASTORE_ZIP );
      metaStoreContext.setOutputLocation( tempDir );
      metaStoreBuilder = new ZipBuilder( metaStoreContext );
      metaStoreBuilder.compressMetaStore();
    }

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

  /**
   * Provides the default metastore directory location in the user's home directory.
   *
   * This method returns a `Supplier<File>` that generates a `File` object pointing to
   * the default metastore directory. The directory is located at:
   * `<user_home>/.pentaho`.
   *
   * @return A `Supplier<File>` that supplies the default metastore directory location.
   */
  protected Supplier<File> getDefaultMetastoreUserHomeDirectory() {
    return () -> new File( Const.getUserHomeDirectory() + File.separator + ".pentaho" );
  }

  /**
   * Retrieves the location of the metastore directory.
   *
   * This method checks if the `metastoreFileSupplier` is null or if it provides a null value.
   * If either condition is true, it initializes the `metastoreFileSupplier` with the default
   * user home directory for the metastore. The default directory is typically located at:
   * `<user_home>/.pentaho`.
   *
   * @return A `File` object representing the metastore location.
   */
  protected File getMetastoreLocation() {
    if ( metastoreFileSupplier == null  || metastoreFileSupplier.get() == null ) {
      metastoreFileSupplier = getDefaultMetastoreUserHomeDirectory();
    }
    return metastoreFileSupplier.get();
  }
  /**
   * Retrieves the location of the shared.xml file.
   *
   * This method checks if the `sharedObjectFileSupplier` is null or if it provides a null value.
   * If either condition is true, it initializes the `sharedObjectFileSupplier` with the default
   * user home directory for the shared.xml. The default shared.xml is typically located at:
   * `<user_home>/.kettle`.
   *
   * @return A `File` object representing the sharedObjects location.
   */
  protected File getSharedObjectsLocation() {
    if ( sharedObjectFileSupplier == null  || sharedObjectFileSupplier.get() == null ) {
      sharedObjectFileSupplier = getDefaultSharedObjectsFile();
    }
    return sharedObjectFileSupplier.get();
  }

  /**
   * Provides the default shared.xml file location in the user's home directory.
   *
   * This method returns a `Supplier<File>` that generates a `File` object pointing to
   * the default shared.xml file. The file is located at:
   * `<user_home>/.kettle`.
   *
   * @return A `Supplier<File>` that supplies the default shared.xml file location.
   */
  protected Supplier<File> getDefaultSharedObjectsFile() {
    return () -> new File( Const.getUserHomeDirectory() + File.separator + ".kettle" + File.separator + "shared.xml" );
  }

}
