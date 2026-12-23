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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.pentaho.di.i18n.BaseMessages;

import java.io.File;
import java.util.Set;

/**
 * Created by rfellows on 3/30/17.
 */
public class AppBuilderContext {
  //messages
  public static final String ERROR_PDI_LOCATION_NULL = "ERROR.PDI_Location_must_not_be_null";
  public static final String ERROR_PDI_LOCATION_INVALID = "ERROR.PDI_Location_Invalid";
  public static final String ERROR_OUTPUT_LOCATION_NULL = "ERROR.Output_Location_must_not_be_null";
  public static final String ERROR_OUTPUT_LOCATION_INVALID = "ERROR.Output_Location_Invalid";
  public static final String ERROR_OUTPUT_LOCATION_NOT_SET = "ERROR.Output_Location_not_set";
  public static final String PLUGIN_GLOB_PATTERN = "**/data-integration/plugins/";
  public static final String DEFAULT_ASSEMBLY_NAME = "pdi-spark-driver.zip";
  public static final String DUMMY_TXT = "dummy.txt";
  public static final String DATA_INTEGRATION = "data-integration";
  static final String[] DEFAULT_GLOB_EXCLUSIONS = {
    "**/*.png", "**/*.svg", "**/*.ico",
    // Adding specific HTML exclusions to avoid spark-ui HTML exclusion
    "**/data-integration/docs/**/*.html",
    "**/data-integration/plugins/**/*.html",
    "**/*.sh", "**/*.bat", "**/*.app", "**/spoon.command",
    "**/README", "**/README.txt",
    "**/data-integration/.patch_archive",
    "**/data-integration/ui",
    "**/data-integration/docs",
    "**/data-integration/logs",
    "**/data-integration/samples",
    "**/data-integration/launcher",
    "**/data-integration/pwd",
    "**/data-integration/simple-jndi",
    "**/data-integration/Data Service JDBC Driver",
    "**/data-integration/drivers",
    "**/data-integration/*.zip",
    "**/data-integration/**/*shim*.kar",
    "**/data-integration/plugins/pentaho-big-data-plugin/pentaho-mapreduce-libraries.zip",
    // BACKLOG-23355 - Removing netty JARs, already included with Apache Spark (and assuming vendor versions as well)
    "**/pentaho-cassandra-plugin/lib/netty-*.jar"
  };
  static final String[] DEFAULT_PLUGIN_EXCLUSIONS = {
    "pdi-ee-plugin",
    "pdi-hana-plugin",
    "spoon"
  };
  private static final Class<?> PKG = CommandLineHandler.class;
  private File pdiLocation;
  private File metaStoreLocation;
  private File sharedObjectsLocation;
  private Set<String> exclusions = Sets.newHashSet();
  private File outputLocation;
  private Set<String> pluginExclusions = Sets.newHashSet();
  private String assemblyName = DEFAULT_ASSEMBLY_NAME;

  public AppBuilderContext() {
    exclude( DEFAULT_GLOB_EXCLUSIONS );
    excludePlugin( DEFAULT_PLUGIN_EXCLUSIONS );
    // current directory as default
    File f = new File( DUMMY_TXT );
    setOutputLocation( f.getAbsoluteFile().getParentFile() );
    setPdiLocation( f.getAbsoluteFile().getParentFile() );
  }

  public String getAssemblyName() {
    return assemblyName;
  }

  public void setAssemblyName( String assemblyName ) {
    this.assemblyName = assemblyName;
  }

  public File getPdiLocation() {
    return pdiLocation;
  }

  public void setPdiLocation( File pdiLocation ) {
    this.pdiLocation = pdiLocation;
  }

  public File getMetaStoreLocation() {
    return metaStoreLocation;
  }

  public void setMetaStoreLocation( File metaStoreLocation ) {
    this.metaStoreLocation = metaStoreLocation;
  }

  public File getSharedObjectsLocation() {
    return sharedObjectsLocation;
  }

  public void setSharedObjectsLocation( File sharedObjectsLocation ) {
    this.sharedObjectsLocation = sharedObjectsLocation;
  }

  public boolean isValid() {
    try {
      validate();
      return true;
    } catch ( IllegalStateException e ) {
      return false;
    }
  }

  public void validate() throws IllegalStateException {
    if ( pdiLocation == null ) {
      throw new IllegalStateException( BaseMessages.getString( PKG, ERROR_PDI_LOCATION_NULL ) );
    } else if ( !pdiLocation.exists()
      || !pdiLocation.isDirectory()
      || !pdiLocation.getName().equals( DATA_INTEGRATION ) ) {

      throw new IllegalStateException(
        BaseMessages.getString( PKG, ERROR_PDI_LOCATION_INVALID, pdiLocation.getAbsolutePath() ) );
    }

    if ( outputLocation == null ) {
      throw new IllegalStateException( BaseMessages.getString( PKG, ERROR_OUTPUT_LOCATION_NULL ) );
    } else if ( !outputLocation.exists()
      || !outputLocation.isDirectory() ) {

      throw new IllegalStateException(
        BaseMessages.getString( PKG, ERROR_OUTPUT_LOCATION_INVALID, outputLocation.getAbsolutePath() ) );
    }

  }

  public Set<String> getExclusions() {
    return ImmutableSet.copyOf( exclusions );
  }

  public void exclude( String exclusionPattern ) {
    exclusions.add( exclusionPattern );
  }

  public void exclude( String... exclusionPattern ) {
    exclusions.addAll( Sets.newHashSet( exclusionPattern ) );
  }

  public Set<String> getPluginExclusions() {
    return ImmutableSet.copyOf( pluginExclusions );
  }

  public void excludePlugin( String pluginFolderName ) {
    pluginExclusions.add( pluginFolderName );
  }

  public void excludePlugin( String... pluginFolderName ) {
    pluginExclusions.addAll( Sets.newHashSet( pluginFolderName ) );
  }


  public File getOutputLocation() {
    return outputLocation;
  }

  public void setOutputLocation( File outputLocation ) {
    this.outputLocation = outputLocation;
  }

  public String getOutputFilePath() {
    if ( getOutputLocation() == null ) {
      throw new IllegalStateException( BaseMessages.getString( PKG, ERROR_OUTPUT_LOCATION_NOT_SET ) );
    }
    File f = new File( getOutputLocation(), getAssemblyName() );
    return f.getAbsolutePath();
  }

  public AppBuilderContext copy( String newAssemblyName ) {
    AppBuilderContext copy = new AppBuilderContext();
    copy.setPdiLocation( getPdiLocation() );
    copy.setOutputLocation( getOutputLocation() );
    copy.exclusions = Sets.newHashSet( exclusions );
    copy.pluginExclusions = Sets.newHashSet( pluginExclusions );
    copy.setAssemblyName( newAssemblyName );
    return copy;
  }

}
