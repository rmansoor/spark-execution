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

package com.pentaho.di.engine.spark.plugintype;

import org.pentaho.di.core.Const;
import org.pentaho.di.core.annotations.EnginePlugin;
import org.pentaho.di.core.plugins.BasePluginType;
import org.pentaho.di.core.plugins.PluginAnnotationType;
import org.pentaho.di.core.plugins.PluginMainClassType;
import org.pentaho.di.core.plugins.PluginTypeInterface;
import org.pentaho.di.engine.api.Engine;

import java.lang.annotation.Annotation;
import java.util.Map;

/**
 * The `SparkEnginePluginType` class is a singleton implementation of the `PluginTypeInterface`.
 * It is responsible for managing and registering engine plugins annotated with `@EnginePlugin`.
 * This class extends the `BasePluginType` and implements the `PluginTypeInterface`.
 */
@PluginMainClassType( Engine.class )
@PluginAnnotationType( EnginePlugin.class )
public class SparkEnginePluginType extends BasePluginType implements PluginTypeInterface {
  private static SparkEnginePluginType sparkEnginePluginType;

  /**
   * Constructs a new instance of `SparkEnginePluginType`.
   * This private constructor enforces the Singleton pattern and initializes the plugin type
   * with the `EnginePlugin` annotation. It also populates folders to fetch annotation-based plugins.
   */
  private SparkEnginePluginType() {
    super( EnginePlugin.class, "ENGINE_PLUGIN", "Engine Plugin" );
    // We pass `null` to `populateFolders` because we are not fetching XML-based plugin registrations.
    // This method is used to initialize the folders for annotation-based plugin discovery.
    populateFolders( null );
  }

  /**
   * Returns the singleton instance of the `SparkEnginePluginType` class.
   *
   * @return the singleton instance of `SparkEnginePluginType`.
   */
  public static SparkEnginePluginType getInstance() {
    if ( sparkEnginePluginType == null ) {
      sparkEnginePluginType = new SparkEnginePluginType();
    }
    return sparkEnginePluginType;
  }

  @Override
  protected String getXmlPluginFile() {
    return Const.XML_FILE_KETTLE_ENGINES;
  }

  @Override
  protected String getMainTag() {
    return "engines";
  }

  @Override
  protected String getSubTag() {
    return "engine";
  }

  @Override
  protected String getPath() {
    return "./";
  }

  @Override
  protected boolean isReturn() {
    return true;
  }

  @Override
  protected void registerXmlPlugins() {
  }

  @Override
  protected String extractCategory( Annotation annotation ) {
    return null;
  }

  @Override
  protected String extractDesc( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).description();
  }

  @Override
  protected String extractID( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).id();
  }

  @Override
  protected String extractName( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).name();
  }

  @Override
  protected String extractImageFile( Annotation annotation ) {
    return null;
  }

  @Override
  protected boolean extractSeparateClassLoader( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).isSeparateClassLoaderNeeded();
  }

  @Override
  protected String extractI18nPackageName( Annotation annotation ) {
    return null;
  }

  @Override
  protected void addExtraClasses( Map<Class<?>, String> classMap, Class<?> clazz, Annotation annotation ) {
  }

  @Override
  protected String extractDocumentationUrl( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).documentationUrl();
  }

  @Override
  protected String extractCasesUrl( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).casesUrl();
  }

  @Override
  protected String extractForumUrl( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).forumUrl();
  }

  @Override
  protected String extractSuggestion( Annotation annotation ) {
    return null;
  }

  @Override
  protected String extractClassLoaderGroup( Annotation annotation ) {
    return ( (EnginePlugin) annotation ).classLoaderGroup();
  }
}

