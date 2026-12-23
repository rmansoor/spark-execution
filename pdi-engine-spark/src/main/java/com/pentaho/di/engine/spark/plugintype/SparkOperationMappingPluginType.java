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

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.SparkOperationFactoryPluginRegistry;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.pentaho.di.core.exception.KettlePluginClassMapException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.plugins.BasePluginType;
import org.pentaho.di.core.plugins.JarFileAnnotationPlugin;
import org.pentaho.di.core.plugins.PluginAnnotationType;
import org.pentaho.di.core.plugins.PluginMainClassType;
import org.pentaho.di.core.plugins.PluginTypeInterface;
import org.pentaho.di.engine.api.Engine;
import org.pentaho.di.i18n.BaseMessages;

import java.lang.annotation.Annotation;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URLClassLoader;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The `SparkOperationMappingPluginType` class is a singleton implementation of the `PluginTypeInterface`.
 * It is responsible for managing and registering Spark Operations plugins annotated with `@SparkOperationMapping`.
 * This class extends the `BasePluginType` and implements the `PluginTypeInterface` and
 * `SparkOperationFactoryPluginRegistry`.
 */
@PluginMainClassType( Engine.class )
@PluginAnnotationType( SparkOperationMapping.class )
public class SparkOperationMappingPluginType extends BasePluginType
  implements PluginTypeInterface, SparkOperationFactoryPluginRegistry {

  private static SparkOperationMappingPluginType instance;

  private static final Class<?> PKG = SparkOperationMappingPluginType.class;
  //messages
  private static final String CLASS_LOAD_ERROR = "SparkOperationMappingPluginType.GenericClassLoadError";
  private static final String NO_SUCH_METHOD = "SparkOperationMappingPluginType.NoSuchMethod";

  private Map<String, Class<?>> stepIdToClassMap;

  private static final LogChannelInterface LOG = new LogChannel( SparkOperationMappingPluginType.class );

  private SparkOperationMappingPluginType() {
    super( SparkOperationMapping.class, "SPARK_OPERATION_MAPPING", "Spark Operation Mapping" );
    populateFolders( null );
  }

  public static synchronized SparkOperationMappingPluginType getInstance() {
    if ( instance == null ) {
      instance = new SparkOperationMappingPluginType();
    }
    return instance;
  }

  /**
   * Constructs a map with stepId as Key and the class mapping for each operation class that are
   * having the annotation {@link SparkOperationMapping}. Return the map if already instantiated.
   */
  public synchronized Map<String, Class<?>> getAnnotatedOperationsMap() {
    if ( this.stepIdToClassMap == null ) {
      this.stepIdToClassMap =
        getAnnotatedOperationsMap( findAnnotatedClassFiles( SparkOperationMapping.class.getName() ) );
    }
    return this.stepIdToClassMap;
  }

  /**
   * Constructs a map with stepId as Key and the class mapping for each operation class that are
   * having the annotation {@link SparkOperationMapping}.
   */
  protected synchronized Map<String, Class<?>> getAnnotatedOperationsMap( List<JarFileAnnotationPlugin> jars ) {
    LOG.logMinimal( "entered in getAnnotatedOperationsMap()" );
    Map<String, Class<?>> stepIdToClassMap = new HashMap<>();
    if ( jars != null && !jars.isEmpty() ) {
      LOG.logDebug( "Looking at jarFileAnnotationPlugin for SparkOperationMapping.class" );
      jars.forEach( jarFileAnnotationPlugin -> {
        URLClassLoader urlClassLoader =
          createUrlClassLoader( jarFileAnnotationPlugin.getJarFile(), getClass().getClassLoader() );

        try {
          Class<?> clazz = urlClassLoader.loadClass( jarFileAnnotationPlugin.getClassName() );
          String[] stepIds;
          SparkOperationMapping annotation = clazz.getAnnotation( SparkOperationMapping.class );
          stepIds = annotation.stepIds();
          Arrays.stream( stepIds ).forEach( stepId -> {
            LOG.logDebug( "Found SparkOperationMapping for stepId: " + stepId + " in class: " + clazz.getName() );
            stepIdToClassMap.put( stepId, clazz );
          } );
        } catch ( Throwable e ) {
          LOG.logError( BaseMessages.getString( PKG, CLASS_LOAD_ERROR ) + jarFileAnnotationPlugin.getClassName(), e );
        }
      } );
    }
    return stepIdToClassMap;
  }

  /**
   * Returns the {@link SparkOperationFactory} for a given stepId.
   *
   * @param stepId the stepId for which the operation factory method is requested from the Spark Operation class
   *               the map is picked from the {@link #getAnnotatedOperationsMap()} method.
   * @return SparkOperationFactory for the given stepId, or null if no such factory exists.
   * @throws KettlePluginException if there is an error invoking/finding the factory method
   */
  @Override
  public SparkOperationFactory getOperationFactoryByStepId( String stepId ) throws KettlePluginException {
    return getOperationFactoryByStepId( getAnnotatedOperationsMap(), stepId );
  }

  /**
   * Returns the {@link SparkOperationFactory} for a given stepId.
   *
   * @param stepIdToClassMap A map containing the mapping of SparkOperation class corresponding to stepId
   * @param stepId           the stepId for which the operation factory method is requested from the Spark Operation
   *                         class
   * @return SparkOperationFactory for the given stepId, or null if no such factory exists.
   * @throws KettlePluginException if there is an error invoking/finding the factory method
   */
  protected SparkOperationFactory getOperationFactoryByStepId( Map<String, Class<?>> stepIdToClassMap, String stepId )
    throws KettlePluginException {
    Class<?> clazz = stepIdToClassMap.get( stepId );
    if ( clazz != null ) {
      try {
        SparkOperationMapping annotation = clazz.getAnnotation( SparkOperationMapping.class );
        if ( annotation == null ) {
          LOG.logError( "Class " + clazz.getName() + " is not annotated with SparkOperationMapping." );
          return null;
        }
        Method factoryMethod = clazz.getMethod( annotation.factoryMethod() );
        return (SparkOperationFactory) factoryMethod.invoke( null );
      } catch ( NoSuchMethodException | IllegalAccessException | InvocationTargetException e ) {
        LOG.logError( BaseMessages.getString( PKG, NO_SUCH_METHOD ) + clazz.getName(), e );
        throw new KettlePluginClassMapException( e );
      }
    }
    return null;
  }

  @Override protected void registerXmlPlugins() throws KettlePluginException {

  }

  @Override protected String extractID( Annotation annotation ) {
    return null;
  }

  @Override protected String extractName( Annotation annotation ) {
    return null;
  }

  @Override protected String extractDesc( Annotation annotation ) {
    return null;
  }

  @Override protected String extractCategory( Annotation annotation ) {
    return null;
  }

  @Override protected String extractImageFile( Annotation annotation ) {
    return null;
  }

  @Override protected boolean extractSeparateClassLoader( Annotation annotation ) {
    return false;
  }

  @Override protected String extractI18nPackageName( Annotation annotation ) {
    return null;
  }

  @Override protected String extractDocumentationUrl( Annotation annotation ) {
    return null;
  }

  @Override protected String extractSuggestion( Annotation annotation ) {
    return null;
  }

  @Override protected String extractCasesUrl( Annotation annotation ) {
    return null;
  }

  @Override protected String extractForumUrl( Annotation annotation ) {
    return null;
  }

  @Override protected void addExtraClasses( Map<Class<?>, String> classMap, Class<?> clazz, Annotation annotation ) {

  }
}
