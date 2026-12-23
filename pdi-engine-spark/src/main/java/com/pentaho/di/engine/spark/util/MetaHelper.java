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

package com.pentaho.di.engine.spark.util;

import com.google.common.collect.Maps;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettleMissingPluginsException;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

import java.lang.reflect.Field;
import java.text.MessageFormat;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

public class MetaHelper {

  private MetaHelper() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Returns the metadata of the transformation. If you want to initialize the metadata with variables/parameters
   * set by the user you must pass in the environment map. If no environment variables/parameters are passed to the
   * method then returned metadata will contain only system variables
   *
   * @param transformation transformation object
   * @param environment    environment variables/parameters to be added to the transformation meta data
   * @return transformation metadata
   */
  public static TransMeta getTransMeta( Transformation transformation, Map<String, Object> environment ) {
    String transMetaXml = (String) transformation.getConfig().get( TransMetaConverter.TRANS_META_CONF_KEY );

    try {
      TransMeta transMeta = new TransMeta( getNode( transMetaXml, "transformation" ), null );
      if ( environment != null ) {
        // Set environment
        Maps.transformValues( environment, String::valueOf )
          .forEach( ( key, value ) -> transMeta.setVariable( key, Const.NVL( value, "" ) ) );
      }
      return transMeta;
    } catch ( KettleXMLException | KettleMissingPluginsException e ) {
      throw new SparkEngineException( e );
    }
  }

  public static Node getNode( String xml, String id ) {
    Document doc;
    try {
      doc = XMLHandler.loadXMLString( xml );
      return XMLHandler.getSubNode( doc, id );
    } catch ( KettleXMLException e ) {
      throw new SparkEngineException( e );
    }
  }

  public static StepMeta getStepMeta( String id, TransMeta transMeta ) {
    return transMeta.getSteps().stream()
      .filter( stepMeta -> stepMeta.getName().equals( id ) )
      .findFirst()
      .orElseThrow( () -> new RuntimeException( "Couldn't find corresponding input step " + id ) );
  }

  public static RowMetaInterface getRowMeta( TransMeta transMeta, String stepName ) {
    try {
      return transMeta.getStepFields( stepName );
    } catch ( KettleStepException e ) {
      throw new SparkEngineException( e );
    }
  }

  public static RowMetaInterface getRowMeta( StepMeta stepMeta ) {
    try {
      return stepMeta.getParentTransMeta().getStepFields( stepMeta );
    } catch ( KettleStepException e ) {
      throw new SparkEngineException( "Failed to get step fields for " + stepMeta.getName() );
    }
  }


  public static RowMetaInterface getPrevStepFields( TransMeta transMeta, String stepName ) {
    try {
      return transMeta.getPrevStepFields( stepName );
    } catch ( KettleStepException e ) {
      throw new SparkEngineException( e );
    }
  }

  public static <T extends StepMetaInterface> T getTypedStepMeta( StepMeta stepMeta, Class<T> clazz ) {
    return Optional.ofNullable( stepMeta )
      .map( StepMeta::getStepMetaInterface )
      .filter( clazz::isInstance )
      .map( clazz::cast )
      .orElseThrow( () -> new IllegalArgumentException( MessageFormat.format(
        "Couldn''t find corresponding input step {0} [{1}]",
        stepMeta.getName(),
        stepMeta.getTypeId()
      ) ) );
  }

  /**
   * Retrieves step meta properties via reflection.  Use with caution. DO NOT use call
   * the public methods on the meta interface object instead using reflection
   */
  @Deprecated
  @SuppressWarnings( "unchecked" )
  public static <T> T getFromMeta( StepMetaInterface meta, String metaInjectPropName ) {
    return (T) Stream.concat( Arrays.stream(
        meta.getClass().getDeclaredFields() ), Arrays.stream( meta.getClass().getSuperclass().getDeclaredFields() ) )
      .filter( field -> metaInjectPropName.equals( field.getName() ) )
      .map( field -> fieldVal( meta, field ) )
      .filter( Objects::nonNull )
      .findFirst()
      .orElse( null );
  }

  @SuppressWarnings( "unchecked" )
  private static <T> T fieldVal( Object o, Field field ) {
    try {
      field.setAccessible( true );
      return (T) field.get( o );
    } catch ( IllegalAccessException e ) {
      throw new SparkEngineException( e );
    }
  }


}
