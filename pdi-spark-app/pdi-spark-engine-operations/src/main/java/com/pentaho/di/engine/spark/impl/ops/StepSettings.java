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

package com.pentaho.di.engine.spark.impl.ops;

import com.pentaho.di.engine.spark.api.SparkEngineException;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.trans.step.StepMeta;
import org.w3c.dom.Node;

import java.util.ArrayList;
import java.util.List;

/**
 * Reads a step's settings from its XML. The lakehouse steps live in their own plugin (another class loader on the
 * driver), so their operations read the settings by tag instead of using the step's meta class.
 */
final class StepSettings {
  private final StepMeta stepMeta;
  private final Node step;

  StepSettings( StepMeta stepMeta ) {
    this.stepMeta = stepMeta;
    try {
      this.step = XMLHandler.getSubNode( XMLHandler.loadXMLString( stepMeta.getXML() ), "step" );
    } catch ( KettleException e ) {
      throw new SparkEngineException( "Cannot read the settings of " + stepMeta.getName(), e );
    }
  }

  /** @return the setting with variables resolved, or null when it is empty */
  String get( String tag ) {
    String v = XMLHandler.getTagValue( step, tag );
    if ( Const.isEmpty( v ) ) {
      return null;
    }
    v = stepMeta.getParentTransMeta().environmentSubstitute( v );
    return Const.isEmpty( v ) ? null : v.trim();
  }

  boolean isYes( String tag ) {
    return "Y".equalsIgnoreCase( get( tag ) );
  }

  /** @return the value of {@code tag} in every {@code <field>} of {@code <fields>}, null where it is empty */
  List<String> fieldValues( String tag ) {
    return values( "fields", "field", tag, false );
  }

  /** @return the reader or writer options (name, value) with variables resolved; options without a name are skipped */
  List<String[]> options() {
    List<String> names = values( "options", "option", "name", true );
    List<String> values = values( "options", "option", "value", true );
    List<String[]> options = new ArrayList<>();
    for ( int i = 0; i < names.size(); i++ ) {
      if ( names.get( i ) != null ) {
        options.add( new String[] { names.get( i ), Const.NVL( values.get( i ), "" ) } );
      }
    }
    return options;
  }

  /** @return every {@code <tag>} directly under {@code <listTag>}, with variables resolved, empty ones skipped */
  List<String> children( String listTag, String tag ) {
    List<String> values = new ArrayList<>();
    Node list = XMLHandler.getSubNode( step, listTag );
    int n = XMLHandler.countNodes( list, tag );
    for ( int i = 0; i < n; i++ ) {
      String v = XMLHandler.getNodeValue( XMLHandler.getSubNodeByNr( list, tag, i, false ) );
      v = Const.isEmpty( v ) ? null : stepMeta.getParentTransMeta().environmentSubstitute( v ).trim();
      if ( !Const.isEmpty( v ) ) {
        values.add( v );
      }
    }
    return values;
  }

  private List<String> values( String listTag, String itemTag, String tag, boolean substitute ) {
    List<String> values = new ArrayList<>();
    Node list = XMLHandler.getSubNode( step, listTag );
    int n = XMLHandler.countNodes( list, itemTag );
    for ( int i = 0; i < n; i++ ) {
      // without XMLHandler's node cache: with it, this read returned empty field names in DeltaTableSparkOperationTest
      String v = XMLHandler.getTagValue( XMLHandler.getSubNodeByNr( list, itemTag, i, false ), tag );
      if ( substitute && !Const.isEmpty( v ) ) {
        v = stepMeta.getParentTransMeta().environmentSubstitute( v );
      }
      values.add( Const.isEmpty( v ) ? null : v );
    }
    return values;
  }

  /** @return the comma-separated setting as a list, empty when it is not set */
  List<String> list( String tag ) {
    List<String> values = new ArrayList<>();
    String v = get( tag );
    if ( v != null ) {
      for ( String s : v.split( "," ) ) {
        if ( !s.trim().isEmpty() ) {
          values.add( s.trim() );
        }
      }
    }
    return values;
  }

  SparkEngineException error( String message ) {
    return new SparkEngineException( stepMeta.getName() + ": " + message );
  }
}
