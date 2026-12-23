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
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

import java.util.ArrayList;
import java.util.List;

/**
 * The file list of a file input step, read from and written to the step's XML: a {@code <file>} element with
 * repeated {@code name}, {@code filemask}, {@code exclude_filemask}, {@code file_required} and
 * {@code include_subfolders} values. JSON input and Excel input use this layout. Working on the XML avoids depending
 * on the step classes, which live in plugins.
 */
public final class StepFileList {

  /** One configured entry: a file, or a folder with masks. */
  public static final class Entry {
    public final String name;
    public final String mask;
    public final String excludeMask;
    public final boolean required;
    public final boolean includeSubfolders;

    Entry( String name, String mask, String excludeMask, boolean required, boolean includeSubfolders ) {
      this.name = name;
      this.mask = mask;
      this.excludeMask = excludeMask;
      this.required = required;
      this.includeSubfolders = includeSubfolders;
    }
  }

  private StepFileList() {
  }

  static Node stepNode( StepMeta stepMeta ) {
    try {
      Document doc = XMLHandler.loadXMLString( stepMeta.getXML() );
      return XMLHandler.getSubNode( doc, "step" );
    } catch ( KettleException e ) {
      throw new SparkEngineException( "Cannot read the settings of " + stepMeta.getName(), e );
    }
  }

  /** @return the value of a top-level tag of the step's XML, or null */
  public static String tag( StepMeta stepMeta, String tag ) {
    return XMLHandler.getTagValue( stepNode( stepMeta ), tag );
  }

  /** @return the configured entries, in order */
  public static List<Entry> entries( StepMeta stepMeta ) {
    Node file = XMLHandler.getSubNode( stepNode( stepMeta ), "file" );
    List<Entry> entries = new ArrayList<>();
    if ( file == null ) {
      return entries;
    }
    int n = XMLHandler.countNodes( file, "name" );
    for ( int i = 0; i < n; i++ ) {
      entries.add( new Entry(
        XMLHandler.getNodeValue( XMLHandler.getSubNodeByNr( file, "name", i ) ),
        value( file, "filemask", i ),
        value( file, "exclude_filemask", i ),
        !"N".equalsIgnoreCase( value( file, "file_required", i ) ),
        "Y".equalsIgnoreCase( value( file, "include_subfolders", i ) ) ) );
    }
    return entries;
  }

  private static String value( Node file, String tag, int i ) {
    Node node = XMLHandler.getSubNodeByNr( file, tag, i );
    return node == null ? null : XMLHandler.getNodeValue( node );
  }

  /**
   * @return a copy of the step that reads exactly the given files (no masks, no subfolders), with the same parent
   *     transformation
   */
  public static StepMeta withFiles( StepMeta stepMeta, List<String> files ) {
    try {
      String xml = stepMeta.getXML();
      StringBuilder file = new StringBuilder( "<file>" );
      for ( String f : files ) {
        file.append( XMLHandler.addTagValue( "name", f, false ) )
          .append( "<filemask/><exclude_filemask/>" )
          .append( XMLHandler.addTagValue( "file_required", "Y", false ) )
          .append( XMLHandler.addTagValue( "include_subfolders", "N", false ) );
      }
      file.append( "</file>" );
      String rewritten = xml.replaceFirst( "(?s)<file>.*?</file>|<file\\s*/>",
        java.util.regex.Matcher.quoteReplacement( file.toString() ) );
      Node step = XMLHandler.getSubNode( XMLHandler.loadXMLString( rewritten ), "step" );
      TransMeta parent = stepMeta.getParentTransMeta();
      StepMeta copy = new StepMeta( step, parent == null ? new ArrayList<>() : parent.getDatabases(),
        (org.pentaho.metastore.api.IMetaStore) null );
      copy.setParentTransMeta( parent );
      return copy;
    } catch ( KettleException e ) {
      throw new SparkEngineException( "Cannot set the files of " + stepMeta.getName(), e );
    }
  }
}
