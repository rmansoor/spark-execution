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

package com.crosswalkdata.di.trans.steps.lakehouse;

import org.pentaho.di.core.CheckResult;
import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.repository.ObjectId;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStepMeta;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.pentaho.metastore.api.IMetaStore;
import org.w3c.dom.Node;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Settings shared by the lakehouse steps: a fixed set of text settings, each stored under its own XML tag and
 * repository attribute. The Spark operations read the same tags from the step XML, so they do not need this class.
 * The steps run only on the Spark engine; on the Kettle engine {@link SparkOnlyStep} stops the transformation.
 */
public abstract class LakehouseStepMeta extends BaseStepMeta implements StepMetaInterface {

  protected static final Class<?> PKG = LakehouseStepMeta.class;

  private Map<String, String> settings = new LinkedHashMap<>();

  /** @return the tags of the text settings, in the order they are written */
  protected abstract String[] settingTags();

  /** @return the default value of a setting, or null */
  protected String defaultValue( String tag ) {
    return null;
  }

  public String get( String tag ) {
    return settings.get( tag );
  }

  public void set( String tag, String value ) {
    settings.put( tag, Const.isEmpty( value ) ? null : value );
  }

  public boolean isYes( String tag ) {
    return "Y".equalsIgnoreCase( get( tag ) );
  }

  /** @return the setting with variables resolved, or null when it is empty */
  public String resolved( String tag, VariableSpace space ) {
    String v = get( tag );
    return Const.isEmpty( v ) ? null : Const.NVL( space.environmentSubstitute( v ), null );
  }

  @Override
  public void setDefault() {
    settings.clear();
    for ( String tag : settingTags() ) {
      settings.put( tag, defaultValue( tag ) );
    }
  }

  @Override
  public Object clone() {
    LakehouseStepMeta copy = (LakehouseStepMeta) super.clone();
    copy.settings = new LinkedHashMap<>( settings );
    return copy;
  }

  // ---- XML ----

  /** @return extra XML after the settings (for example a field list) */
  protected String extraXML() {
    return "";
  }

  /** Reads what {@link #extraXML()} wrote. */
  protected void loadExtraXML( Node stepnode ) throws KettleXMLException {
  }

  @Override
  public String getXML() {
    StringBuilder x = new StringBuilder();
    for ( String tag : settingTags() ) {
      x.append( "    " ).append( XMLHandler.addTagValue( tag, get( tag ) ) );
    }
    return x.append( extraXML() ).toString();
  }

  @Override
  public void loadXML( Node stepnode, List<DatabaseMeta> databases, IMetaStore metaStore ) throws KettleXMLException {
    setDefault();
    for ( String tag : settingTags() ) {
      if ( XMLHandler.getSubNode( stepnode, tag ) != null ) {
        set( tag, XMLHandler.getTagValue( stepnode, tag ) );
      }
    }
    loadExtraXML( stepnode );
  }

  // ---- repository ----

  protected void saveExtraRep( Repository rep, ObjectId transId, ObjectId stepId ) throws KettleException {
  }

  protected void readExtraRep( Repository rep, ObjectId stepId ) throws KettleException {
  }

  @Override
  public void saveRep( Repository rep, IMetaStore metaStore, ObjectId transId, ObjectId stepId )
    throws KettleException {
    for ( String tag : settingTags() ) {
      rep.saveStepAttribute( transId, stepId, tag, get( tag ) );
    }
    saveExtraRep( rep, transId, stepId );
  }

  @Override
  public void readRep( Repository rep, IMetaStore metaStore, ObjectId stepId, List<DatabaseMeta> databases )
    throws KettleException {
    setDefault();
    for ( String tag : settingTags() ) {
      String v = rep.getStepAttributeString( stepId, tag );
      if ( v != null ) {
        set( tag, v );
      }
    }
    readExtraRep( rep, stepId );
  }

  // ---- checks and runtime ----

  /** Adds the step's own findings; called by {@link #check}. */
  protected abstract void checkSettings( List<CheckResultInterface> remarks, StepMeta stepMeta );

  @Override
  public void check( List<CheckResultInterface> remarks, TransMeta transMeta, StepMeta stepMeta, RowMetaInterface prev,
                     String[] input, String[] output, RowMetaInterface info, VariableSpace space, Repository repository,
                     IMetaStore metaStore ) {
    remarks.add( new CheckResult( CheckResultInterface.TYPE_RESULT_COMMENT,
      BaseMessages.getString( PKG, "Lakehouse.Check.SparkOnly" ), stepMeta ) );
    checkSettings( remarks, stepMeta );
  }

  protected static void error( List<CheckResultInterface> remarks, StepMeta stepMeta, String key ) {
    remarks.add( new CheckResult( CheckResultInterface.TYPE_RESULT_ERROR, BaseMessages.getString( PKG, key ),
      stepMeta ) );
  }

  @Override
  public StepInterface getStep( StepMeta stepMeta, StepDataInterface data, int copyNr, TransMeta transMeta,
                                Trans trans ) {
    return new SparkOnlyStep( stepMeta, data, copyNr, transMeta, trans );
  }

  @Override
  public StepDataInterface getStepData() {
    return new SparkOnlyStepData();
  }
}
