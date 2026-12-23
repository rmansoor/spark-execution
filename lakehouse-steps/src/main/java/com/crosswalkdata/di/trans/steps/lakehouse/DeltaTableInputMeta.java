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

import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.annotations.Step;
import org.pentaho.di.core.bowl.Bowl;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.repository.ObjectId;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.metastore.api.IMetaStore;
import org.w3c.dom.Node;

import java.util.ArrayList;
import java.util.List;

/**
 * Delta Table Input: reads a Delta table by name (catalog.schema.table) or by path, optionally at an older version or
 * timestamp, with an optional filter. The fields list fixes the output row; the columns are selected and cast to the
 * field types, so Spark reads only those columns and pushes the filter down to the Delta scan.
 */
@Step(
  id = DeltaTableInputMeta.STEP_ID,
  name = "DeltaTableInput.Name",
  description = "DeltaTableInput.Description",
  image = "com/crosswalkdata/di/trans/steps/lakehouse/delta-input.svg",
  categoryDescription = "Lakehouse",
  i18nPackageName = "com.crosswalkdata.di.trans.steps.lakehouse" )
public class DeltaTableInputMeta extends LakehouseStepMeta {

  public static final String STEP_ID = "DeltaTableInput";
  public static final String TABLE = "table";
  public static final String PATH = "path";
  public static final String VERSION = "version";
  public static final String TIMESTAMP = "timestamp";
  public static final String FILTER = "filter";
  private static final String[] TAGS = { TABLE, PATH, VERSION, TIMESTAMP, FILTER };

  private List<LakehouseField> fields = new ArrayList<>();

  @Override
  protected String[] settingTags() {
    return TAGS;
  }

  @Override
  public void setDefault() {
    super.setDefault();
    fields = new ArrayList<>();
  }

  public List<LakehouseField> getFields() {
    return fields;
  }

  public void setFields( List<LakehouseField> fields ) {
    this.fields = fields == null ? new ArrayList<>() : new ArrayList<>( fields );
  }

  @Override
  public Object clone() {
    DeltaTableInputMeta copy = (DeltaTableInputMeta) super.clone();
    copy.fields = new ArrayList<>();
    fields.forEach( f -> copy.fields.add( f.clone() ) );
    return copy;
  }

  // PDI 11 calls the Bowl variant; older callers use the other one. Both describe the same row.
  @Override
  public void getFields( Bowl bowl, RowMetaInterface row, String origin, RowMetaInterface[] info, StepMeta nextStep,
                         VariableSpace space, Repository repository, IMetaStore metaStore )
    throws KettleStepException {
    outputFields( row, origin );
  }

  @Override
  public void getFields( RowMetaInterface row, String origin, RowMetaInterface[] info, StepMeta nextStep,
                         VariableSpace space, Repository repository, IMetaStore metaStore )
    throws KettleStepException {
    outputFields( row, origin );
  }

  private void outputFields( RowMetaInterface row, String origin ) throws KettleStepException {
    row.clear();
    for ( LakehouseField f : fields ) {
      try {
        row.addValueMeta( f.toValueMeta( origin ) );
      } catch ( KettlePluginException e ) {
        throw new KettleStepException( "Delta Table Input: unknown type " + f.getType() + " of field " + f.getName(),
          e );
      }
    }
  }

  @Override
  protected String extraXML() {
    StringBuilder x = new StringBuilder( "    <fields>" ).append( Const.CR );
    for ( LakehouseField f : fields ) {
      x.append( "      <field>" )
        .append( XMLHandler.addTagValue( "name", f.getName(), false ) )
        .append( XMLHandler.addTagValue( "column", f.getColumnSetting(), false ) )
        .append( XMLHandler.addTagValue( "type", f.getType(), false ) )
        .append( XMLHandler.addTagValue( "length", f.getLength(), false ) )
        .append( XMLHandler.addTagValue( "precision", f.getPrecision(), false ) )
        .append( XMLHandler.addTagValue( "format", f.getFormat(), false ) )
        .append( "</field>" ).append( Const.CR );
    }
    return x.append( "    </fields>" ).append( Const.CR ).toString();
  }

  @Override
  protected void loadExtraXML( Node stepnode ) throws KettleXMLException {
    fields = new ArrayList<>();
    Node fieldsNode = XMLHandler.getSubNode( stepnode, "fields" );
    int n = XMLHandler.countNodes( fieldsNode, "field" );
    for ( int i = 0; i < n; i++ ) {
      Node fn = XMLHandler.getSubNodeByNr( fieldsNode, "field", i );
      LakehouseField f = new LakehouseField( XMLHandler.getTagValue( fn, "name" ),
        XMLHandler.getTagValue( fn, "column" ), XMLHandler.getTagValue( fn, "type" ) );
      f.setType( XMLHandler.getTagValue( fn, "type" ) );
      f.setLength( Const.toInt( XMLHandler.getTagValue( fn, "length" ), -1 ) );
      f.setPrecision( Const.toInt( XMLHandler.getTagValue( fn, "precision" ), -1 ) );
      f.setFormat( XMLHandler.getTagValue( fn, "format" ) );
      fields.add( f );
    }
  }

  @Override
  protected void saveExtraRep( Repository rep, ObjectId transId, ObjectId stepId ) throws KettleException {
    for ( int i = 0; i < fields.size(); i++ ) {
      LakehouseField f = fields.get( i );
      rep.saveStepAttribute( transId, stepId, i, "field_name", f.getName() );
      rep.saveStepAttribute( transId, stepId, i, "field_column", f.getColumnSetting() );
      rep.saveStepAttribute( transId, stepId, i, "field_type", f.getType() );
      rep.saveStepAttribute( transId, stepId, i, "field_length", f.getLength() );
      rep.saveStepAttribute( transId, stepId, i, "field_precision", f.getPrecision() );
      rep.saveStepAttribute( transId, stepId, i, "field_format", f.getFormat() );
    }
  }

  @Override
  protected void readExtraRep( Repository rep, ObjectId stepId ) throws KettleException {
    fields = new ArrayList<>();
    int n = rep.countNrStepAttributes( stepId, "field_name" );
    for ( int i = 0; i < n; i++ ) {
      LakehouseField f = new LakehouseField( rep.getStepAttributeString( stepId, i, "field_name" ),
        rep.getStepAttributeString( stepId, i, "field_column" ), null );
      f.setType( rep.getStepAttributeString( stepId, i, "field_type" ) );
      f.setLength( (int) rep.getStepAttributeInteger( stepId, i, "field_length" ) );
      f.setPrecision( (int) rep.getStepAttributeInteger( stepId, i, "field_precision" ) );
      f.setFormat( rep.getStepAttributeString( stepId, i, "field_format" ) );
      fields.add( f );
    }
  }

  @Override
  protected void checkSettings( List<CheckResultInterface> remarks, StepMeta stepMeta ) {
    if ( Const.isEmpty( get( TABLE ) ) == Const.isEmpty( get( PATH ) ) ) {
      error( remarks, stepMeta, "DeltaTableInput.Check.TableOrPath" );
    }
    if ( !Const.isEmpty( get( VERSION ) ) && !Const.isEmpty( get( TIMESTAMP ) ) ) {
      error( remarks, stepMeta, "DeltaTableInput.Check.VersionOrTimestamp" );
    }
    if ( fields.isEmpty() ) {
      error( remarks, stepMeta, "DeltaTableInput.Check.NoFields" );
    }
  }
}
