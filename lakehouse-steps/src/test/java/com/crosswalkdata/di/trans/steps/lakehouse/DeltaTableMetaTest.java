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

import org.junit.BeforeClass;
import org.junit.Test;
import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.dummytrans.DummyTransMeta;
import org.pentaho.di.trans.TransHopMeta;
import org.w3c.dom.Node;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class DeltaTableMetaTest {

  @BeforeClass
  public static void init() throws Exception {
    KettleEnvironment.init();
    PluginRegistry.addPluginType( StepPluginType.getInstance() );
    StepPluginType.getInstance().handlePluginAnnotation( DeltaTableInputMeta.class,
      DeltaTableInputMeta.class.getAnnotation( org.pentaho.di.core.annotations.Step.class ), new ArrayList<>(), true,
      null );
    StepPluginType.getInstance().handlePluginAnnotation( DeltaTableOutputMeta.class,
      DeltaTableOutputMeta.class.getAnnotation( org.pentaho.di.core.annotations.Step.class ), new ArrayList<>(), true,
      null );
  }

  static DeltaTableInputMeta inputMeta() {
    DeltaTableInputMeta meta = new DeltaTableInputMeta();
    meta.setDefault();
    meta.set( DeltaTableInputMeta.PATH, "${DATA}/orders" );
    meta.set( DeltaTableInputMeta.VERSION, "3" );
    meta.set( DeltaTableInputMeta.FILTER, "region = 'EU' AND amount > 0" );
    LakehouseField amount = new LakehouseField( "amount", null, "Number" );
    amount.setLength( 12 );
    amount.setPrecision( 2 );
    LakehouseField day = new LakehouseField( "day", "order_date", "Date" );
    day.setFormat( "yyyy-MM-dd" );
    meta.setFields( Arrays.asList( new LakehouseField( "id", null, "Integer" ), amount, day ) );
    return meta;
  }

  private static Node stepNode( String xml ) throws Exception {
    return XMLHandler.getSubNode( XMLHandler.loadXMLString( "<step>" + xml + "</step>" ), "step" );
  }

  @Test
  public void inputSettingsRoundTripThroughXml() throws Exception {
    DeltaTableInputMeta loaded = new DeltaTableInputMeta();
    loaded.loadXML( stepNode( inputMeta().getXML() ), null, (org.pentaho.metastore.api.IMetaStore) null );
    assertEquals( "${DATA}/orders", loaded.get( DeltaTableInputMeta.PATH ) );
    assertEquals( "3", loaded.get( DeltaTableInputMeta.VERSION ) );
    assertNull( loaded.get( DeltaTableInputMeta.TABLE ) );
    assertEquals( "region = 'EU' AND amount > 0", loaded.get( DeltaTableInputMeta.FILTER ) );
    assertEquals( 3, loaded.getFields().size() );
    LakehouseField day = loaded.getFields().get( 2 );
    assertEquals( "order_date", day.getColumn() );
    assertEquals( "Date", day.getType() );
    assertEquals( "yyyy-MM-dd", day.getFormat() );
    assertEquals( "amount", loaded.getFields().get( 1 ).getColumn() );
    assertEquals( 2, loaded.getFields().get( 1 ).getPrecision() );
    assertEquals( inputMeta().getXML(), loaded.getXML() );
  }

  @Test
  public void inputDeclaresItsFields() throws Exception {
    // the variant PDI 11 calls (TransMeta.getStepFields)
    RowMetaInterface row = new RowMeta();
    inputMeta().getFields( org.pentaho.di.core.bowl.DefaultBowl.getInstance(), row, "orders", null, null, null, null,
      null );
    RowMetaInterface old = new RowMeta();
    inputMeta().getFields( old, "orders", null, null, null, null, null );
    assertEquals( Arrays.asList( row.getFieldNames() ), Arrays.asList( old.getFieldNames() ) );
    assertEquals( Arrays.asList( "id", "amount", "day" ), Arrays.asList( row.getFieldNames() ) );
    assertEquals( ValueMetaInterface.TYPE_INTEGER, row.getValueMeta( 0 ).getType() );
    assertEquals( ValueMetaInterface.TYPE_DATE, row.getValueMeta( 2 ).getType() );
    assertEquals( "yyyy-MM-dd", row.getValueMeta( 2 ).getConversionMask() );
  }

  @Test
  public void cloneCopiesSettingsAndFields() {
    DeltaTableInputMeta meta = inputMeta();
    DeltaTableInputMeta copy = (DeltaTableInputMeta) meta.clone();
    copy.set( DeltaTableInputMeta.VERSION, "4" );
    copy.getFields().get( 0 ).setName( "changed" );
    assertEquals( "3", meta.get( DeltaTableInputMeta.VERSION ) );
    assertEquals( "id", meta.getFields().get( 0 ).getName() );
  }

  private static List<String> errors( LakehouseStepMeta meta ) {
    List<CheckResultInterface> remarks = new ArrayList<>();
    meta.check( remarks, new TransMeta(), new StepMeta( "s", meta ), null, null, null, null, null, null, null );
    return remarks.stream().filter( r -> r.getType() == CheckResultInterface.TYPE_RESULT_ERROR )
      .map( CheckResultInterface::getText ).collect( Collectors.toList() );
  }

  @Test
  public void inputChecks() {
    assertTrue( errors( inputMeta() ).isEmpty() );
    DeltaTableInputMeta both = inputMeta();
    both.set( DeltaTableInputMeta.TABLE, "main.sales.orders" );
    both.set( DeltaTableInputMeta.TIMESTAMP, "2026-12-01" );
    both.setFields( null );
    assertEquals( Arrays.asList( "Set either a table name or a path.",
      "Set either a version or a timestamp, not both.", "List the fields to read." ), errors( both ) );
  }

  @Test
  public void outputDefaultsAndChecks() throws Exception {
    DeltaTableOutputMeta meta = new DeltaTableOutputMeta();
    meta.setDefault();
    assertEquals( DeltaTableOutputMeta.MODE_APPEND, meta.get( DeltaTableOutputMeta.MODE ) );
    assertEquals( Arrays.asList( "Set either a table name or a path." ), errors( meta ) );
    meta.set( DeltaTableOutputMeta.TABLE, "main.sales.orders" );
    meta.set( DeltaTableOutputMeta.MODE, DeltaTableOutputMeta.MODE_REPLACE_WHERE );
    assertEquals( Arrays.asList( "The replace_where mode needs a condition." ), errors( meta ) );
    meta.set( DeltaTableOutputMeta.CONDITION, "day >= '2026-12-01'" );
    meta.set( DeltaTableOutputMeta.MERGE_SCHEMA, "Y" );
    meta.set( DeltaTableOutputMeta.PARTITION_COLUMNS, "day" );
    assertTrue( errors( meta ).isEmpty() );

    DeltaTableOutputMeta loaded = new DeltaTableOutputMeta();
    loaded.loadXML( stepNode( meta.getXML() ), null, (org.pentaho.metastore.api.IMetaStore) null );
    assertEquals( meta.getXML(), loaded.getXML() );
    assertTrue( loaded.isYes( DeltaTableOutputMeta.MERGE_SCHEMA ) );
  }

  @Test
  public void theKettleEngineRefusesTheSteps() throws Exception {
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "t" );
    StepMeta input = new StepMeta( DeltaTableInputMeta.STEP_ID, "orders", inputMeta() );
    StepMeta out = new StepMeta( "Dummy", "out", new DummyTransMeta() );
    transMeta.addStep( input );
    transMeta.addStep( out );
    transMeta.addTransHop( new TransHopMeta( input, out ) );
    Trans trans = new Trans( transMeta );
    try {
      trans.prepareExecution( null );
      assertFalse( "prepareExecution should fail", true );
    } catch ( org.pentaho.di.core.exception.KettleException e ) {
      // Kettle reports that a step failed to initialise; the step's own log line says why
      String log = org.pentaho.di.core.logging.KettleLogStore.getAppender()
        .getBuffer( trans.getLogChannelId(), false ).toString();
      assertTrue( log, log.contains(
        "orders runs only on the Spark engine. Run the transformation with a Spark run configuration." ) );
    }
  }
}
