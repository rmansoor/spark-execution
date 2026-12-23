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

package com.pentaho.di.engine.spark.impl.functions;

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.RowUtil;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBoolean;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.HashMap;
import java.util.Iterator;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class MappingFunctionTest {
  private StepMeta stepMeta = new StepMeta();
  @Mock private MetricsAccumulator metricsAccumulator;

  @Before
  public void before() throws Exception {
    TransMeta transMeta = mock( TransMeta.class );
    when( transMeta.getStepFields( any( StepMeta.class ) ) ).thenReturn( getRowMeta() );
    stepMeta.setName( "mappingStepMeta" );
    stepMeta.setParentTransMeta( transMeta );
  }

  @Test
  public void testMappingColumns() throws Exception {
    MappingFunction mappingFunction = new MappingFunction( null, stepMeta, metricsAccumulator, getMappings() );
    List<Row> testRows = getRows();

    Iterator<Row> kettleRowIter = mappingFunction.call( testRows.iterator() );
    Row kettleRow = kettleRowIter.next();

    List<String> cols = RowUtil.getColumnNames( kettleRow );

    assertEquals( "newField1", cols.get( 0 ) );
    assertEquals( "field2", cols.get( 1 ) );
    assertEquals( "newField3", cols.get( 2 ) );
    assertEquals( "field4", cols.get( 3 ) );
    assertEquals( "newField5", cols.get( 4 ) );
    verify( metricsAccumulator ).addRowIn();
    verify( metricsAccumulator ).addRowOut();
  }

  @Test
  public void testNullMappings() throws Exception {
    MappingFunction mappingFunction = new MappingFunction( null, stepMeta, metricsAccumulator, null );
    List<Row> testRows = getRows();

    Iterator<Row> kettleRowIter = mappingFunction.call( testRows.iterator() );
    Row kettleRow = kettleRowIter.next();

    List<String> cols = RowUtil.getColumnNames( kettleRow );

    assertEquals( "field1", cols.get( 0 ) );
    assertEquals( "field2", cols.get( 1 ) );
    assertEquals( "field3", cols.get( 2 ) );
    assertEquals( "field4", cols.get( 3 ) );
    assertEquals( "field5", cols.get( 4 ) );
    verify( metricsAccumulator ).addRowIn();
    verify( metricsAccumulator ).addRowOut();
  }

  private HashMap<String, String> getMappings() {
    HashMap<String, String> toRet = new HashMap<>();

    toRet.put( "field1", "newField1" );
    toRet.put( "field3", "newField3" );
    toRet.put( "field5", "newField5" );

    return toRet;
  }

  private List<Row> getRows() {
    RowMetaInterface rowMeta = getRowMeta();
    return ImmutableList.<Row>builder()
      .add( new KettleRow( rowMeta, new Object[] { "value1", 2, false, "value4", "value5" } ) )
      .add( new KettleRow( rowMeta, new Object[] { "value1", 2, false, "value4", "value5" } ) )
      .build();
  }

  private RowMetaInterface getRowMeta() {
    RowMetaInterface rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "field1" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "field2" ) );
    rowMeta.addValueMeta( new ValueMetaBoolean( "field3" ) );
    rowMeta.addValueMeta( new ValueMetaString( "field4" ) );
    rowMeta.addValueMeta( new ValueMetaString( "field5" ) );
    return rowMeta;
  }

}
