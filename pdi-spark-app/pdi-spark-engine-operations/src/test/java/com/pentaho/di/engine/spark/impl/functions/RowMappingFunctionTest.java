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
import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.RowUtil;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBoolean;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class RowMappingFunctionTest {

  private StepMeta stepMeta = new StepMeta();
  private RowMetaInterface stepRowMeta;
  @Mock private MetricsAccumulator metricsAccumulator;

  @Before
  public void before() throws Exception {
    TransMeta transMeta = mock( TransMeta.class );
    stepMeta.setName( "myStepMeta" );
    stepMeta.setParentTransMeta( transMeta );
    stepRowMeta = getRowMeta();
    List<ValueMetaInterface> stepValueMeta = new ArrayList<>( stepRowMeta.getValueMetaList() );
    Collections.reverse( stepValueMeta );
    stepRowMeta.setValueMetaList( stepValueMeta );
    when( transMeta.getStepFields( stepMeta ) ).thenReturn( stepRowMeta );
  }

  @Test
  public void testApply() throws Exception {
    RowMappingFunction function = new RowMappingFunction( null, stepMeta, metricsAccumulator );
    List<Row> testRows = getRows();

    Iterator<Row> kettleRowIter = function.call( testRows.iterator() );
    Row kettleRow = kettleRowIter.next();
    assertEquals( stepRowMeta.size(), RowUtil.getObjects( kettleRow ).length );
    assertEquals( RowUtil.getObjects( testRows.get( 0 ) )[ 2 ], RowUtil.getObjects( kettleRow )[ 0 ] );
    assertEquals( RowUtil.getObjects( testRows.get( 0 ) )[ 1 ], RowUtil.getObjects( kettleRow )[ 1 ] );
    assertEquals( RowUtil.getObjects( testRows.get( 0 ) )[ 0 ], RowUtil.getObjects( kettleRow )[ 2 ] );
    verify( metricsAccumulator ).addRowIn();
    verify( metricsAccumulator ).addRowOut();
  }

  @Test
  public void testCachingStructType() {
    RowMappingFunction function = new RowMappingFunction( null, stepMeta, metricsAccumulator );
    List<Row> testRows = getRows();

    assertNull( function.schema );
    function.call( testRows.iterator() );
    StructType structType = function.schema;
    assertNotNull( structType );

    function.call( testRows.iterator() );
    assertSame( structType, function.schema );
  }

  @Test
  public void testApplyColumnNotFound() {
    stepRowMeta.addValueMeta( new ValueMetaString( "notthere" ) );
    RowMappingFunction function = new RowMappingFunction( null, stepMeta, metricsAccumulator );
    List<Row> testRows = getRows();

    Iterator<Row> kettleRowIter = function.call( testRows.iterator() );
    try {
      kettleRowIter.next();
      fail( "No column should exist for notthere" );
    } catch ( SparkMapFunctionException e ) {
      //Pass
      assertTrue( e.getCause() instanceof NoSuchElementException );
    }
  }

  private List<Row> getRows() {
    RowMetaInterface rowMeta = getRowMeta();

    return ImmutableList.<Row>builder()

      .add( new KettleRow( rowMeta, new Object[] { "john", "doe", 123L } ) )
      .add( new KettleRow( rowMeta, new Object[] { "foo", "bar", 321L } ) )
      .build();
  }

  private RowMetaInterface getRowMeta() {
    RowMetaInterface rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( "stringField" ) );
    rowMeta.addValueMeta( new ValueMetaInteger( "stringField2" ) );
    rowMeta.addValueMeta( new ValueMetaBoolean( "intField" ) );
    return rowMeta;
  }
}
