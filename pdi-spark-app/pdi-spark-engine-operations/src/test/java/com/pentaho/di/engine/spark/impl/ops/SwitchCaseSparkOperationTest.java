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

import com.google.common.collect.ImmutableSet;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.switchcase.SwitchCaseTarget;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for SwitchCaseSparkOperation
 * Created by Miguel Oliveira - 2018/01/28
 */
public class SwitchCaseSparkOperationTest extends BaseSparkTest {

  @Mock private ExecutionContext executionContext;

  private TransMeta transMeta;
  private Transformation transformation;
  private Subscriber subscriber;

  private RowMetaInterface rowMeta;
  private SwitchCaseSparkOperation switchCaseOperation;

  @Before
  public void setup() throws Exception {

    when( pluginRegistry.getOperationFactoryByStepId( "SwitchCase" ) )
      .thenReturn( SwitchCaseSparkOperation.factory() );

    transMeta = getTransMeta( "simpleSwitchCase.ktr" );
    transformation = TransMetaConverter.convert( transMeta );
    subscriber = mock( Subscriber.class );

    String stepId = "Switch Case";
    Operation operation = new Operation( stepId, (org.pentaho.di.engine.model.Transformation) transformation );
    rowMeta = MetaHelper.getRowMeta( transMeta, stepId );

    switchCaseOperation = (SwitchCaseSparkOperation) SwitchCaseSparkOperation.factory().getOperation(
      operation, transformation, transMeta.findStep( stepId ), javaSparkContext, executionContext );
  }

  @Test
  public void testSwitchCase() {

    SparkOperation target1Op = createSparkOp( "target_1", transformation, transMeta );
    SparkOperation target2Op = createSparkOp( "target_2", transformation, transMeta );
    SparkOperation target3Op = createSparkOp( "target_3", transformation, transMeta );

    StructType structType = new StructTypeMapper( rowMeta ).schema();

    Dataset<Row> ds =
      sparkSession.createDataFrame( Arrays.asList( RowFactory.create( "A", "1" ), RowFactory.create( "C", "3" ) ),
        structType );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( ds ) );
    when( subscriber.getExpectedOutputs() ).thenReturn( ImmutableSet.of( target1Op, target3Op ) );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();

    switchCaseOperation.apply( subscriber );

    // target 1 case found {"A","1"}
    verify( subscriber, times( 1 ) ).addDatasetOutput( eq( target1Op ), any( Dataset.class ) );

    // target 2 case not found
    verify( subscriber, times( 0 ) ).addDatasetOutput( eq( target2Op ), any( Dataset.class ) );

    // target 3 case found {"C","3"}
    verify( subscriber, times( 1 ) ).addDatasetOutput( eq( target3Op ), any( Dataset.class ) );
  }

  @Test
  public void testConvertDateToTimestamp() {

    SwitchCaseTarget target = new SwitchCaseTarget();
    target.caseValue = "01-01-2019";

    String result = switchCaseOperation.convertDateToTimestamp( target, "MM-dd-yyyy" );

    assertNotNull( result );
    assertEquals( "2019-01-01 00:00:00", result );
  }

  @Test
  public void testBuildExpression() {

    List<String> values = new ArrayList<>();
    values.add( "value01" );

    Column col = switchCaseOperation.buildExpression( "attribute_1", values );
    String sqlResult = col.toString();

    // test single expression
    assertEquals( "=(attribute_1, 'value01')", sqlResult );

    values.add( "value02" );
    col = switchCaseOperation.buildExpression( "attribute_2", values );
    sqlResult = col.toString();

    // test compound expression
    assertEquals( "or(=(attribute_2, 'value01'), =(attribute_2, 'value02'))", sqlResult );
  }

  private SparkOperation createSparkOp( String id, Transformation transformation, TransMeta transMeta ) {
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );
    StepMeta stepMeta = transMeta.findStep( id );
    return new GenericSparkOperation( javaSparkContext, operation, stepMeta, true );
  }
}
