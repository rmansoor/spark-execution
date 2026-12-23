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

package com.pentaho.di.engine.spark.impl.ops.mapping;

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class MappingSparkOperationTest extends BaseSparkTest {
  private static final String stepId = "Mapping (sub-transformation)";
  private static final String stepMappingInput = "Mapping input specification";
  private static final String stepMappingOut = "Mapping output specification";

  @Mock private SparkEngineContext executionContext;
  @Mock private SparkEngineContext subTransExecutionContext;
  @Mock private Subscriber subscriber;
  @Mock private SparkOperation mockSparkOperation;

  @Before
  public void before() throws Exception {
    super.before();
  }

  @Test
  @SuppressWarnings( "unchecked" )
  public void testApply() throws Exception {
    TransMeta transMeta = getTransMeta( "MappingParentTrans.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    Operation operation = new Operation( stepId, (org.pentaho.di.engine.model.Transformation) transformation );

    SparkOperation sparkOperation = MappingSparkOperation.factory()
      .getOperation( operation, transformation, transMeta.findStep( stepId ), javaSparkContext, executionContext );

    when( executionContext.getTransformation() ).thenReturn( transformation );

    when( executionContext.createSubTransContext( any( Transformation.class ) ) )
      .thenReturn( subTransExecutionContext );

    // Create Child Transform
    TransMeta childTransMeta = getTransMeta( "SimpleMappingSubtrans.ktr" );
    Transformation childTransformation = TransMetaConverter.convert( childTransMeta );
    when( subTransExecutionContext.getTransformation() ).thenReturn( childTransformation );
    when( subTransExecutionContext.execute() ).thenReturn( CompletableFuture.completedFuture( null ) );

    List<Row> inputRows = this.getInputRowData();
    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, "C,D 2" );
    StructType structType = new StructTypeMapper( rowMeta ).schema();
    Dataset<Row> dataset = sparkSession.createDataset( inputRows, Encoders.row( structType ) );
    HashMap<SparkOperation, Dataset<Row>> inputs = new HashMap<>();
    when( mockSparkOperation.getId() ).thenReturn( "C,D 2" );
    inputs.put( mockSparkOperation, dataset );
    when( subscriber.getDatasetInputs() ).thenReturn( inputs );
    sparkOperation.apply( subscriber );


    Map<String, Map<String, String>> stepIOMappings = new HashMap<>();
    Map<String, String> mapping = new HashMap<>();
    mapping.put( "C", "leftValue" );
    mapping.put( "D", "rightValue" );
    stepIOMappings.put( stepMappingInput, mapping );

    mapping = new HashMap<>();
    mapping.put( "res", "Y" );
    stepIOMappings.put( stepMappingOut, mapping );

    verify( subTransExecutionContext ).addMapping( stepIOMappings );
    verify( subTransExecutionContext ).addInitialDataset( eq( stepMappingInput ), any( Dataset.class ) );
    verify( subscriber ).setDatasetOutput( any( Dataset.class ) );
  }

  private List<Row> getInputRowData() {
    return ImmutableList.<Row>builder()
      .add( RowFactory.create( "Foo", "Bar", "Foo", "Bar" ) )
      .add( RowFactory.create( "Foo", "Bar", "Foo", "Bar" ) )
      .add( RowFactory.create( "Foo", "Bar", "Foo", "Bar" ) )
      .build();
  }
}
