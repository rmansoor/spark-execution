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

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.Before;
import org.junit.Test;
import org.mockito.AdditionalMatchers;
import org.mockito.Mock;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.transexecutor.TransExecutorMeta;
import org.pentaho.di.trans.steps.transexecutor.TransExecutorParameters;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Created by ccaspanello on 2/6/18.
 */
public class TransExecutorSparkOperationTest extends BaseSparkTest {

  @Mock
  private Dataset<Row> dataset;
  private SparkEngineContext executionContext;

  @Before
  public void before() throws Exception {
    super.before();
    executionContext = mock( SparkEngineContext.class );
    when( executionContext.getResultFiles() ).thenReturn( Arrays.asList( "Dummy" ) );
    when( executionContext.getInitialDataset() ).thenReturn( Optional.of( dataset ) );
    when( executionContext.execute() ).thenReturn( CompletableFuture.completedFuture( null ) );
    when( pluginRegistry.getOperationFactoryByStepId( "TransExecutor" ) )
      .thenReturn( TransExecutorSparkOperation.factory() );
  }

  @Test
  public void test() throws Exception {
    TransMeta transMeta = getTransMeta( "subTransParent.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String id = "Transformation Executor";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    SparkOperation sparkOperation =
      TransExecutorSparkOperation
        .factory().getOperation( operation, transformation, transMeta.findStep( id ), javaSparkContext, executionContext );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, id );
    Row row1 = new KettleRow( rowMeta, new Object[] { "key1", 1 } );
    Dataset<Row> expectedDataset = sparkSession.createDataFrame( Arrays.asList( row1 ), row1.schema() );
    when( executionContext.getFinalDataset() ).thenReturn( Optional.of( expectedDataset ) );

    SparkOperation mainSparkOperation = mock( SparkOperation.class );
    Operation mainOperation = mock( Operation.class );
    when( mainOperation.getId() ).thenReturn( "Main Output" );
    when( mainSparkOperation.getLogicalOperation() ).thenReturn( Optional.of( mainOperation ) );

    SparkOperation filesSparkOperation = mock( SparkOperation.class );
    Operation filesOperation = mock( Operation.class );
    when( filesOperation.getId() ).thenReturn( "Result Files" );
    when( filesSparkOperation.getLogicalOperation() ).thenReturn( Optional.of( filesOperation ) );

    SparkOperation resultRowsSparkOperation = mock( SparkOperation.class );
    Operation resultRowsOperation = mock( Operation.class );
    when( resultRowsOperation.getId() ).thenReturn( "Main Output" );
    when( resultRowsSparkOperation.getLogicalOperation() ).thenReturn( Optional.of( resultRowsOperation ) );

    Set<SparkOperation> expectedOutputs = new HashSet<>();
    expectedOutputs.add( mainSparkOperation );
    expectedOutputs.add( filesSparkOperation );
    expectedOutputs.add( resultRowsSparkOperation );

    Subscriber subscriber = mock( Subscriber.class );
    when( subscriber.getExpectedOutputs() ).thenReturn( expectedOutputs );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( dataset ) );
    when( executionContext.createSubTransContext( anyString() ) ).thenReturn( executionContext );

    // Create Child Transform
    TransMeta childTransMeta = getTransMeta( "subTransChild.ktr" );
    Transformation childTransformation = TransMetaConverter.convert( childTransMeta );
    when( executionContext.getTransformation() ).thenReturn( childTransformation );

    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
    sparkOperation.apply( subscriber );

    // Verify we added outputs for each of the given operations.
    verify( subscriber ).addDatasetOutput( eq( mainSparkOperation ), any( Dataset.class ) );
    verify( subscriber ).addDatasetOutput( eq( filesSparkOperation ), any( Dataset.class ) );
    verify( subscriber ).addDatasetOutput( eq( resultRowsSparkOperation ), any( Dataset.class ) );

    assertEquals( id, sparkOperation.getId() );
    assertEquals( operation, sparkOperation.getLogicalOperation().get() );
  }


  @Test
  public void testExecuteSubTransformationWithEmptyFinalDataset() throws Exception {
    TransExecutorSparkOperation transExecutorSparkOperation = finalDatasetTestsHelper();

    Dataset<Row> input = sparkSession.emptyDataFrame();
    Subscriber subscriber = mock( Subscriber.class );

    // fill up finalDataset with null
    when( executionContext.getFinalDataset() ).thenReturn( Optional.ofNullable( null ) );

    // run executeSubTransformation
    Map<TransExecutorSparkOperation.Route, Dataset<Row>> result =
      transExecutorSparkOperation.executeSubTransformation( input, subscriber );

    assertEquals( 0, result.get( TransExecutorSparkOperation.Route.RESULT_ROWS ).count() );
  }

  @Test
  public void testExecuteSubTransformationWithFilledFinalDataset() throws Exception {
    TransExecutorSparkOperation transExecutorSparkOperation = finalDatasetTestsHelper();

    Dataset<Row> input = sparkSession.emptyDataFrame();
    Subscriber subscriber = mock( Subscriber.class );

    // fill up finalDataset with some data
    List<StructField> fields = new ArrayList<>();
    fields.add( DataTypes.createStructField( "key", DataTypes.StringType, true ) );
    fields.add( DataTypes.createStructField( "value", DataTypes.IntegerType, true ) );
    StructType structType = DataTypes.createStructType( fields );

    Row row1 = new KettleRow( structType, new Object[] { "key1", 1 } );
    Dataset<Row> expectedDataset = sparkSession.createDataFrame( ImmutableList.of( row1 ), row1.schema() );
    when( executionContext.getFinalDataset() ).thenReturn( Optional.of( expectedDataset ) );

    // run executeSubTransformation
    Map<TransExecutorSparkOperation.Route, Dataset<Row>> result =
      transExecutorSparkOperation.executeSubTransformation( input, subscriber );

    assertEquals( 1, result.get( TransExecutorSparkOperation.Route.RESULT_ROWS ).count() );
  }


  protected TransExecutorSparkOperation finalDatasetTestsHelper() throws Exception {

    StepMeta stepMeta = mock( StepMeta.class );

    TransExecutorMeta transExecutorMeta = mock( TransExecutorMeta.class );

    when( stepMeta.getStepMetaInterface() ).thenReturn( transExecutorMeta );
    when( stepMeta.getParentTransMeta() ).thenReturn( mock( TransMeta.class ) );
    when( transExecutorMeta.getParentStepMeta() ).thenReturn( stepMeta );
    when( transExecutorMeta.getResultFilesFileNameField() ).thenReturn( "someField" );

    when( transExecutorMeta.getFileName() ).thenReturn( "any" );

    // mocking for  generateParamMapping()
    when( executionContext.createSubTransContext( AdditionalMatchers.or( anyString(), isNull() ) ) ).thenReturn(
      executionContext );
    TransMeta childTransMeta = getTransMeta( "subTransChild.ktr" );
    Transformation childTransformation = TransMetaConverter.convert( childTransMeta );
    when( executionContext.getTransformation() ).thenReturn( childTransformation );
    TransExecutorParameters transExecutorParameters = mock( TransExecutorParameters.class );
    when( transExecutorMeta.getParameters() ).thenReturn( transExecutorParameters );
    when( transExecutorParameters.getVariable() ).thenReturn( new String[] {} );
    when( transExecutorParameters.getInput() ).thenReturn( new String[] {} );

    Operation operation = mock( Operation.class );
    when( operation.getId() ).thenReturn( "someId" );

    return new TransExecutorSparkOperation( operation, null, stepMeta, javaSparkContext, executionContext );
  }


  Map<String, Object> paramTestHelper( String ktrParentTransName, String ktrChildTransName )
    throws Exception {
    // Get Parent Transform
    TransMeta parentTransMeta = getTransMeta( ktrParentTransName );

    Transformation parentTransform = TransMetaConverter.convert( parentTransMeta );
    String stepId = "te:TransExecutionStep";
    StepMeta transExecStepMeta = parentTransMeta.findStep( stepId );
    //TransExecutorMeta transExecutorMeta = MetaHelper.getTypedStepMeta( transExecStepMeta, TransExecutorMeta.class );

    Transformation transformation = TransMetaConverter.convert( parentTransMeta );
    Operation transOp =
      new org.pentaho.di.engine.model.Operation( stepId, (org.pentaho.di.engine.model.Transformation) transformation );
    TransExecutorSparkOperation transExecOp =
      new TransExecutorSparkOperation( transOp, parentTransform, transExecStepMeta, null, executionContext );

    // Create Child Transform
    TransMeta childTransMeta = getTransMeta( ktrChildTransName );
    Transformation childTransformation = TransMetaConverter.convert( childTransMeta );

    SparkEngineContext subTransContext = mock( SparkEngineContext.class );
    when( subTransContext.getTransformation() ).thenReturn( childTransformation );
    // Run method under test
    return transExecOp.generateParamMapping( subTransContext );
  }

  @Test
  public void applyParametersInherentTrueTest() throws Exception {
    String ktrParentTransName = "ParametersTestParentInherent.ktr";
    String ktrChildTransName = "ParametersTestChild.ktr";
    // Expected Environment
    Map<String, Object> expectedEnv = new HashMap<>();
    expectedEnv.put( "ParentParamOne", "ParentParamOneValue" );
    // The UI parameters list will always override the parent parameter values
    expectedEnv.put( "ParentParamTwo", "TransExecStepOverride" );
    expectedEnv.put( "TransExecStepParamOne", "TransExecStepParamOneValue" );
    expectedEnv.put( "ChildTransParamOne", "ChildTransParamOneValue" );
    // Override Child Transform with Transform Execution Step paramater value.
    expectedEnv.put( "ChildTransParamTwo", "TransExecStepChildOverride" );
    // Environment created by apply transformation.
    Map<String, Object> env = paramTestHelper( ktrParentTransName, ktrChildTransName );
    assertEquals( expectedEnv, env );
  }

  @Test
  public void applyParametersInherentFalseTest() throws Exception {
    String ktrParentTransName = "ParametersTestParentInherentNot.ktr";
    String ktrChildTransName = "ParametersTestChild.ktr";
    // Expected Environment
    Map<String, Object> expectedEnv = new HashMap<>();
    // The UI parameters list will always override the parent parameter values
    expectedEnv.put( "ParentParamTwo", "TransExecStepParamTwoOverride" );
    expectedEnv.put( "TransExecStepParamOne", "TransExecStepParamOneValue" );
    expectedEnv.put( "ChildTransParamOne", "ChildTransParamOneValue" );
    // Override Child Transform with Transform Execution Step parameter value.
    expectedEnv.put( "ChildTransParamTwo", "TransExecStepChildOverride" );

    // Environment created by apply transformation.
    Map<String, Object> env = paramTestHelper( ktrParentTransName, ktrChildTransName );
    assertEquals( expectedEnv, env );
  }

  @Test
  public void applyParametersEmptyCase() throws Exception {
    String ktrParentTransName = "ParametersTestParentEmptyChild.ktr";
    String ktrChildTransName = "ParametersTestEmptyChild.ktr";
    // Expected Environment
    Map<String, Object> expectedEnv = new HashMap<>();
    expectedEnv.put( "ParentParamTwo", "TransExecStepOverride" );
    expectedEnv.put( "ChildTransParamOne", "ChildTransParamOneValue" );
    expectedEnv.put( "TransExecStepParamOne", "TransExecStepParamOneValue" );
    expectedEnv.put( "ChildTransParamTwo", "TransExecStepChildOverride" );
    expectedEnv.put( "ParentParamOne", "ParentParamOneValue" );
    // Environment created by apply transformation.
    Map<String, Object> env = paramTestHelper( ktrParentTransName, ktrChildTransName );
    assertEquals( expectedEnv, env );
  }
}
