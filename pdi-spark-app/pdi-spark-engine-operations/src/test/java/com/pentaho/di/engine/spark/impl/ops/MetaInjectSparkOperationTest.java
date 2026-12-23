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

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.pentaho.di.core.RowSet;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.metainject.MetaInjectData;
import org.pentaho.di.trans.steps.metainject.MetaInjectMeta;
import org.pentaho.di.trans.steps.rowsfromresult.RowsFromResultMeta;
import org.pentaho.di.trans.steps.rowstoresult.RowsToResultMeta;
import org.pentaho.di.trans.steps.writetolog.WriteToLogMeta;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Unit tests for MetaInjectSparkOperation Created by apreto on 2018/06/01.
 */
public class MetaInjectSparkOperationTest extends BaseSparkTest {

  @Mock
  private SparkEngineContext executionContext;

  @Before
  public void before() throws Exception {
    super.before();

    executionContext = mock( SparkEngineContext.class );
    when( executionContext.execute() ).thenReturn( CompletableFuture.completedFuture( null ) );
    when( pluginRegistry.getOperationFactoryByStepId( "MetaInject" ) )
      .thenReturn( MetaInjectSparkOperation.factory() );

    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
        .appName( this.getClass().getSimpleName() )
      .getOrCreate();
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
  }


  @Test
  public void testFillInjectionMap() throws Exception {

    // fills up w/ info from sub-trans, which has a "CSV File Input Step" and a "Write to Log"
    MetaInjectData metaInjectData = new MetaInjectData();
    metaInjectData.transMeta = getTransMeta( "metaInjectSubTrans.ktr" );

    MetaInjectSparkOperation.fillInjectionMaps( metaInjectData );

    assertNotNull( metaInjectData.stepInjectionMap.get( "CSV file input" ) ); // entry for "CSV file input" step
    assertTrue( metaInjectData.stepInjectionMetasMap.isEmpty() ); // no entries here (empty)
  }

  private TransMeta testBuildTransMetaHelper(
    String fileName, String dirName, String transName, String nameOnSubTransMap ) throws Exception {
    // we need metaInjectMeta and sparkEngineContext filled for this test...

    // stuff needed for creating a MetaInjectSparkOperation
    TransMeta transMeta = getTransMeta( "metaInjectParentTrans.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String id = "ETL Metadata Injection";
    Operation operation = new Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );
    StepMeta stepMeta = spy( transMeta.findStep( id ) );
    MetaInjectMeta metaInjectMeta = spy( new MetaInjectMeta() );
    doReturn( metaInjectMeta ).when( stepMeta ).getStepMetaInterface(); // so MetaInjectSparkOperation constructor works
    doReturn( stepMeta ).when( metaInjectMeta ).getParentStepMeta();

    // fill up metaInjectMeta with values for testing
    doReturn( fileName ).when( metaInjectMeta ).getFileName();
    doReturn( transName ).when( metaInjectMeta ).getTransName();
    doReturn( dirName ).when( metaInjectMeta ).getDirectoryPath();

    // replaces executionContext.getTransformation().getConfig().get("SubTransformations") call w/ custom value for
    // mocked-up subTrans config map
    TransMeta subTransMeta = getTransMeta( "metaInjectSubTrans.ktr" );
    HashMap<String, Transformation> subTransMap = new HashMap<>();
    subTransMap.put( nameOnSubTransMap, TransMetaConverter.convert( subTransMeta ) );
    HashMap<String, Serializable> transConfig = new HashMap<>();
    transConfig.put( "SubTransformations", subTransMap );
    Transformation trans = mock( Transformation.class );
    when( trans.getConfig() ).thenReturn( transConfig );
    when( executionContext.getTransformation() ).thenReturn( trans );

    MetaInjectSparkOperation metaInjectSparkOperation =
      new MetaInjectSparkOperation( operation, trans, stepMeta, javaSparkContext, executionContext );

    return metaInjectSparkOperation.buildSubTransMeta();
  }

  @Test
  public void testBuildTransMeta() throws Exception {
    // test if can be called with fileName only
    assertNotNull( testBuildTransMetaHelper( "myFileName.ktr", null, null, "myFileName.ktr" ) );
    // test if can be called with dir+transName only
    assertNotNull( testBuildTransMetaHelper( null, "myDirName", "myTransName.ktr", "myDirName/myTransName.ktr" ) );
    // test if can be called with both (and it will use the fileName and ignore dir/trans name)
    assertNotNull( testBuildTransMetaHelper( "myFileName.ktr", "myDirName", "myTransName", "myFileName.ktr" ) );
  }


  @Test
  public void testCustomRowHandlerSequential() throws Exception {

    // builds our test data
    MetaInjectSparkOperation.RowIterator customRowHandler = prepareCustomRowHandlerWithData();

    // prepare the rowsets we will use
    RowSet rowSet1 = mock( RowSet.class );
    RowSet rowSet2 = mock( RowSet.class );
    RowSet rowSet3 = mock( RowSet.class );
    when( rowSet1.getOriginStepName() ).thenReturn( "rowSet1" );
    when( rowSet2.getOriginStepName() ).thenReturn( "rowSet2" );
    when( rowSet3.getOriginStepName() ).thenReturn( "rowSet3" );

    // makes the tests, sequential
    assertEquals( "John", customRowHandler.getRowFrom( rowSet1 )[ 1 ] );
    assertEquals( "Mary", customRowHandler.getRowFrom( rowSet1 )[ 1 ] );
    assertEquals( "Lucy", customRowHandler.getRowFrom( rowSet1 )[ 1 ] );

    assertEquals( "Dog", customRowHandler.getRowFrom( rowSet2 )[ 1 ] );
    assertEquals( "Cat", customRowHandler.getRowFrom( rowSet2 )[ 1 ] );

    assertEquals( "IBM", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
    assertEquals( "Dell", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
    assertEquals( "Asus", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
    assertEquals( "Apple", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
  }


  @Test
  public void testCustomRowHandlerNonSequential() throws Exception {
    // builds our test data
    MetaInjectSparkOperation.RowIterator customRowHandler = prepareCustomRowHandlerWithData();

    // prepare the rowsets we will use
    RowSet rowSet1 = mock( RowSet.class );
    RowSet rowSet2 = mock( RowSet.class );
    RowSet rowSet3 = mock( RowSet.class );
    when( rowSet1.getOriginStepName() ).thenReturn( "rowSet1" );
    when( rowSet2.getOriginStepName() ).thenReturn( "rowSet2" );
    when( rowSet3.getOriginStepName() ).thenReturn( "rowSet3" );

    // makes the tests, calling rowsets in different orders
    assertEquals( "John", customRowHandler.getRowFrom( rowSet1 )[ 1 ] );
    assertEquals( "Dog", customRowHandler.getRowFrom( rowSet2 )[ 1 ] );
    assertEquals( "Mary", customRowHandler.getRowFrom( rowSet1 )[ 1 ] );
    assertEquals( "IBM", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
    assertEquals( "Cat", customRowHandler.getRowFrom( rowSet2 )[ 1 ] );
    assertEquals( "Dell", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
    assertEquals( "Asus", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
    assertEquals( "Lucy", customRowHandler.getRowFrom( rowSet1 )[ 1 ] );
    assertEquals( "Apple", customRowHandler.getRowFrom( rowSet3 )[ 1 ] );
  }


  protected MetaInjectSparkOperation.RowIterator prepareCustomRowHandlerWithData() {
    // builds our test data
    // rowSet1
    RowMetaInterface rowMeta1 = new RowMeta();
    rowMeta1.addValueMeta( new ValueMetaInteger( "id" ) );
    rowMeta1.addValueMeta( new ValueMetaString( "name" ) );
    List<Row> rowList1 = new ArrayList<>();
    rowList1.add( new KettleRow( rowMeta1, new Object[] { 1, "John" } ) );
    rowList1.add( new KettleRow( rowMeta1, new Object[] { 2, "Mary" } ) );
    rowList1.add( new KettleRow( rowMeta1, new Object[] { 3, "Lucy" } ) );

    // rowSet2
    RowMetaInterface rowMeta2 = new RowMeta();
    rowMeta2.addValueMeta( new ValueMetaInteger( "id" ) );
    rowMeta2.addValueMeta( new ValueMetaString( "pet" ) );
    List<Row> rowList2 = new ArrayList<>();
    rowList2.add( new KettleRow( rowMeta2, new Object[] { 1, "Dog" } ) );
    rowList2.add( new KettleRow( rowMeta2, new Object[] { 2, "Cat" } ) );

    // rowSet3
    RowMetaInterface rowMeta3 = new RowMeta();
    rowMeta3.addValueMeta( new ValueMetaInteger( "id" ) );
    rowMeta3.addValueMeta( new ValueMetaString( "vendor" ) );
    List<Row> rowList3 = new ArrayList<>();
    rowList3.add( new KettleRow( rowMeta3, new Object[] { 1, "IBM" } ) );
    rowList3.add( new KettleRow( rowMeta3, new Object[] { 2, "Dell" } ) );
    rowList3.add( new KettleRow( rowMeta3, new Object[] { 3, "Asus" } ) );
    rowList3.add( new KettleRow( rowMeta3, new Object[] { 4, "Apple" } ) );


    // build objects to pass to our custom RowHandler w/ rowSets defined above
    Map<String, List<Row>> metaDataToInject = new HashMap<>();
    Map<String, RowMetaInterface> rowMetaToInject = new HashMap<>();
    MetricsAccumulator metricsAccumulator = MetricsAccumulator.empty();

    metaDataToInject.put( "rowSet1", rowList1 );
    metaDataToInject.put( "rowSet2", rowList2 );
    metaDataToInject.put( "rowSet3", rowList3 );

    rowMetaToInject.put( "rowSet1", rowMeta1 );
    rowMetaToInject.put( "rowSet2", rowMeta2 );
    rowMetaToInject.put( "rowSet3", rowMeta3 );

    return new MetaInjectSparkOperation.RowIterator( metaDataToInject, rowMetaToInject, metricsAccumulator );
  }

  @Test
  public void testDoExecuteInjectedTransformation() {

    // we need metaInjectMeta for this, so we need to fill a stepMeta also
    MetaInjectMeta metaInjectMeta = mock( MetaInjectMeta.class );

    StepMeta stepMeta = mock( StepMeta.class );
    when( stepMeta.getStepMetaInterface() ).thenReturn( metaInjectMeta );
    when( metaInjectMeta.getParentStepMeta() ).thenReturn( stepMeta );

    // we also need an operation with a filled id
    Operation operation = mock( Operation.class );
    when( operation.getId() ).thenReturn( "someId" );

    // set the value for testing - noExecution returns false, we will execute
    when( metaInjectMeta.isNoExecution() ).thenReturn( false );

    MetaInjectSparkOperation metaInjectSparkOperation =
      new MetaInjectSparkOperation( operation, null, stepMeta, null, null );

    assertTrue( metaInjectSparkOperation.doExecuteInjectedTransformation() );
  }


  protected MetaInjectSparkOperation buildMetaInjectSparkOperation( MetaInjectMeta metaInjectMeta ) {

    StepMeta stepMeta = mock( StepMeta.class );
    when( stepMeta.getStepMetaInterface() ).thenReturn( metaInjectMeta );
    when( metaInjectMeta.getParentStepMeta() ).thenReturn( stepMeta );

    // we also need an operation with a filled id
    Operation operation = mock( Operation.class );
    when( operation.getId() ).thenReturn( "someId" );

    return new MetaInjectSparkOperation( operation, null, stepMeta, javaSparkContext, executionContext );
  }

  public MetaInjectSparkOperation buildMetaInjectSparkOperation() {
    return buildMetaInjectSparkOperation( mock( MetaInjectMeta.class ) );
  }

  @Test
  public void testInjectInput() {

    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation();

    // add a step to parent trans meta to serve as streaming source
    TransMeta parentTransMeta = new TransMeta();
    RowsToResultMeta parentStepTypedMeta = new RowsToResultMeta();
    StepMeta parentStepMeta = new StepMeta( "RowsFromResult", "stepOnParent1", parentStepTypedMeta );
    parentTransMeta.addStep( parentStepMeta );

    // add a step to injected subtrans to serve as streaming target, of type other than RecordsFromResult
    TransMeta childTransMeta = new TransMeta();
    WriteToLogMeta childStepTypedMeta = new WriteToLogMeta();
    StepMeta childStepMeta = new StepMeta( "WriteToLog", "stepOnChild1", childStepTypedMeta );
    childTransMeta.addStep( childStepMeta );

    // do the call to the method we want to test
    metaInjectSparkOperation.injectInputStep( childTransMeta, parentTransMeta, "stepOnParent1", "stepOnChild1" );

    // check if internal input step was injected, and is a RowsFromResult
    StepMeta injectedStep = childTransMeta.findStep( "InternalAELMDIInputStep" );

    assertNotNull( injectedStep );
    assertEquals( "RowsFromResult", injectedStep.getStepID() );
  }

  @Test
  public void testInjectInputStepWhenNoNewStepNeeded() {
    // checks if injection of new step does not occur when it is not needed (e.g, stream target already a
    // RowsFromResult)

    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation();

    // build transMeta, parentTransMeta
    TransMeta parentTransMeta = new TransMeta();
    TransMeta childTransMeta = new TransMeta();

    // add a step to parent trans meta to serve as streaming Source
    RowsToResultMeta parentStepTypedMeta = new RowsToResultMeta();
    StepMeta parentStepMeta = new StepMeta( "RowsToResult", "stepOnParent1", parentStepTypedMeta );
    parentTransMeta.addStep( parentStepMeta );

    // add a step to injected subtrans to serve as streaming target, of type other than RecordsFromResult
    RowsFromResultMeta childStepTypedMeta = new RowsFromResultMeta();
    StepMeta childStepMeta = new StepMeta( "RowsFromResult", "stepOnChild1", childStepTypedMeta );
    childTransMeta.addStep( childStepMeta );

    // do the call to the method we want to test
    metaInjectSparkOperation.injectInputStep( childTransMeta, parentTransMeta, "stepOnParent1", "stepOnChild1" );

    // check if internal input step was injected, and is a RowsFromResult
    StepMeta injectedStep = childTransMeta.findStep( "InternalAELMDIInputStep" );
    assertNull( injectedStep );
  }


  @Test
  public void testInjectInputStepWhenSourceEmpty() {
    // check if we do not add a new step when source step on parent does not exist

    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation();

    // add a step to injected subtrans to serve as streaming target, of type other than RecordsFromResult
    TransMeta childTransMeta = new TransMeta();
    WriteToLogMeta childStepTypedMeta = new WriteToLogMeta();
    StepMeta childStepMeta = new StepMeta( "WriteToLog", "stepOnChild1", childStepTypedMeta );
    childTransMeta.addStep( childStepMeta );

    metaInjectSparkOperation.injectInputStep( childTransMeta, new TransMeta(), "", "stepOnChild1" );
    assertNull( childTransMeta.findStep( "InternalAELMDIInputStep" ) );

    metaInjectSparkOperation.injectInputStep( childTransMeta, new TransMeta(), null, "stepOnChild1" );
    assertNull( childTransMeta.findStep( "InternalAELMDIInputStep" ) );
  }


  @Test
  public void testInjectInputStepWhenTargetEmpty() {
    // check if we do not add a new step when target step on child is null/empty

    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation();

    // add a step to parent trans meta to serve as streaming Source
    TransMeta parentTransMeta = new TransMeta();
    RowsToResultMeta parentStepTypedMeta = new RowsToResultMeta();
    StepMeta parentStepMeta = new StepMeta( "RowsToResult", "stepOnParent1", parentStepTypedMeta );
    parentTransMeta.addStep( parentStepMeta );

    // add a step to injected subtrans to serve as streaming target, of type other than RecordsFromResult
    TransMeta childTransMeta = new TransMeta();
    WriteToLogMeta childStepTypedMeta = new WriteToLogMeta();
    StepMeta childStepMeta = new StepMeta( "WriteToLog", "stepOnChild1", childStepTypedMeta );
    childTransMeta.addStep( childStepMeta );

    metaInjectSparkOperation.injectInputStep( childTransMeta, parentTransMeta, "stepOnParent1", "" );
    assertNull( childTransMeta.findStep( "InternalAELMDIInputStep" ) );

    metaInjectSparkOperation.injectInputStep( childTransMeta, parentTransMeta, "stepOnParent1", null );
    assertNull( childTransMeta.findStep( "InternalAELMDIInputStep" ) );
  }

  @Test
  public void testInjectOutputStep() {
    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation();

    // add a step to injected subtrans to serve as output source, of type other than RecordsToResult
    TransMeta childTransMeta = new TransMeta();
    WriteToLogMeta childStepTypedMeta = new WriteToLogMeta();
    StepMeta childStepMeta = new StepMeta( "WriteToLog", "stepOnChild1", childStepTypedMeta );
    childTransMeta.addStep( childStepMeta );

    metaInjectSparkOperation.injectOutputStep( childTransMeta, "stepOnChild1" );

    // check if internal input step was injected, and is a RowsFromResult
    StepMeta injectedStep = childTransMeta.findStep( "InternalAELMDIOutputStep" );
    assertNotNull( injectedStep );
    assertEquals( "RowsToResult", injectedStep.getStepID() );
  }

  @Test
  public void testInjectOutputStepWhenNoNewStepNeeded() {
    // checks if injection of new step does not occur when it is not needed (e.g, source output already a RowsToResult)

    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation();

    // add a step to injected subtrans to serve as output source, of type RecordsToResult
    TransMeta childTransMeta = new TransMeta();
    RowsToResultMeta childStepTypedMeta = new RowsToResultMeta();
    StepMeta childStepMeta = new StepMeta( "RowsToResult", "stepOnChild1", childStepTypedMeta );
    childTransMeta.addStep( childStepMeta );

    // test if the new step was not injected in this case
    metaInjectSparkOperation.injectOutputStep( childTransMeta, "stepOnChild1" );
    assertNull( childTransMeta.findStep( "InternalAELMDIOutputStep" ) );
  }

  @Test
  public void testInjectOutputStepWhenOutputSourceEmpty() {
    // check if we do not add a new step when output source step is null/empty

    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation();

    // add a step to injected subtrans to serve as output source, of type other than RecordsToResult
    TransMeta childTransMeta = new TransMeta();
    WriteToLogMeta childStepTypedMeta = new WriteToLogMeta();
    StepMeta childStepMeta = new StepMeta( "WriteToLog", "stepOnChild1", childStepTypedMeta );
    childTransMeta.addStep( childStepMeta );

    metaInjectSparkOperation.injectOutputStep( childTransMeta, "" );
    assertNull( childTransMeta.findStep( "InternalAELMDIOutputStep" ) );

    metaInjectSparkOperation.injectOutputStep( childTransMeta, null );
    assertNull( childTransMeta.findStep( "InternalAELMDIOutputStep" ) );
  }


  @Test
  public void testFindInputDataset() {
    // fill out inputs Map
    SparkOperation inputSparkOperationEntry = mock( SparkOperation.class );
    when( inputSparkOperationEntry.getId() ).thenReturn( "input1" );
    Dataset<Row> inputDataset = sparkSession.emptyDataFrame();
    Map<SparkOperation, Dataset<Row>> inputs = new HashMap<>();
    inputs.put( inputSparkOperationEntry, inputDataset );

    // set subscriber inputs to the map we filled
    Subscriber subscriber = mock( Subscriber.class );
    when( subscriber.getDatasetInputs() ).thenReturn( inputs );

    // fill out MetaInjectSparkOperation with specific metaInjectMeta, where getStreamSourceStepname() is "input1"
    MetaInjectMeta metaInjectMeta = mock( MetaInjectMeta.class );
    when( metaInjectMeta.getStreamSourceStepname() ).thenReturn( "input1" );

    // now just run metaInjectSparkOperation.findInputDataset(subscriber) and check if it is equal to inputDataset.
    MetaInjectSparkOperation metaInjectSparkOperation = buildMetaInjectSparkOperation( metaInjectMeta );
    assertEquals( inputDataset, metaInjectSparkOperation.findInputDataset( subscriber ) );
  }
}
