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

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.AccumulatorV2;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.writetolog.WriteToLogData;
import org.pentaho.di.trans.steps.writetolog.WriteToLogMeta;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class WriteToLogOperationTest extends BaseSparkTest {
  private static final String TRANS_ID = "tansformationId";
  private static final String STEP_NAME = "writeToLog";
  private static final String STEP_ID = "WriteToLog";
  private static final String[] HEADER = new String[] { "Col1", "Col2", "Col3" };
  private Operation operation;
  private Transformation transformation;
  private Dataset<Row> emptyDataset;
  @Mock private Subscriber subscriber;
  @Mock private StepMeta stepMeta;
  @Mock private WriteToLogMeta writeToLogMeta;
  @Mock private WriteToLogData writeToLogData;
  @Mock private TransMeta transMeta;
  @Mock private RowMetaInterface rowMetaInterface;

  @Before public void setup() throws Exception {
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .getOrCreate();

    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );

    when( stepMeta.getName() ).thenReturn( STEP_NAME );
    when( stepMeta.getStepID() ).thenReturn( STEP_ID );
    when( stepMeta.getStepMetaInterface() ).thenReturn( writeToLogMeta );
    when( writeToLogMeta.getStepData() ).thenReturn( writeToLogData );
    when( stepMeta.getParentTransMeta() ).thenReturn( transMeta );
    when( transMeta.getStepFields( STEP_NAME ) ).thenReturn( rowMetaInterface );
    when( writeToLogMeta.getParentStepMeta() ).thenReturn( stepMeta );

    when( writeToLogMeta.getFieldName() ).thenReturn( HEADER );
    when( rowMetaInterface.indexOfValue( HEADER[ 0 ] ) ).thenReturn( 0 );
    when( rowMetaInterface.indexOfValue( HEADER[ 1 ] ) ).thenReturn( 1 );
    when( rowMetaInterface.indexOfValue( HEADER[ 2 ] ) ).thenReturn( 2 );

    Map<String, AccumulatorV2> accumHash = new HashMap<>();
    CustomCollectionAccumulator<LogEntry> accum = new CustomCollectionAccumulator<>();
    this.javaSparkContext.sc().register( accum, SparkEngineContext.OP_LOGGING_ACCUM );
    accumHash.put( SparkEngineContext.OP_LOGGING_ACCUM, accum );
    MetricsAccumulator metricsAccumulator = new MetricsAccumulator( this.javaSparkContext, STEP_NAME );

    transformation = new Transformation( TRANS_ID );
    operation = new Operation( STEP_NAME, transformation );

    emptyDataset = sparkSession.emptyDataset( Encoders.javaSerialization( Row.class ) );

    when( subscriber.getMetricsAccumulator() ).thenReturn( metricsAccumulator );
    when( subscriber.getAccumulators() ).thenReturn( accumHash );
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
  }

  @Test public void testError() {
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( emptyDataset ) );
    WriteToLogOperation op = new WriteToLogOperation( operation, transformation, stepMeta, this.javaSparkContext, null );
    when( rowMetaInterface.indexOfValue( HEADER[ 1 ] ) ).thenReturn( -1 );

    op.apply( subscriber );
    verify( subscriber ).getDatasetInput();
    verify( subscriber, never() ).getAccumulators();
  }

  @Test public void testExecute() {
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( emptyDataset ) );
    WriteToLogOperation op = new WriteToLogOperation( operation, transformation, stepMeta, this.javaSparkContext, null );

    op.apply( subscriber );
    verify( subscriber, times( 2 ) ).getDatasetInput();
    verify( subscriber ).getAccumulators();
  }

  //BACKLOG-24389
  @Test
  public void noInputRunsWithoutError() {
    WriteToLogOperation op = new WriteToLogOperation( operation, transformation, stepMeta, this.javaSparkContext, null );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.empty() );

    op.apply( subscriber );

    verify( subscriber ).getDatasetInput();
    verify( subscriber, never() ).getAccumulators();
  }

  @Test
  public void testStubInput() {
    WriteToLogOperation op = new WriteToLogOperation( operation, transformation, stepMeta, this.javaSparkContext, null );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( stubDataset() ) );

    op.apply( subscriber );

    verify( subscriber, times( 2 ) ).getDatasetInput();
    verify( subscriber ).setDatasetOutput( any( Dataset.class ) );
  }

  private Dataset<Row> stubDataset() {
    StructType structType = stubStructType();

    String[] firstVals = { "one", "two", "three" };
    String[] secondVals = { "four", "five", "six" };

    List<Row> rows = new ArrayList<Row>() {
      {
        add( new KettleRow( structType, firstVals ) );
        add( new KettleRow( structType, secondVals ) );
      }
    };

    return sparkSession.createDataset(
      javaSparkContext.parallelize( rows, 1 ).rdd(),
      Encoders.javaSerialization( Row.class )
    );
  }

  private StructType stubStructType() {
    List<StructField> fields = new ArrayList<>();
    fields.add( DataTypes.createStructField( "first", DataTypes.StringType, false ) );
    fields.add( DataTypes.createStructField( "second", DataTypes.StringType, false ) );
    fields.add( DataTypes.createStructField( "third", DataTypes.StringType, false ) );

    return DataTypes.createStructType( fields );
  }

  private StructTypeMapper stubStructTypeMapper() {
    return new StructTypeMapper( getTestRowMeta() );
  }
}

