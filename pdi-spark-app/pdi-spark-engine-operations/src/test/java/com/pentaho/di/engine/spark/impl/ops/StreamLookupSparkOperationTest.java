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
import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.hamcrest.collection.IsIterableContainingInAnyOrder;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class ) public class StreamLookupSparkOperationTest extends BaseSparkTest {
  private static final String STREAM_LOOKUP = "Stream lookup";
  private static final String STREAM_DATASTEP = "DataGridA";
  private static final String STREAM_INFOSTEP = "DataGridB";
  private static final String KTR_FILENAME = "StreamLookupBasic.ktr";
  private static final String[] DATA_COLUMNS = new String[] { "Mandt", "Benutzer" };
  private static final String[] INFOSTREAM_COLUMNS = new String[] { "B_Mandt", "B_Benutzer", "B_Zusatz" };

  private StreamLookupSparkOperation streamLookupOp;
  private Transformation transformation = null;
  private RowMetaInterface rowMeta = null;
  private RowMetaInterface rowMetaInfoStream = null;

  @Mock private ExecutionContext executionContext;
  @Mock private Subscriber subscriber;
  @Mock private SparkOperation inputDataSparkOperation;
  @Mock private SparkOperation inputInfoStreamSparkOperation;

  @Captor private ArgumentCaptor<Dataset<Row>> outputCaptor;

  @Before public void before() throws Exception {
    super.before();
    KettleEnvironment.init();

    TransMeta meta = new TransMeta( getClass().getClassLoader().getResource( KTR_FILENAME ).getFile() );
    transformation = (Transformation) TransMetaConverter.convert( meta );

    rowMeta = new RowMeta();
    rowMeta.addValueMeta( new ValueMetaString( DATA_COLUMNS[ 0 ] ) );
    rowMeta.addValueMeta( new ValueMetaString( DATA_COLUMNS[ 1 ] ) );

    rowMetaInfoStream = new RowMeta();
    rowMetaInfoStream.addValueMeta( new ValueMetaString( INFOSTREAM_COLUMNS[ 0 ] ) );
    rowMetaInfoStream.addValueMeta( new ValueMetaString( INFOSTREAM_COLUMNS[ 1 ] ) );
    rowMetaInfoStream.addValueMeta( new ValueMetaString( INFOSTREAM_COLUMNS[ 2 ] ) );

    TransMeta transMeta = MetaHelper.getTransMeta( transformation, null );
    StepMeta stepMeta = transMeta.findStep( STREAM_LOOKUP );
    Operation operation = (Operation) transformation.getOperations().stream()
      .filter( operation1 -> operation1.getId().equals( STREAM_LOOKUP ) ).findFirst()
      .orElseThrow( () -> new RuntimeException( "Can not find operation with id " + STREAM_LOOKUP ) );
    doReturn( new MetricsAccumulator( javaSparkContext, "operation" ) ).when( subscriber ).getMetricsAccumulator();

    streamLookupOp = new StreamLookupSparkOperation( operation, transformation, stepMeta, javaSparkContext, executionContext );

    when( pluginRegistry.getOperationFactoryByStepId( "StreamLookup" ) )
      .thenReturn( StreamLookupSparkOperation.factory() );
  }

  @Test public void UniqueKeyScenario() {
    StructType dataSchema = new StructTypeMapper( rowMeta ).schema();
    List<Row>
      rows =
      ImmutableList.<Row>builder().add( new KettleRow( rowMeta, new Object[] { "101", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "102", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "103", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "104", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "105", "BW" } ) ).build();

    List<Row>
      rowsInfoStream =
      ImmutableList.<Row>builder()
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "101", "BW", "Winter1" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "102", "BW", "Winter2" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "103", "BW", "Winter3" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "104", "BW", "Winter4" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "105", "BW", "Winter5" } ) ).build();


    StructType lookupSchema = new StructTypeMapper( rowMetaInfoStream ).schema();
    runTransformation( rows, dataSchema, rowsInfoStream, lookupSchema );
    verify( subscriber, times( 1 ) ).setDatasetOutput( outputCaptor.capture() );

    assertThat( stripColumnNames( outputCaptor.getValue().collectAsList() ),
      IsIterableContainingInAnyOrder.containsInAnyOrder( stripColumnNames( rowsInfoStream ).toArray() ) );
  }

  private List<KettleRow> stripColumnNames( List<Row> rows ) {
    int numColumns = RowUtil.getColumnNames( rows.get( 0 ) ).size();
    return rows.stream()
      .map( RowUtil::getObjects )
      .map( objects -> Arrays.copyOf( objects, numColumns ) )
      .map( objects -> new KettleRow( DataTypes.createStructType( Collections.emptyList() ), objects ) )
      .collect( Collectors.toList() );
  }


  @Test public void noKeyScenario() {
    StructType dataSchema = new StructTypeMapper( rowMeta ).schema();
    List<Row>
      rows =
      ImmutableList.<Row>builder().add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "100", "BW" } ) ).build();

    StructType lookupSchema = new StructTypeMapper( rowMetaInfoStream ).schema();
    List<Row>
      rowsInfoStream =
      ImmutableList.<Row>builder().add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter1" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter2" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter3" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter4" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter5" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter6" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter7" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter8" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter9" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "100", "BW", "Winter10" } ) ).build();

    runTransformation( rows, dataSchema, rowsInfoStream, lookupSchema );

    verify( subscriber, times( 1 ) ).setDatasetOutput( outputCaptor.capture() );

    // TODO Bad assertion, the data being returned by AEL & Kettle always returns Winter10 for each row.  This assertion
    // passes when it should not.
    assertThat( stripColumnNames( outputCaptor.getValue().collectAsList() ),
      IsIterableContainingInAnyOrder.containsInAnyOrder( stripColumnNames( rowsInfoStream ).toArray() ) );
  }

  @Test public void handleNullScenario() {
    StructType dataSchema = new StructTypeMapper( rowMeta ).schema();
    List<Row>
      rows =
      ImmutableList.<Row>builder()
        .add( new KettleRow( rowMeta, new Object[] { "101", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "102", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "103", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "104", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "105", "BW" } ) )
        .add( new KettleRow( rowMeta, new Object[] { "106", "BW" } ) ).build();

    StructType lookupSchema = new StructTypeMapper( rowMetaInfoStream ).schema();
    List<Row>
      rowsInfoStream =
      ImmutableList.<Row>builder()
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "101", "BW", "Winter1" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "102", "BW", "Winter2" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "103", "BW", "Winter3" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "104", "BW", "Winter4" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "105", "BW", "Winter5" } ) ).build();

    runTransformation( rows, dataSchema, rowsInfoStream, lookupSchema );

    verify( subscriber, times( 1 ) ).setDatasetOutput( outputCaptor.capture() );

    List<Row> expectedRows = ImmutableList.<Row>builder()
      .addAll( stripColumnNames( rowsInfoStream ) )
      .add( new KettleRow( DataTypes.createStructType( Collections.emptyList() ), new Object[] { "106", "BW", null } ) )
      .build();

    assertThat( stripColumnNames( outputCaptor.getValue().collectAsList() ),
      IsIterableContainingInAnyOrder.containsInAnyOrder( expectedRows.toArray() ) );
  }

  @Test public void infoStreamAndDataInputNullScenario() {

    streamLookupOp.apply( subscriber );

    verify( subscriber, never() ).setDatasetOutput( any( Dataset.class ) );
  }

  @Test public void dataInputNullScenario() {

    StructType lookupSchema = new StructTypeMapper( rowMetaInfoStream ).schema();
    List<Row>
      rowsInfoStream =
      ImmutableList.<Row>builder().add( new KettleRow( rowMetaInfoStream, new Object[] { "101", "BW", "Winter1" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "102", "BW", "Winter2" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "103", "BW", "Winter3" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "104", "BW", "Winter4" } ) )
        .add( new KettleRow( rowMetaInfoStream, new Object[] { "105", "BW", "Winter5" } ) ).build();

    Dataset<Row> stubbedRddLookup = sparkSession.createDataFrame( rowsInfoStream, lookupSchema );
    when( inputInfoStreamSparkOperation.getId() ).thenReturn( STREAM_INFOSTEP );
    when( subscriber.getDatasetInputs() )
      .thenReturn( ImmutableMap.of( inputInfoStreamSparkOperation, stubbedRddLookup ) );

    streamLookupOp.apply( subscriber );

    verify( subscriber, times( 1 ) ).setDatasetOutput( outputCaptor.capture() );

    assertEquals( 0, outputCaptor.getValue().collectAsList().size() );
  }

  private void runTransformation( List<Row> rows, StructType dataSchema, List<Row> rowsInfoStream,
                                  StructType lookupSchema ) {
    Dataset<Row> stubbedRdd = sparkSession.createDataFrame( rows, dataSchema );
    Dataset<Row> stubbedRddLookup = sparkSession.createDataFrame( rowsInfoStream, lookupSchema );

    when( inputDataSparkOperation.getId() ).thenReturn( STREAM_DATASTEP );
    when( inputInfoStreamSparkOperation.getId() ).thenReturn( STREAM_INFOSTEP );
    when( subscriber.getDatasetInputs() ).thenReturn(
      ImmutableMap.of( inputDataSparkOperation, stubbedRdd, inputInfoStreamSparkOperation, stubbedRddLookup ) );

    streamLookupOp.apply( subscriber );
  }
}
