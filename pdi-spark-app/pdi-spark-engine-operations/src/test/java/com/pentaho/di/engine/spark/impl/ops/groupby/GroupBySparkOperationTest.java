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

package com.pentaho.di.engine.spark.impl.ops.groupby;

import com.google.common.collect.ImmutableList;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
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
import org.mockito.Mock;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.hamcrest.MockitoHamcrest.argThat;

public class GroupBySparkOperationTest extends BaseSparkTest {
  @Mock private ExecutionContext executionContext;

  @Before
  public void beforeGroupBy() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "GroupBy" ) )
      .thenReturn( GroupBySparkOperation.factory() );
  }

  @Test
  public void testGroupBy() throws Exception {
    TransMeta transMeta = getTransMeta( "simpleGroupBy.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String stepId = "Group by";
    Operation operation = new Operation( stepId, (org.pentaho.di.engine.model.Transformation) transformation );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, "Sort rows" );

    SparkOperation sparkOperation =
      GroupBySparkOperation
        .factory().getOperation( operation, transformation, transMeta.findStep( stepId ), javaSparkContext, executionContext );

    Subscriber subscriber = mock( Subscriber.class );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();

    List<Row> inputKettleRows = this.getInputKettleRowData();

    StructType structType = new StructTypeMapper( rowMeta ).schema();

    Dataset<Row> dataset = sparkSession.createDataset( inputKettleRows, Encoders.row( structType ) );
    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( dataset ) );
    sparkOperation.apply( subscriber );
    //noinspection unchecked

    verify( subscriber ).setDatasetOutput( argThat( matchDataset( this.getExpectedOutputKettleRowData().toArray() ) ) );
  }

  private List<Row> getInputKettleRowData() {
    List<Row> rows = ImmutableList.<Row>builder()
      .add( RowFactory.create( "Vim", 999L, "a", date( "01-01-11" ) ) )
      .add( RowFactory.create( "vim", 1L, "a", date( "01-02-12" ) ) )
      .add( RowFactory.create( "emacs", 3L, "a", null ) )
      .add( RowFactory.create( "Intellij", 38L, "a", date( "05-19-88" ) ) )
      .add( RowFactory.create( "netbeans", 5L, "a", date( "09-12-14" ) ) )
      .add( RowFactory.create( "Intellij", 22L, "b", date( "08-22-19" ) ) )
      .add( RowFactory.create( "eclipse", 23L, "b", date( "09-12-14" ) ) )
      .build();

    return rows;
  }

  private List<Row> getExpectedOutputKettleRowData() {
    List<Row> rows = ImmutableList.<Row>builder()
      .add( RowFactory.create(
        "a",
        1046L,
        209L,
        5.0,
        1.8000000000000003,
        18.199999999999996,
        1L,
        999L,
        395.13460997487937,
        4L,
        5L ) )

      .add( RowFactory.create(
        "b",
        45L,
        22L,
        22.5,
        22.1,
        22.6,
        22L,
        23L,
        0.5,
        2L,
        2L ) )

      .build();

    return rows;
  }
}
