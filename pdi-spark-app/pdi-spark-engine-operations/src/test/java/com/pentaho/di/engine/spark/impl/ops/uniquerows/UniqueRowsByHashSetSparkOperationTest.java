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

package com.pentaho.di.engine.spark.impl.ops.uniquerows;

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.util.Optional;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.hamcrest.MockitoHamcrest.argThat;

public class UniqueRowsByHashSetSparkOperationTest extends UniqueRowsBaseTest {
  @Mock private ExecutionContext executionContext;

  @Before
  public void before() throws Exception {
    super.before();
    when( pluginRegistry.getOperationFactoryByStepId( "UniqueRowsByHashSet" ) )
      .thenReturn( UniqueRowsByHashSetSparkOperation.factory() );
  }

  @Test
  public void testUniqueRowsByHashSet() throws Exception {
    TransMeta transMeta = getTransMeta( "simpleUniqueRowsByHashSet.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    String stepId = "Unique rows (HashSet)";
    Operation operation = new Operation( stepId, (org.pentaho.di.engine.model.Transformation) transformation );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( transMeta, stepId );

    SparkOperation sparkOperation =
      UniqueRowsByHashSetSparkOperation
        .factory().getOperation( operation, transformation, transMeta.findStep( stepId ), javaSparkContext, executionContext );

    Subscriber subscriber = mock( Subscriber.class );
    doReturn( new MetricsAccumulator( javaSparkContext, "operationID" ) ).when( subscriber ).getMetricsAccumulator();
    doReturn( this.createOutputList( 1 ) ).when( subscriber ).getExpectedOutputs();
    doReturn( this.createOutputList( 0 ) ).when( subscriber ).getExpectedErrorOutputs();

    Dataset<Row> inputKettleRows = getInputKettleRowData( rowMeta );
    Dataset<Row> expectedOutputKettleRows = getExpectedOutputKettleRowData( rowMeta );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.of( inputKettleRows ) );
    sparkOperation.apply( subscriber );
    //noinspection unchecked

    verify( subscriber ).setDatasetOutput( argThat( matchDatasetCount( 2 ) ) );
  }
}
