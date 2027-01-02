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

package com.pentaho.di.engine.spark.impl;

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperationResolver;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Row;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.ExecutionResult;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class SparkEngineTest extends BaseSparkTest {
  final ExecutorService executorService = Executors.newCachedThreadPool();

  @Mock SparkOperationResolver resolver;

  Transformation trans;

  @Before public void setup() throws Exception {
    TransMeta meta = new TransMeta( getClass().getClassLoader().getResource( "fileInFilter.ktr" ).getFile() );
    trans = TransMetaConverter.convert( meta );
    for ( Operation operation : trans.getOperations() ) {
      SparkOperation sparkOperation = new SparkOperation() {
        private static final long serialVersionUID = 5503738967037811628L;
        private String operationUUID = null;

        @Override public String getId() {
          return operation.getId();
        }

        @Override public String getUUID() {
          return operationUUID == null ? ( operationUUID = operation.getId() + "_" + UUID.randomUUID() ) :
            operationUUID;
        }

        @Override public Optional<Operation> getLogicalOperation() {
          return Optional.of( operation );
        }

        @Override public void apply( Subscriber subscriber ) {

          // Resolve all inputs
          RowMeta rowMeta = new RowMeta();
          rowMeta.addValueMeta( new ValueMetaString( "uuid" ) );
          JavaRDD<Row> data = Stream.generate( UUID::randomUUID ).limit( 20 )
            .map( uuid -> new KettleRow( rowMeta, new Object[] { uuid.toString() } ) )
            .collect( parallelize() );
          subscriber.setOutput( data );
        }
      };
      when( resolver.resolve( eq( operation ), eq( trans ), any( StepMeta.class ), any( JavaSparkContext.class ),
        any( ExecutionContext.class ) ) ).thenReturn( sparkOperation );
    }
  }

  @Test
  public void inputFileFilterSelectValues() throws Exception {

    SparkEngine engine = new SparkEngine( executorService, resolver );

    ExecutionContext executionContext = engine.prepare( trans );

    CompletableFuture<ExecutionResult> result = executionContext.execute();
    result.get( 15, TimeUnit.SECONDS );

    engine.shutdown();

  }

  /**
   * The engine uses the Spark context it finds; it does not own it. On Databricks that context is the runtime's, and
   * stopping it ends the job with "Spark became unavailable" (S2). Stopping an owned session is the driver's job.
   */
  @Test
  public void shutdownLeavesTheSparkContextRunning() throws Exception {
    SparkEngine engine = new SparkEngine( executorService, resolver );
    engine.prepare( trans ).execute().get( 15, TimeUnit.SECONDS );

    engine.shutdown();

    assertFalse( "the engine stopped a Spark context it did not create", sparkSession.sparkContext().isStopped() );
    assertTrue( executorService.isShutdown() );
  }
}
