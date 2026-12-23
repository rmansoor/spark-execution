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

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.sql.Dataset;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.trans.TransMeta;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MappingInputSparkOperationTest extends BaseSparkTest {
  private static final String stepId = "Mapping input specification";

  @Mock private SparkEngineContext executionContext;
  @Mock private Subscriber subscriber;

  @Before
  public void before() throws Exception {
    super.before();
    when( executionContext.getInitialDataset( stepId ) ).thenReturn( Optional.of( sparkSession.emptyDataFrame() ) );
    when( executionContext.getMapping( stepId ) ).thenReturn( new HashMap<>() );
  }

  @Test
  @SuppressWarnings( "unchecked" )
  public void testApply() throws Exception {
    TransMeta transMeta = getTransMeta( "SimpleMappingSubtrans.ktr" );
    Transformation transformation = TransMetaConverter.convert( transMeta );

    Operation operation = new Operation( stepId, (org.pentaho.di.engine.model.Transformation) transformation );

    SparkOperation sparkOperation = MappingInputSparkOperation.factory()
      .getOperation( operation, transformation, transMeta.findStep( stepId ), javaSparkContext, executionContext );

    Set<SparkOperation> operations = new HashSet<>();
    operations.add( sparkOperation );
    when( subscriber.getExpectedOutputs() ).thenReturn( operations );
    when( subscriber.getMetricsAccumulator() ).thenReturn( new MetricsAccumulator( javaSparkContext, stepId ) );

    sparkOperation.apply( subscriber );

    verify( executionContext ).getMapping( stepId );
    verify( executionContext ).getInitialDataset( stepId );
    verify( subscriber ).setDatasetOutput( any( Dataset.class ) );
  }
}
