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

package com.pentaho.di.engine.spark.impl.subscribers;

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.execution.OperationDependency;
import com.pentaho.di.engine.spark.impl.subscribers.util.StubSparkOperation;
import com.pentaho.di.engine.spark.impl.subscribers.util.StubTunableOperation;
import com.pentaho.di.engine.spark.test.PdiSparkEngineTestUtil;
import com.pentaho.di.engine.spark.util.OperationSubjects;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.util.AccumulatorV2;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.engine.api.model.Operation;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class OperationSubscriberFactoryTest {
  Map<SparkOperation, Dataset<Row>> input = new HashMap<>();
  ImmutableMap<SparkOperation, OperationDependency> target =
    new ImmutableMap.Builder<SparkOperation, OperationDependency>().build();
  Map<String, AccumulatorV2> accumulators = new HashMap<>();
  OperationSubjects subjects = new OperationSubjects( null, null, null, null, null );

  private SparkOperation nonTunableSparkOperation;
  private SparkOperation tunableSparkOperation;

  @Mock
  private Operation operation;

  private SparkSession sparkSession;

  @Before
  public void setup() {
    sparkSession = PdiSparkEngineTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .config( "spark.driver.allowMultipleContexts", "true" )
      .getOrCreate();

    when( operation.getId() ).thenReturn( "something" );
    nonTunableSparkOperation = new StubSparkOperation( operation );
    tunableSparkOperation = new StubTunableOperation( operation );
  }

  @After
  public void after() throws IOException {
    PdiSparkEngineTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test
  public void shouldReturnOperationSubscriber() {
    Subscriber subscriber = OperationSubscriberFactory.create( input,
      target,
      null,
      nonTunableSparkOperation,
      accumulators,
      subjects,
      null );

    assertEquals( OperationSubscriber.class, subscriber.getClass() );
  }

  @Test
  public void shouldReturnTunableOperationSubscriber() {
    Subscriber subscriber = OperationSubscriberFactory.create( input,
      target,
      null,
      tunableSparkOperation,
      accumulators,
      subjects,
      null );

    assertEquals( TunableOperationSubscriber.class, subscriber.getClass() );
  }
}
