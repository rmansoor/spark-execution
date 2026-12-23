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

package com.pentaho.di.engine.spark.impl.ops.util;

import com.pentaho.di.engine.spark.annotations.JoinTunable;
import com.pentaho.di.engine.spark.annotations.SparkTuningSetting;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.test.PdiSparkEngineOpsTestUtil;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.SparkTuningInjector;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertNull;
import static junit.framework.TestCase.assertTrue;
import static org.junit.Assert.assertNotNull;


@RunWith( MockitoJUnitRunner.class )
public class JoinTunerTest {

  // to test DataFrameWriterTunable annotation and related parameteres
  SparkOperation tunableSparkOperation = null;
  StepMeta tunableStepMeta = null;

  TestJoinTunerSparkOperation joinSparkOperation;
  SparkSession sparkSession;
  Dataset dataset;

  @Before
  public void setup() {
    joinSparkOperation = new TestJoinTunerSparkOperation();
    sparkSession = PdiSparkEngineOpsTestUtil.configureWithDefaults( SparkSession.builder() )
       .appName( this.getClass().getSimpleName() )
      .getOrCreate();
    dataset = sparkSession.emptyDataFrame();
  }

  @After
  public void cleanup() throws IOException {
    PdiSparkEngineOpsTestUtil.close( sparkSession, null );
    sparkSession = null;
  }

  @Test
  public void testDefaultJoinTunerImplementation() {
    // check if a mostly default implementation (no overrides except logging) works.
    // We expect it to work, but with no tuning params applied to Dataset object
    DefaultJoinTunerSparkOperation defaultJT = new DefaultJoinTunerSparkOperation();

    defaultJT.applyJoinTuning( "step1", dataset );

    assertEquals( defaultJT.numMessages, 0 );
    assertNull( defaultJT.getJoinBroadcastStepName() );
  }

  @Test
  public void testNoLogJoinTunerImplementation() {
    // check if a class not implementing logTuningMessage() works
    NoLogJoinTunerSparkOperation noLogJT = new NoLogJoinTunerSparkOperation();
    noLogJT.joinBroadcastStepName = "step1";

    noLogJT.applyJoinTuning( "step1", dataset );
    assertEquals( "step1", noLogJT.getJoinBroadcastStepName() );
  }

  @Test
  public void testJoinBroadcastStepName() {
    joinSparkOperation.joinBroadcastStepName = "step1";

    // check if error is returned
    joinSparkOperation.applyJoinTuning( "step1", dataset );

    assertTrue( joinSparkOperation.logMessages.size() >= 1 );
    assertTrue( joinSparkOperation.logMessages.contains(
      TestJoinTunerSparkOperation.LogMessage.JOIN_BROADCASTSTEPNAME_PARAM_SET.toString() ) );
    assertTrue( joinSparkOperation.logParams.contains( "step1" ) );
  }

  @Test
  public void testJoinBroadcastStepNameWithNullStepName() {
    joinSparkOperation.joinBroadcastStepName = null;

    // check if error is returned
    joinSparkOperation.applyJoinTuning( "step1", dataset );

    assertEquals( 0, joinSparkOperation.logMessages.size() );
  }

  @Test
  public void testJoinBroadcastStepNameWithEmptyStepName() {
    joinSparkOperation.joinBroadcastStepName = "";

    // check if error is returned
    joinSparkOperation.applyJoinTuning( "step1", dataset );

    assertEquals( 0, joinSparkOperation.logMessages.size() );
  }

  @Test
  public void testJoinBroadcastStepNameWithSpaces() {
    joinSparkOperation.joinBroadcastStepName = " step1 ";

    // check if error is returned
    joinSparkOperation.applyJoinTuning( "step1", dataset );

    assertTrue( joinSparkOperation.logMessages.size() >= 1 );
    assertTrue( joinSparkOperation.logMessages.contains(
      TestJoinTunerSparkOperation.LogMessage.JOIN_BROADCASTSTEPNAME_PARAM_SET.toString() ) );
    assertTrue( joinSparkOperation.logParams.contains( "step1" ) );
  }

  @Test
  public void testJoinBroadcastStepNameWithOtherStepName() {
    joinSparkOperation.joinBroadcastStepName = "step1";

    // check if error is returned
    joinSparkOperation.applyJoinTuning( "step2", dataset );

    assertEquals( 0, joinSparkOperation.logMessages.size() );
  }

  @Test
  public void testAnnotationPresent() throws Exception {

    configureData();
    assertTrue( tunableSparkOperation.getClass().isAnnotationPresent( JoinTunable.class ) );
  }

  @Test
  public void testJoinSparkParameters() throws Exception {

    configureData();

    Map<String, String> params = tunableStepMeta.getAttributes( "sparkTuningParameters" );
    assertNotNull( params );
    assertNotNull( params.get( "join.broadcast.stepName" ) );
  }

  @Test
  public void testParametersInOperation() throws Exception {

    configureData();

    assertNotNull( tunableStepMeta );
    assertNotNull( tunableSparkOperation );

    SparkTuningInjector injector = new SparkTuningInjector( tunableSparkOperation, tunableStepMeta );
    SparkOperation underTest = injector.injectTuningSettings();
    assertNotNull( ( (JoinTunableOperation) underTest ).getJoinBroadcastStepName() );
  }


  // JoinTunable annotation specific tests and related parameters

  private void configureData() throws Exception {

    KettleEnvironment.init();

    TransMeta transMeta = new TransMeta( getClass().getClassLoader().getResource( "JoinTuning.ktr" ).getFile() );
    Transformation trans = TransMetaConverter.convert( transMeta );
    List<Operation> ops = trans.getOperations();

    for ( int i = 0; i < ops.size(); i++ ) {
      Operation op = ops.get( i );
      StepMeta sm = transMeta.getStep( i );

      if ( sm.getAttributes( "sparkTuningParameters" ) != null ) {
        tunableStepMeta = sm;
        tunableSparkOperation = new JoinTunableOperation( op );
      }
    }
  }

  // stub implementing class of DataFrameWriterTuner
  class TestJoinTunerSparkOperation implements JoinTuner {

    List<String> logMessages = new ArrayList<>();
    List<String> logParams = new ArrayList<>();


    // test setting parameters
    String joinBroadcastStepName = null;

    public TestJoinTunerSparkOperation() {
    }

    @Override
    public void logTuningMessage( String message, Object... params ) {
      this.logMessages.add( message );
      this.logParams.add( params[ 0 ].toString() );
    }

    @Override
    public String getJoinBroadcastStepName() {
      return joinBroadcastStepName;
    }
  }

  // minimal functionality for a JoinTuner
  class DefaultJoinTunerSparkOperation implements JoinTuner {

    int numMessages = 0;

    public DefaultJoinTunerSparkOperation() {
    }

    @Override
    public void logTuningMessage( String message, Object... params ) {
      this.numMessages++;
    }
  }

  // join tuner class with default logTuningMessage()
  class NoLogJoinTunerSparkOperation implements JoinTuner {
    String joinBroadcastStepName = null;

    public NoLogJoinTunerSparkOperation() {
    }

    @Override
    public String getJoinBroadcastStepName() {
      return joinBroadcastStepName;
    }
  }

  @JoinTunable
  public class JoinTunableOperation extends BaseSparkOperation {

    @SparkTuningSetting( key = "join.broadcast.stepName", type = String.class )
    String joinBroadcastStepName;

    JoinTunableOperation( Operation operation ) {
      super( operation );
    }

    @Override
    public void apply( Subscriber subscriber ) {

    }

    String getJoinBroadcastStepName() {
      return joinBroadcastStepName;
    }
  }
}
