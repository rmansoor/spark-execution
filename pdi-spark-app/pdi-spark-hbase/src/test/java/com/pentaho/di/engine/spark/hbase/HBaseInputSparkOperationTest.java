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

package com.pentaho.di.engine.spark.hbase;

import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.hbase.test.PdiSparkHBaseTestUtil;
import com.pentaho.di.engine.spark.hbase.utils.StubUtil;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.HBaseAdmin;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.big.data.kettle.plugins.hbase.input.HBaseInputMeta;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.model.Operation;
import org.pentaho.di.engine.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.validateMockitoUsage;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class HBaseInputSparkOperationTest {
  private static final String STEP_NAME = "HBase Input";
  private static final String STEP_ID = "HBaseInput";
  private Operation operation;
  private Transformation transformation;
  private SparkSession sparkSession;
  private JavaSparkContext javaSparkContext;

  @Mock
  private Subscriber subscriber;

  @Mock
  private StepMeta stepMeta;

  @Mock
  private HBaseInputMeta hBaseInputMeta;

  @Before
  public void setup() throws Exception {
    KettleEnvironment.init();
    UserGroupInformation.setLoginUser( UserGroupInformation.createRemoteUser( "STUB_USER" ) );

    MockitoAnnotations.initMocks( this );

    sparkSession = PdiSparkHBaseTestUtil.configureWithDefaults( SparkSession.builder() )
      .appName( this.getClass().getSimpleName() )
      .config( "spark.driver.allowMultipleContexts", "true" )
      .getOrCreate();

    javaSparkContext = new JavaSparkContext( sparkSession.sparkContext() );

    when( stepMeta.getStepMetaInterface() ).thenReturn( hBaseInputMeta );
    when( hBaseInputMeta.getSourceTableName() ).thenReturn( "StubTable" );
    when( hBaseInputMeta.getMapping() ).thenReturn( StubUtil.stubTypedMapping() );

    transformation = new Transformation( "hbaseTransId" );
    operation = new Operation( STEP_ID, transformation );

    when( subscriber.getDatasetInput() ).thenReturn( Optional.empty() );
  }

  @After
  public void cleanup() throws Exception {
    PdiSparkHBaseTestUtil.close( sparkSession, javaSparkContext );
    sparkSession = null;
    javaSparkContext = null;
    validateMockitoUsage();
  }

  @Test
  public void testExecute() throws Exception {
    try ( MockedStatic<HBaseAdmin> hBaseAdminMockedStatic = Mockito.mockStatic( HBaseAdmin.class ) ) {
      HBaseInputSparkOperation op = new HBaseInputSparkOperation( operation, transformation, stepMeta, javaSparkContext, null );

      op.apply( subscriber );

      hBaseAdminMockedStatic.verify( () -> HBaseAdmin.checkHBaseAvailable( any( Configuration.class ) ) );
    }
    verify( subscriber, times( 1 ) ).getDatasetInput();
    verify( subscriber, times( 1 ) ).setDatasetOutput( any( Dataset.class ) );
  }

  @Test
  public void testConnectionError() throws Exception {
    try ( MockedStatic<OperationErrorEvent> operationErrorEventMockedStatic = Mockito.mockStatic(
      OperationErrorEvent.class ) ) {

      HBaseInputSparkOperation op = new HBaseInputSparkOperation( operation, transformation, stepMeta, javaSparkContext, null );
      op.apply( subscriber );

      ArgumentCaptor<Exception> exceptionArgumentCaptor = ArgumentCaptor.forClass( Exception.class );
      operationErrorEventMockedStatic.verify(
        () -> OperationErrorEvent.sendEvent( eq( javaSparkContext ), anyString(), exceptionArgumentCaptor.capture() ) );
      Assert.assertTrue( exceptionArgumentCaptor.getValue().getMessage().contains( "Could not connect to HBase" ) );
    }
  }
}
