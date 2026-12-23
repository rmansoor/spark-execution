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

package com.pentaho.di.engine.spark.impl.resolvers;

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.ops.FilterSparkOperation;
import com.pentaho.di.engine.spark.impl.ops.GenericSparkOperation;
import com.pentaho.di.engine.spark.plugintype.SparkOperationMappingPluginType;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.WebsocketLogger;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.selectvalues.SelectValuesMeta;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class PluginRegistryResolverTest extends BaseSparkTest {

  @Mock private FilterSparkOperation filterSparkOp;
  @Mock private SparkOperationFactory filterSparkOperationFactory;
  @Mock private LogChannel logChannel;
  @Mock private ExecutionContext executionContext;
  @Mock private SparkOperationMappingPluginType sparkOperationMappingPluginType;

  @Mock private WebsocketLogger websocketLogger;

  private Operation operation;
  private Transformation transformation;
  private StepMeta stepMeta;
  private TransMeta transMeta;

  private PluginRegistryResolver resolver;

  @Before public void setUp() throws Exception {
    transMeta = getTransMeta( "simpleFilter.ktr" );
    transformation = TransMetaConverter.convert( transMeta );

    String id = "Filter rows";
    operation =
      new org.pentaho.di.engine.model.Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    stepMeta = transMeta.findStep( operation.getId() );

    resolver = new PluginRegistryResolver( sparkOperationMappingPluginType,
      ( o ) -> logChannel, websocketLogger );

    when( filterSparkOperationFactory.getOperation( operation, transformation, stepMeta, javaSparkContext,
      executionContext ) )
      .thenReturn( filterSparkOp );
  }

  @Test public void testResolvesFromPluginRegisteryWhenAvailable() throws Exception {
    String filterRowsStepId = "FilterRows";
    when( sparkOperationMappingPluginType.getOperationFactoryByStepId( filterRowsStepId ) )
      .thenReturn( filterSparkOperationFactory );
    when( filterSparkOperationFactory.supports( any() ) ).thenReturn( true );
    SparkOperation sparkOp =
      resolver.resolve( operation, transformation, stepMeta, javaSparkContext, executionContext );
    assertSame( sparkOp, filterSparkOp );
    verify( logChannel ).logDebug(
      startsWith( "Selected the " + filterRowsStepId + " step to run as the Spark native step FilterSparkOperation" ) );
  }

  @Test public void testResolvesFromPluginRegisteryGenericOp() throws Exception {
    String id = "Data Grid";
    operation =
      new org.pentaho.di.engine.model.Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    stepMeta = transMeta.findStep( operation.getId() );
    SparkOperation sparkOp =
      resolver.resolve( operation, transformation, stepMeta, javaSparkContext, executionContext );

    String warningMessage = BaseMessages.getString( this.getClass(), "PluginRegistryResolver.ForcingCoalesceWarning" );

    assertTrue( sparkOp instanceof GenericSparkOperation );
    verify( logChannel ).logDebug(
      startsWith( "Selected the DataGrid step to run" ) );
    verify( logChannel ).logBasic( warningMessage );
    verify( websocketLogger ).basic( warningMessage );
  }

  @Test public void testAFactoryThatDeclinesTheStepGivesTheGenericOperation() throws Exception {
    String id = "Data Grid";
    operation =
      new org.pentaho.di.engine.model.Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );
    stepMeta = transMeta.findStep( operation.getId() );
    com.pentaho.di.engine.spark.spi.SparkOperationFactory declining =
      new com.pentaho.di.engine.spark.spi.SparkOperationFactory( ( o, t, s, c, e ) -> filterSparkOp )
        .supporting( s -> false );
    when( sparkOperationMappingPluginType.getOperationFactoryByStepId( "DataGrid" ) ).thenReturn( declining );

    SparkOperation sparkOp = resolver.resolve( operation, transformation, stepMeta, javaSparkContext, executionContext );

    assertTrue( sparkOp instanceof GenericSparkOperation );
    verify( logChannel ).logBasic( startsWith( "Step Data Grid uses options the native Spark operation does not support" ) );
  }

  @Test
  public void testResolvesFromPluginRegisteryException() throws Exception {
    String id = "FalseOp";
    String stepId = "Dummy";
    when( sparkOperationMappingPluginType.getOperationFactoryByStepId( stepId ) )
      .thenThrow( new KettlePluginException( "Test Exception" ) );
    operation =
      new org.pentaho.di.engine.model.Operation( id, (org.pentaho.di.engine.model.Transformation) transformation );

    stepMeta = transMeta.findStep( operation.getId() );
    assertThrows( KettlePluginException.class,
      () -> resolver.resolve( operation, transformation, stepMeta, javaSparkContext, executionContext ) );
  }

  @SuppressWarnings( "ConstantConditions" ) @Test public void testStepsRunParallelByDefault() throws Exception {
    stepMeta = new StepMeta( "My Select Values", new SelectValuesMeta() );
    stepMeta.setStepID( "Select Values" );
    transMeta.addStep( stepMeta );
    SparkOperation sparkOp =
      resolver.resolve( operation, transformation, stepMeta, javaSparkContext, executionContext );
    assertTrue( sparkOp instanceof GenericSparkOperation );
    assertTrue( ( (GenericSparkOperation) sparkOp ).isParallelSafe() );
    verify( logChannel ).logDebug(
      "Selected the " + "Select Values" + " step to run in parallel as a GenericSparkOperation" );
  }

  @SuppressWarnings( "ConstantConditions" ) @Test public void testStepForcedToCoalesceIsNotParallelSafe()
    throws Exception {
    stepMeta = new StepMeta( "Generate Row", new SelectValuesMeta() );
    stepMeta.setStepID( "RowGenerator" );
    transMeta.addStep( stepMeta );
    SparkOperation sparkOp =
      resolver.resolve( operation, transformation, stepMeta, javaSparkContext, executionContext );
    assertTrue( sparkOp instanceof GenericSparkOperation );
    assertFalse( ( (GenericSparkOperation) sparkOp ).isParallelSafe() );
    verify( logChannel ).logDebug( "Selected the " + "RowGenerator" + " step to run as a GenericSparkOperation" );
  }
}
