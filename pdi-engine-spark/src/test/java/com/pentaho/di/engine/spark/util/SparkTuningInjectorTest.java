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

package com.pentaho.di.engine.spark.util;

import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.subscribers.util.StubSparkOperation;
import com.pentaho.di.engine.spark.impl.subscribers.util.StubTunableOperation;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.spark.storage.StorageLevel;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static junit.framework.TestCase.assertNull;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

public class SparkTuningInjectorTest {
  SparkOperation tunableSparkOperation;
  SparkOperation sparkOperation;

  StepMeta tunableStepMeta;
  StepMeta stepMeta;

  Map<String, ImmutablePair<StubTunableOperation, StepMeta>> tunningParamToStep = new HashMap<>( 12 );
  private SparkOperation operationDependCheck;
  private StepMeta stepMetaDependCheck;

  @Before
  public void setup() throws Exception {
    KettleEnvironment.init();
    TransMeta transMeta = new TransMeta( getClass().getClassLoader().getResource( "Tuning.ktr" ).getFile() );
    Transformation trans = TransMetaConverter.convert( transMeta );
    List<Operation> ops = trans.getOperations();

    for ( int i = 0; i < ops.size(); i++ ) {
      Operation op = ops.get( i );
      StepMeta sm = transMeta.getStep( i );

      if ( sm.getAttributes( "sparkTuningParameters" ) != null ) {
        tunableStepMeta = sm;
        tunableSparkOperation = new StubTunableOperation( op );
      } else {
        stepMeta = sm;
        sparkOperation = new StubSparkOperation( op );
      }
    }
    // Get all the spark tunning operations from PresistTypeBefore testing
    transMeta =
      new TransMeta( getClass().getClassLoader().getResource( "TuningValuesPersistTypeBefore.ktr" ).getFile() );
    trans = TransMetaConverter.convert( transMeta );
    ops = trans.getOperations();

    for ( int i = 0; i < ops.size(); i++ ) {
      Operation op = ops.get( i );
      StepMeta sm = transMeta.getStep( i );

      if ( sm.getAttributes( "sparkTuningParameters" ) != null ) {
        tunningParamToStep.put( op.getId(),
          new ImmutablePair<>( new StubTunableOperation( op ), sm ) );
      }
    }

    // Get all the spark tunning operations from PresistTypeBefore testing
    transMeta = new TransMeta( getClass().getClassLoader().getResource( "TestRemovalOfDependency.ktr" ).getFile() );
    trans = TransMetaConverter.convert( transMeta );
    ops = trans.getOperations();

    for ( int i = 0; i < ops.size(); i++ ) {
      Operation op = ops.get( i );
      StepMeta sm = transMeta.getStep( i );

      if ( sm.getAttributes( "sparkTuningParameters" ) != null ) {
        operationDependCheck = new StubTunableOperation( op );
        stepMetaDependCheck = sm;
        break;
      }
    }
  }

  @Test
  public void testParametersAreAvailable() {
    Map<String, String> params = tunableStepMeta.getAttributes( "sparkTuningParameters" );
    assertNotNull( params );

    for ( String key : DatasetTunable.supportedSettings ) {
      assertNotNull( params.get( key ) );
    }
  }

  @Test
  public void shouldSetParametersInOperation() {
    assertNotNull( tunableStepMeta );
    assertNotNull( tunableSparkOperation );

    SparkTuningInjector injector = new SparkTuningInjector( tunableSparkOperation, tunableStepMeta );
    SparkOperation underTest = injector.injectTuningSettings();

    assertNotNull( ( (BaseSparkOperation) underTest ).getCacheBefore() );
    assertNotNull( ( (BaseSparkOperation) underTest ).getCoalesceBefore() );
    assertNotNull( ( (BaseSparkOperation) underTest ).getNumPartitions() );
    assertNotNull( ( (BaseSparkOperation) underTest ).getPersistTypeBefore() );
    assertNotNull( ( (BaseSparkOperation) underTest ).getRepartitionColumns() );
  }

  @Test
  public void shouldNotSetParametersInOperation() {
    assertNotNull( stepMeta );
    assertNotNull( sparkOperation );

    SparkTuningInjector injector = new SparkTuningInjector( sparkOperation, stepMeta );
    SparkOperation underTest = injector.injectTuningSettings();

    assertNull( ( (BaseSparkOperation) underTest ).getCacheBefore() );
    assertNull( ( (BaseSparkOperation) underTest ).getCoalesceBefore() );
    assertNull( ( (BaseSparkOperation) underTest ).getNumPartitions() );
    assertNull( ( (BaseSparkOperation) underTest ).getPersistTypeBefore() );
    assertNull( ( (BaseSparkOperation) underTest ).getRepartitionColumns() );
  }

  @Test
  public void shouldLeaveUnsetParametersNull() {
    Map<String, String> stubMap = new HashMap<>();
    stubMap.put( "some.prop", "5" );

    tunableStepMeta.setAttributes( "sparkTuningParameters", stubMap );

    SparkTuningInjector injector = new SparkTuningInjector( tunableSparkOperation, tunableStepMeta );
    SparkOperation underTest = injector.injectTuningSettings();

    assertNull( ( (BaseSparkOperation) underTest ).getCacheBefore() );
    assertNull( ( (BaseSparkOperation) underTest ).getCoalesceBefore() );
    assertNull( ( (BaseSparkOperation) underTest ).getNumPartitions() );
    assertNull( ( (BaseSparkOperation) underTest ).getPersistTypeBefore() );
    assertNull( ( (BaseSparkOperation) underTest ).getRepartitionColumns() );
  }

  /**
   * Purpose: Helper method to get the Storage Level from the spark parameters on a step.
   *
   * @param stepName - Name of the ste to get the parameters from
   * @return - Storage Level associated with the step.
   */
  private StorageLevel getStorageLevel( String stepName ) {
    ImmutablePair<StubTunableOperation, StepMeta> stepInfo = tunningParamToStep.get( stepName );
    if ( stepInfo == null ) {
      return null;
    } else {
      SparkOperation op = stepInfo.getLeft();
      StepMeta stepMeta = stepInfo.getRight();
      SparkTuningInjector injector = new SparkTuningInjector( op, stepMeta );
      return ( (BaseSparkOperation) injector.injectTuningSettings() ).getPersistTypeBefore();
    }
  }

  /**
   * Purpose: This test checks to see if the protocol for creating Storage Levels in spark has changed. If a change
   * has been made
   * that is not backward compatible this test will fail. Such as replacing "disk_only" with "diskonly".  This make
   * sure we don't accidentally.
   * cause a regress.
   */
  @Test public void backwardsCompatablityTest() {
    assertNotNull( tunningParamToStep );
    assertEquals( "The interface has changed this needs fixed: ", 12, tunningParamToStep.size() );

    StorageLevel sl = getStorageLevel( "d: none" );
    assertEquals( StorageLevel.NONE(), sl );

    sl = getStorageLevel( "d: disk_only" );
    assertEquals( StorageLevel.DISK_ONLY(), sl );

    sl = getStorageLevel( "d: disk_only_2" );
    assertEquals( StorageLevel.DISK_ONLY_2(), sl );

    sl = getStorageLevel( "d: memory_only" );
    assertEquals( StorageLevel.MEMORY_ONLY(), sl );

    sl = getStorageLevel( "d: memory_only_2" );
    assertEquals( StorageLevel.MEMORY_ONLY_2(), sl );

    sl = getStorageLevel( "d: memory_only_ser" );
    assertEquals( StorageLevel.MEMORY_ONLY_SER(), sl );

    sl = getStorageLevel( "d: memory_only_ser_2" );
    assertEquals( StorageLevel.MEMORY_ONLY_SER_2(), sl );

    sl = getStorageLevel( "d: memory_and_disk" );
    assertEquals( StorageLevel.MEMORY_AND_DISK(), sl );

    sl = getStorageLevel( "d: memory_and_disk_2" );
    assertEquals( StorageLevel.MEMORY_AND_DISK_2(), sl );

    sl = getStorageLevel( "d: memory_and_disk_ser" );
    assertEquals( StorageLevel.MEMORY_AND_DISK_SER(), sl );

    sl = getStorageLevel( "d: memory_and_disk_ser_2" );
    assertEquals( StorageLevel.MEMORY_AND_DISK_SER_2(), sl );

    sl = getStorageLevel( "d: off_heap" );
    assertEquals( StorageLevel.OFF_HEAP(), sl );
  }

  @Test public void removalOfDependencies() {
    assertNotNull( operationDependCheck );
    assertNotNull( stepMetaDependCheck );
    SparkTuningInjector injector = new SparkTuningInjector( operationDependCheck, stepMetaDependCheck );
    BaseSparkOperation bso = (BaseSparkOperation) injector.injectTuningSettings();
    assertNull( bso.getCacheBefore() );
    assertNotNull( bso.getNumPartitions() );
    assertNotNull( bso.getCoalesceBefore() );
    assertNotNull( bso.getPersistTypeBefore() );
  }
}
