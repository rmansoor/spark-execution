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

package com.pentaho.di.engine.spark.daemon.rest.v1.response;

import org.apache.spark.launcher.SparkAppHandle;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class SparkAppInfoStateTest {

  private SparkAppInfo.State state;

  @Before
  public void setUp() {
    state = new SparkAppInfo.State();
  }

  @Test
  public void testDefaultConstructor() {
    assertNull( state.getName() );
    assertFalse( state.getIsFinal() );
  }

  @Test
  public void testConstructorFromSparkAppHandleState() {
    SparkAppHandle.State sparkState = SparkAppHandle.State.SUBMITTED;
    state = new SparkAppInfo.State( sparkState );

    assertEquals( sparkState.name(), state.getName() );
    assertEquals( sparkState.isFinal(), state.getIsFinal() );
  }

  @Test
  public void testConstructorFromNullSparkAppHandleState() {
    state = new SparkAppInfo.State( null );

    assertNull( state.getName() );
    assertFalse( state.getIsFinal() );
  }

  @Test
  public void testGetName() {
    SparkAppHandle.State sparkState = SparkAppHandle.State.RUNNING;
    state = new SparkAppInfo.State( sparkState );

    assertEquals( "RUNNING", state.getName() );
  }

  @Test
  public void testGetIsFinal() {
    SparkAppInfo.State runningState = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertFalse( runningState.getIsFinal() );

    SparkAppInfo.State finishedState = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );
    assertTrue( finishedState.getIsFinal() );
  }

  @Test
  public void testToString() {
    SparkAppHandle.State sparkState = SparkAppHandle.State.RUNNING;
    state = new SparkAppInfo.State( sparkState );

    String result = state.toString();
    assertTrue( result.contains( "name='" ) );
    assertTrue( result.contains( "isFinal=" ) );
  }

  @Test
  public void testEqualsWithSameObject() {
    state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertTrue( state.equals( state ) );
  }

  @Test
  public void testEqualsWithNull() {
    state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertFalse( state.equals( null ) );
  }

  @Test
  public void testEqualsWithDifferentClass() {
    state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertFalse( state.equals( "different" ) );
  }

  @Test
  public void testEqualsWithSameValues() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state2 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );

    assertTrue( state1.equals( state2 ) );
    assertTrue( state2.equals( state1 ) );
  }

  @Test
  public void testEqualsWithDifferentState() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state2 = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );

    assertFalse( state1.equals( state2 ) );
  }

  @Test
  public void testEqualsWithBothNullNames() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( null );
    SparkAppInfo.State state2 = new SparkAppInfo.State( null );

    assertTrue( state1.equals( state2 ) );
  }

  @Test
  public void testEqualsWithOneNullName() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state2 = new SparkAppInfo.State( null );

    assertFalse( state1.equals( state2 ) );
  }

  @Test
  public void testHashCodeConsistency() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state2 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );

    assertEquals( state1.hashCode(), state2.hashCode() );
  }

  @Test
  public void testHashCodeDifferentState() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state2 = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );

    assertNotEquals( state1.hashCode(), state2.hashCode() );
  }

  @Test
  public void testHashCodeWithNullName() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( null );
    SparkAppInfo.State state2 = new SparkAppInfo.State( null );

    assertEquals( state1.hashCode(), state2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsContract() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state2 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );

    assertTrue( state1.equals( state2 ) );
    assertEquals( state1.hashCode(), state2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsWithMultipleInstances() {
    SparkAppInfo.State state1 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state2 = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    SparkAppInfo.State state3 = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );

    assertEquals( state1, state2 );
    assertEquals( state1.hashCode(), state2.hashCode() );
    assertNotEquals( state1, state3 );
    assertNotEquals( state1.hashCode(), state3.hashCode() );
  }

  @Test
  public void testConstructorWithAllSparkAppHandleStates() {
    for ( SparkAppHandle.State sparkState : SparkAppHandle.State.values() ) {
      SparkAppInfo.State stateInfo = new SparkAppInfo.State( sparkState );
      assertEquals( sparkState.name(), stateInfo.getName() );
      assertEquals( sparkState.isFinal(), stateInfo.getIsFinal() );
    }
  }

  @Test
  public void testFinalStates() {
    SparkAppInfo.State lostState = new SparkAppInfo.State( SparkAppHandle.State.LOST );
    assertTrue( lostState.getIsFinal() );

    SparkAppInfo.State finishedState = new SparkAppInfo.State( SparkAppHandle.State.FINISHED );
    assertTrue( finishedState.getIsFinal() );

    SparkAppInfo.State failedState = new SparkAppInfo.State( SparkAppHandle.State.FAILED );
    assertTrue( failedState.getIsFinal() );
  }

  @Test
  public void testNonFinalStates() {
    SparkAppInfo.State submittedState = new SparkAppInfo.State( SparkAppHandle.State.SUBMITTED );
    assertFalse( submittedState.getIsFinal() );

    SparkAppInfo.State runningState = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );
    assertFalse( runningState.getIsFinal() );
  }
}

