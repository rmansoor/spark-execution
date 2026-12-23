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
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class SparkAppInfoTest {

  private SparkAppInfo sparkAppInfo;

  @Mock
  private SparkAppHandle mockSparkAppHandle;

  @Mock
  private SparkAppHandle.State mockSparkState;

  @Before
  public void setUp() {
    sparkAppInfo = new SparkAppInfo();
  }

  @Test
  public void testDefaultConstructor() {
    assertNull( sparkAppInfo.getAppId() );
    assertNull( sparkAppInfo.getState() );
  }

  @Test
  public void testConstructorWithParameters() {
    String appId = "app-123";
    SparkAppHandle.State state = SparkAppHandle.State.SUBMITTED;

    sparkAppInfo = new SparkAppInfo( appId, state );

    assertEquals( appId, sparkAppInfo.getAppId() );
    assertEquals( state.name(), sparkAppInfo.getState().getName() );
  }

  @Test
  public void testConstructorWithNullState() {
    String appId = "app-123";

    sparkAppInfo = new SparkAppInfo( appId, (SparkAppHandle.State) null );

    assertEquals( appId, sparkAppInfo.getAppId() );
    assertNull( sparkAppInfo.getState() );
  }

  @Test
  public void testConstructorWithStateObject() {
    String appId = "app-123";
    SparkAppInfo.State state = new SparkAppInfo.State( SparkAppHandle.State.RUNNING );

    sparkAppInfo = new SparkAppInfo( appId, state );

    assertEquals( appId, sparkAppInfo.getAppId() );
    assertEquals( state, sparkAppInfo.getState() );
  }

  @Test
  public void testConstructorFromSparkAppHandle() {
    String appId = "app-456";

    when( mockSparkAppHandle.getAppId() ).thenReturn( appId );
    when( mockSparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.FINISHED );

    sparkAppInfo = new SparkAppInfo( mockSparkAppHandle );

    assertEquals( appId, sparkAppInfo.getAppId() );
    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
  }

  @Test
  public void testConstructorFromNullSparkAppHandle() {
    sparkAppInfo = new SparkAppInfo( (SparkAppHandle) null );

    assertNull( sparkAppInfo.getAppId() );
    assertNull( sparkAppInfo.getState() );
  }

  @Test
  public void testConstructorFromSparkAppHandleWithNullAppId() {
    when( mockSparkAppHandle.getAppId() ).thenReturn( null );
    when( mockSparkAppHandle.getState() ).thenReturn( SparkAppHandle.State.RUNNING );

    sparkAppInfo = new SparkAppInfo( mockSparkAppHandle );

    assertNull( sparkAppInfo.getAppId() );
    assertEquals( SparkAppHandle.State.RUNNING.name(), sparkAppInfo.getState().getName() );
  }

  @Test
  public void testConstructorFromSparkAppHandleWithNullState() {
    String appId = "app-456";

    when( mockSparkAppHandle.getAppId() ).thenReturn( appId );
    when( mockSparkAppHandle.getState() ).thenReturn( null );

    sparkAppInfo = new SparkAppInfo( mockSparkAppHandle );

    assertEquals( appId, sparkAppInfo.getAppId() );
    assertNull( sparkAppInfo.getState() );
  }

  @Test
  public void testSetAndGetAppId() {
    String appId = "new-app-789";
    sparkAppInfo.setAppId( appId );

    assertEquals( appId, sparkAppInfo.getAppId() );
  }

  @Test
  public void testSetAndGetState() {
    sparkAppInfo.setState( SparkAppHandle.State.FINISHED );

    assertEquals( SparkAppHandle.State.FINISHED.name(), sparkAppInfo.getState().getName() );
  }

  @Test
  public void testSetStateWithNull() {
    sparkAppInfo.setState( (SparkAppHandle.State) null );

    assertNull( sparkAppInfo.getState() );
  }

  @Test
  public void testToString() {
    String appId = "app-123";
    sparkAppInfo = new SparkAppInfo( appId, SparkAppHandle.State.RUNNING );

    String result = sparkAppInfo.toString();
    assertTrue( result.contains( "appId='" + appId ) );
    assertTrue( result.contains( "state=" ) );
  }

  @Test
  public void testEqualsWithSameObject() {
    sparkAppInfo = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    assertTrue( sparkAppInfo.equals( sparkAppInfo ) );
  }

  @Test
  public void testEqualsWithNull() {
    sparkAppInfo = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    assertFalse( sparkAppInfo.equals( null ) );
  }

  @Test
  public void testEqualsWithDifferentClass() {
    sparkAppInfo = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    assertFalse( sparkAppInfo.equals( "different" ) );
  }

  @Test
  public void testEqualsWithSameValues() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );

    assertTrue( info1.equals( info2 ) );
    assertTrue( info2.equals( info1 ) );
  }

  @Test
  public void testEqualsWithDifferentAppId() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-456", SparkAppHandle.State.RUNNING );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithDifferentState() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", SparkAppHandle.State.FINISHED );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithBothNullStates() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", (SparkAppHandle.State) null );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", (SparkAppHandle.State) null );

    assertTrue( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithOneNullState() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", (SparkAppHandle.State) null );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testHashCodeConsistency() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeDifferentAppId() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-456", SparkAppHandle.State.RUNNING );

    assertNotEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeDifferentState() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", SparkAppHandle.State.FINISHED );

    assertNotEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeWithNullState() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", (SparkAppHandle.State) null );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", (SparkAppHandle.State) null );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsContract() {
    SparkAppInfo info1 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-123", SparkAppHandle.State.RUNNING );

    assertTrue( info1.equals( info2 ) );
    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsWithMultipleInstances() {
    SparkAppInfo info1 = new SparkAppInfo( "app-abc", SparkAppHandle.State.RUNNING );
    SparkAppInfo info2 = new SparkAppInfo( "app-abc", SparkAppHandle.State.RUNNING );
    SparkAppInfo info3 = new SparkAppInfo( "app-xyz", SparkAppHandle.State.FINISHED );

    assertEquals( info1, info2 );
    assertEquals( info1.hashCode(), info2.hashCode() );
    assertNotEquals( info1, info3 );
    assertNotEquals( info1.hashCode(), info3.hashCode() );
  }

  @Test
  public void testConstructorWithAllSparkAppHandleStates() {
    for ( SparkAppHandle.State state : SparkAppHandle.State.values() ) {
      SparkAppInfo info = new SparkAppInfo( "app-id", state );
      assertEquals( "app-id", info.getAppId() );
      assertEquals( state.name(), info.getState().getName() );
    }
  }
}

