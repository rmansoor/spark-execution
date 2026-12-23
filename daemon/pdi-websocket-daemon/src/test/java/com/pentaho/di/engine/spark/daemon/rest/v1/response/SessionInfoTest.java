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

import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class SessionInfoTest {

  private SessionInfo sessionInfo;

  @Before
  public void setUp() {
    sessionInfo = new SessionInfo();
  }

  @Test
  public void testDefaultConstructor() {
    assertNull( sessionInfo.getId() );
  }

  @Test
  public void testConstructorWithId() {
    String id = "session-123";
    sessionInfo = new SessionInfo( id );

    assertEquals( id, sessionInfo.getId() );
  }

  @Test
  public void testConstructorWithNullId() {
    sessionInfo = new SessionInfo( (String) null );

    assertNull( sessionInfo.getId() );
  }

  @Test
  public void testConstructorFromExistingSessionInfo() {
    SessionInfo original = new SessionInfo( "session-456" );
    sessionInfo = new SessionInfo( original );

    assertEquals( original.getId(), sessionInfo.getId() );
  }

  @Test
  public void testConstructorFromNullSessionInfo() {
    sessionInfo = new SessionInfo( (SessionInfo) null );

    assertNull( sessionInfo.getId() );
  }

  @Test
  public void testSetAndGetId() {
    String id = "session-789";
    sessionInfo.setId( id );

    assertEquals( id, sessionInfo.getId() );
  }

  @Test
  public void testSetAndGetIdNull() {
    sessionInfo.setId( null );

    assertNull( sessionInfo.getId() );
  }

  @Test
  public void testToString() {
    String id = "session-123";
    sessionInfo = new SessionInfo( id );

    String result = sessionInfo.toString();
    assertTrue( result.contains( "id='" + id ) );
  }

  @Test
  public void testEqualsWithSameObject() {
    sessionInfo = new SessionInfo( "session-123" );
    assertTrue( sessionInfo.equals( sessionInfo ) );
  }

  @Test
  public void testEqualsWithNull() {
    sessionInfo = new SessionInfo( "session-123" );
    assertFalse( sessionInfo.equals( null ) );
  }

  @Test
  public void testEqualsWithDifferentClass() {
    sessionInfo = new SessionInfo( "session-123" );
    assertFalse( sessionInfo.equals( "different" ) );
  }

  @Test
  public void testEqualsWithSameId() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( "session-123" );

    assertTrue( info1.equals( info2 ) );
    assertTrue( info2.equals( info1 ) );
  }

  @Test
  public void testEqualsWithDifferentId() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( "session-456" );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithBothNullIds() {
    SessionInfo info1 = new SessionInfo( (String) null );
    SessionInfo info2 = new SessionInfo( (String) null );

    assertTrue( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithOneNullId() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( (String) null );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testHashCodeConsistency() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( "session-123" );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeDifferentIds() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( "session-456" );

    assertNotEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeWithNullId() {
    SessionInfo info1 = new SessionInfo( (String) null );
    SessionInfo info2 = new SessionInfo( (String) null );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsContract() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( "session-123" );

    assertTrue( info1.equals( info2 ) );
    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testEqualsReflexivity() {
    sessionInfo = new SessionInfo( "session-123" );
    assertTrue( sessionInfo.equals( sessionInfo ) );
  }

  @Test
  public void testEqualsSymmetry() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( "session-123" );

    assertTrue( info1.equals( info2 ) );
    assertTrue( info2.equals( info1 ) );
  }

  @Test
  public void testEqualsTransitivity() {
    SessionInfo info1 = new SessionInfo( "session-123" );
    SessionInfo info2 = new SessionInfo( "session-123" );
    SessionInfo info3 = new SessionInfo( "session-123" );

    assertTrue( info1.equals( info2 ) );
    assertTrue( info2.equals( info3 ) );
    assertTrue( info1.equals( info3 ) );
  }

  @Test
  public void testHashCodeAndEqualsWithMultipleInstances() {
    SessionInfo info1 = new SessionInfo( "session-abc" );
    SessionInfo info2 = new SessionInfo( "session-abc" );
    SessionInfo info3 = new SessionInfo( "session-xyz" );

    assertEquals( info1, info2 );
    assertEquals( info1.hashCode(), info2.hashCode() );
    assertNotEquals( info1, info3 );
    assertNotEquals( info1.hashCode(), info3.hashCode() );
  }
}

