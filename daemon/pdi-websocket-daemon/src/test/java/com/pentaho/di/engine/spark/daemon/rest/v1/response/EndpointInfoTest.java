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

public class EndpointInfoTest {

  private EndpointInfo endpointInfo;
  private SessionInfo sessionInfo;
  private CloseReasonInfo closeReasonInfo;

  @Before
  public void setUp() {
    endpointInfo = new EndpointInfo();
    sessionInfo = new SessionInfo( "session-123" );
    closeReasonInfo = new CloseReasonInfo( 1000, "Normal" );
  }

  @Test
  public void testDefaultConstructor() {
    assertNull( endpointInfo.getSession() );
    assertNull( endpointInfo.getCloseReason() );
  }

  @Test
  public void testConstructorWithParameters() {
    endpointInfo = new EndpointInfo( sessionInfo, closeReasonInfo );

    assertEquals( sessionInfo, endpointInfo.getSession() );
    assertEquals( closeReasonInfo, endpointInfo.getCloseReason() );
  }

  @Test
  public void testConstructorWithNullParameters() {
    endpointInfo = new EndpointInfo( null, null );

    assertNull( endpointInfo.getSession() );
    assertNull( endpointInfo.getCloseReason() );
  }

  @Test
  public void testConstructorWithNullSession() {
    endpointInfo = new EndpointInfo( null, closeReasonInfo );

    assertNull( endpointInfo.getSession() );
    assertEquals( closeReasonInfo, endpointInfo.getCloseReason() );
  }

  @Test
  public void testConstructorWithNullCloseReason() {
    endpointInfo = new EndpointInfo( sessionInfo, null );

    assertEquals( sessionInfo, endpointInfo.getSession() );
    assertNull( endpointInfo.getCloseReason() );
  }

  @Test
  public void testSetAndGetSession() {
    endpointInfo.setSession( sessionInfo );

    assertEquals( sessionInfo, endpointInfo.getSession() );
  }

  @Test
  public void testSetAndGetSessionNull() {
    endpointInfo.setSession( null );

    assertNull( endpointInfo.getSession() );
  }

  @Test
  public void testSetAndGetCloseReason() {
    endpointInfo.setCloseReason( closeReasonInfo );

    assertEquals( closeReasonInfo, endpointInfo.getCloseReason() );
  }

  @Test
  public void testSetAndGetCloseReasonNull() {
    endpointInfo.setCloseReason( null );

    assertNull( endpointInfo.getCloseReason() );
  }

  @Test
  public void testToString() {
    endpointInfo = new EndpointInfo( sessionInfo, closeReasonInfo );

    String result = endpointInfo.toString();
    assertTrue( result.contains( "session=" ) );
    assertTrue( result.contains( "closeReason=" ) );
  }

  @Test
  public void testEqualsWithSameObject() {
    endpointInfo = new EndpointInfo( sessionInfo, closeReasonInfo );
    assertTrue( endpointInfo.equals( endpointInfo ) );
  }

  @Test
  public void testEqualsWithNull() {
    endpointInfo = new EndpointInfo( sessionInfo, closeReasonInfo );
    assertFalse( endpointInfo.equals( null ) );
  }

  @Test
  public void testEqualsWithDifferentClass() {
    endpointInfo = new EndpointInfo( sessionInfo, closeReasonInfo );
    assertFalse( endpointInfo.equals( "different" ) );
  }

  @Test
  public void testEqualsWithSameValues() {
    SessionInfo session1 = new SessionInfo( "session-123" );
    CloseReasonInfo closeReason1 = new CloseReasonInfo( 1000, "Normal" );
    SessionInfo session2 = new SessionInfo( "session-123" );
    CloseReasonInfo closeReason2 = new CloseReasonInfo( 1000, "Normal" );

    EndpointInfo info1 = new EndpointInfo( session1, closeReason1 );
    EndpointInfo info2 = new EndpointInfo( session2, closeReason2 );

    assertTrue( info1.equals( info2 ) );
    assertTrue( info2.equals( info1 ) );
  }

  @Test
  public void testEqualsWithDifferentSession() {
    SessionInfo session1 = new SessionInfo( "session-123" );
    SessionInfo session2 = new SessionInfo( "session-456" );
    CloseReasonInfo closeReason = new CloseReasonInfo( 1000, "Normal" );

    EndpointInfo info1 = new EndpointInfo( session1, closeReason );
    EndpointInfo info2 = new EndpointInfo( session2, closeReason );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithDifferentCloseReason() {
    SessionInfo session = new SessionInfo( "session-123" );
    CloseReasonInfo closeReason1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo closeReason2 = new CloseReasonInfo( 1001, "Going Away" );

    EndpointInfo info1 = new EndpointInfo( session, closeReason1 );
    EndpointInfo info2 = new EndpointInfo( session, closeReason2 );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithBothNullSessions() {
    CloseReasonInfo closeReason = new CloseReasonInfo( 1000, "Normal" );

    EndpointInfo info1 = new EndpointInfo( null, closeReason );
    EndpointInfo info2 = new EndpointInfo( null, closeReason );

    assertTrue( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithBothNullCloseReasons() {
    SessionInfo session = new SessionInfo( "session-123" );

    EndpointInfo info1 = new EndpointInfo( session, null );
    EndpointInfo info2 = new EndpointInfo( session, null );

    assertTrue( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithAllNull() {
    EndpointInfo info1 = new EndpointInfo( null, null );
    EndpointInfo info2 = new EndpointInfo( null, null );

    assertTrue( info1.equals( info2 ) );
  }

  @Test
  public void testHashCodeConsistency() {
    SessionInfo session1 = new SessionInfo( "session-123" );
    CloseReasonInfo closeReason1 = new CloseReasonInfo( 1000, "Normal" );
    SessionInfo session2 = new SessionInfo( "session-123" );
    CloseReasonInfo closeReason2 = new CloseReasonInfo( 1000, "Normal" );

    EndpointInfo info1 = new EndpointInfo( session1, closeReason1 );
    EndpointInfo info2 = new EndpointInfo( session2, closeReason2 );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeDifferentSession() {
    SessionInfo session1 = new SessionInfo( "session-123" );
    SessionInfo session2 = new SessionInfo( "session-456" );
    CloseReasonInfo closeReason = new CloseReasonInfo( 1000, "Normal" );

    EndpointInfo info1 = new EndpointInfo( session1, closeReason );
    EndpointInfo info2 = new EndpointInfo( session2, closeReason );

    assertNotEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeWithNullValues() {
    EndpointInfo info1 = new EndpointInfo( null, null );
    EndpointInfo info2 = new EndpointInfo( null, null );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsContract() {
    SessionInfo session1 = new SessionInfo( "session-123" );
    CloseReasonInfo closeReason1 = new CloseReasonInfo( 1000, "Normal" );
    SessionInfo session2 = new SessionInfo( "session-123" );
    CloseReasonInfo closeReason2 = new CloseReasonInfo( 1000, "Normal" );

    EndpointInfo info1 = new EndpointInfo( session1, closeReason1 );
    EndpointInfo info2 = new EndpointInfo( session2, closeReason2 );

    assertTrue( info1.equals( info2 ) );
    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsWithMultipleInstances() {
    SessionInfo session1 = new SessionInfo( "session-abc" );
    CloseReasonInfo closeReason1 = new CloseReasonInfo( 1000, "Normal" );
    SessionInfo session2 = new SessionInfo( "session-abc" );
    CloseReasonInfo closeReason2 = new CloseReasonInfo( 1000, "Normal" );
    SessionInfo session3 = new SessionInfo( "session-xyz" );
    CloseReasonInfo closeReason3 = new CloseReasonInfo( 1001, "Going Away" );

    EndpointInfo info1 = new EndpointInfo( session1, closeReason1 );
    EndpointInfo info2 = new EndpointInfo( session2, closeReason2 );
    EndpointInfo info3 = new EndpointInfo( session3, closeReason3 );

    assertEquals( info1, info2 );
    assertEquals( info1.hashCode(), info2.hashCode() );
    assertNotEquals( info1, info3 );
    assertNotEquals( info1.hashCode(), info3.hashCode() );
  }
}

