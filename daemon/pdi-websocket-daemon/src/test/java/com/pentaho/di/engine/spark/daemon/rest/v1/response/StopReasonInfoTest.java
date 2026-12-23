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

public class StopReasonInfoTest {

  private StopReasonInfo stopReasonInfo;

  @Before
  public void setUp() {
    stopReasonInfo = new StopReasonInfo();
  }

  @Test
  public void testDefaultConstructor() {
    assertNull( stopReasonInfo.getStatus() );
    assertNull( stopReasonInfo.getReasonPhrase() );
    assertNull( stopReasonInfo.getErrorMessage() );
  }

  @Test
  public void testConstructorWithAllParameters() {
    stopReasonInfo = new StopReasonInfo( "FAILED", "Error executing transformation",
      "java.net.UnknownHostException: FAILURE" );

    assertEquals( "FAILED", stopReasonInfo.getStatus() );
    assertEquals( "Error executing transformation", stopReasonInfo.getReasonPhrase() );
    assertEquals( "java.net.UnknownHostException: FAILURE", stopReasonInfo.getErrorMessage() );
  }

  @Test
  public void testConstructorWithNullErrorMessage() {
    stopReasonInfo = new StopReasonInfo( "SUCCESS", "Transformation Complete Successfully", null );

    assertEquals( "SUCCESS", stopReasonInfo.getStatus() );
    assertEquals( "Transformation Complete Successfully", stopReasonInfo.getReasonPhrase() );
    assertNull( stopReasonInfo.getErrorMessage() );
  }

  @Test
  public void testSetAndGetStatus() {
    stopReasonInfo.setStatus( "FAILED" );
    assertEquals( "FAILED", stopReasonInfo.getStatus() );
  }

  @Test
  public void testSetAndGetReasonPhrase() {
    stopReasonInfo.setReasonPhrase( "Error executing transformation" );
    assertEquals( "Error executing transformation", stopReasonInfo.getReasonPhrase() );
  }

  @Test
  public void testSetAndGetErrorMessage() {
    stopReasonInfo.setErrorMessage( "java.net.UnknownHostException: FAILURE" );
    assertEquals( "java.net.UnknownHostException: FAILURE", stopReasonInfo.getErrorMessage() );
  }

  @Test
  public void testSetStatus_Overwrite() {
    stopReasonInfo.setStatus( "FAILED" );
    stopReasonInfo.setStatus( "SUCCESS" );
    assertEquals( "SUCCESS", stopReasonInfo.getStatus() );
  }

  @Test
  public void testToString() {
    stopReasonInfo = new StopReasonInfo( "FAILED", "Error executing transformation",
      "java.net.UnknownHostException: FAILURE" );

    String result = stopReasonInfo.toString();
    assertTrue( result.contains( "status='FAILED'" ) );
    assertTrue( result.contains( "reasonPhrase='Error executing transformation'" ) );
    assertTrue( result.contains( "errorMessage='java.net.UnknownHostException: FAILURE'" ) );
  }

  @Test
  public void testToString_WithNullFields() {
    String result = stopReasonInfo.toString();
    assertTrue( result.contains( "StopReasonInfo{" ) );
    assertTrue( result.contains( "status='null'" ) );
  }

  @Test
  public void testEquals_SameObject() {
    assertTrue( stopReasonInfo.equals( stopReasonInfo ) );
  }

  @Test
  public void testEquals_Null() {
    assertFalse( stopReasonInfo.equals( null ) );
  }

  @Test
  public void testEquals_DifferentClass() {
    assertFalse( stopReasonInfo.equals( "not a StopReasonInfo" ) );
  }

  @Test
  public void testEquals_EqualObjects() {
    StopReasonInfo a = new StopReasonInfo( "FAILED", "Error", "detail" );
    StopReasonInfo b = new StopReasonInfo( "FAILED", "Error", "detail" );
    assertTrue( a.equals( b ) );
    assertTrue( b.equals( a ) );
  }

  @Test
  public void testEquals_DifferentStatus() {
    StopReasonInfo a = new StopReasonInfo( "FAILED", "Error", "detail" );
    StopReasonInfo b = new StopReasonInfo( "SUCCESS", "Error", "detail" );
    assertFalse( a.equals( b ) );
  }

  @Test
  public void testEquals_DifferentReasonPhrase() {
    StopReasonInfo a = new StopReasonInfo( "FAILED", "Error A", "detail" );
    StopReasonInfo b = new StopReasonInfo( "FAILED", "Error B", "detail" );
    assertFalse( a.equals( b ) );
  }

  @Test
  public void testEquals_DifferentErrorMessage() {
    StopReasonInfo a = new StopReasonInfo( "FAILED", "Error", "detail A" );
    StopReasonInfo b = new StopReasonInfo( "FAILED", "Error", "detail B" );
    assertFalse( a.equals( b ) );
  }

  @Test
  public void testEquals_NullErrorMessageEqual() {
    StopReasonInfo a = new StopReasonInfo( "SUCCESS", "Done", null );
    StopReasonInfo b = new StopReasonInfo( "SUCCESS", "Done", null );
    assertTrue( a.equals( b ) );
  }

  @Test
  public void testHashCode_EqualObjectsHaveSameHashCode() {
    StopReasonInfo a = new StopReasonInfo( "FAILED", "Error", "detail" );
    StopReasonInfo b = new StopReasonInfo( "FAILED", "Error", "detail" );
    assertEquals( a.hashCode(), b.hashCode() );
  }

  @Test
  public void testHashCode_DifferentObjectsLikelyDifferentHashCode() {
    StopReasonInfo a = new StopReasonInfo( "FAILED", "Error", "detail A" );
    StopReasonInfo b = new StopReasonInfo( "SUCCESS", "Done", "detail B" );
    assertNotEquals( a.hashCode(), b.hashCode() );
  }

  @Test
  public void testHashCode_Consistency() {
    stopReasonInfo = new StopReasonInfo( "SESSION_KILLED", "Session killed", null );
    int first = stopReasonInfo.hashCode();
    int second = stopReasonInfo.hashCode();
    assertEquals( first, second );
  }
}
