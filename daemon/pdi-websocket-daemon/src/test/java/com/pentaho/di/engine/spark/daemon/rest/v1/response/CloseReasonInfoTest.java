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

import jakarta.websocket.CloseReason;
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
public class CloseReasonInfoTest {

  private CloseReasonInfo closeReasonInfo;

  @Mock
  private CloseReason mockCloseReason;

  @Mock
  private CloseReason.CloseCode mockCloseCode;

  @Before
  public void setUp() {
    closeReasonInfo = new CloseReasonInfo();
  }

  @Test
  public void testDefaultConstructor() {
    assertEquals( 0, closeReasonInfo.getCloseCode() );
    assertNull( closeReasonInfo.getReasonPhrase() );
  }

  @Test
  public void testConstructorWithParameters() {
    int closeCode = 1000;
    String reasonPhrase = "Normal Closure";
    closeReasonInfo = new CloseReasonInfo( closeCode, reasonPhrase );

    assertEquals( closeCode, closeReasonInfo.getCloseCode() );
    assertEquals( reasonPhrase, closeReasonInfo.getReasonPhrase() );
  }

  @Test
  public void testConstructorWithCloseReason() {
    int closeCode = 1001;
    String reasonPhrase = "Going Away";

    when( mockCloseCode.getCode() ).thenReturn( closeCode );
    when( mockCloseReason.getCloseCode() ).thenReturn( mockCloseCode );
    when( mockCloseReason.getReasonPhrase() ).thenReturn( reasonPhrase );

    closeReasonInfo = new CloseReasonInfo( mockCloseReason );

    assertEquals( closeCode, closeReasonInfo.getCloseCode() );
    assertEquals( reasonPhrase, closeReasonInfo.getReasonPhrase() );
  }

  @Test
  public void testConstructorWithNullCloseReason() {
    closeReasonInfo = new CloseReasonInfo( (CloseReason) null );

    assertEquals( 0, closeReasonInfo.getCloseCode() );
    assertNull( closeReasonInfo.getReasonPhrase() );
  }

  @Test
  public void testSetAndGetCloseCode() {
    int closeCode = 1002;
    closeReasonInfo.setCloseCode( closeCode );

    assertEquals( closeCode, closeReasonInfo.getCloseCode() );
  }

  @Test
  public void testSetAndGetReasonPhrase() {
    String reasonPhrase = "Protocol Error";
    closeReasonInfo.setReasonPhrase( reasonPhrase );

    assertEquals( reasonPhrase, closeReasonInfo.getReasonPhrase() );
  }

  @Test
  public void testToString() {
    int closeCode = 1000;
    String reasonPhrase = "Normal Closure";
    closeReasonInfo = new CloseReasonInfo( closeCode, reasonPhrase );

    String result = closeReasonInfo.toString();
    assertTrue( result.contains( "closeCode=" + closeCode ) );
    assertTrue( result.contains( "reasonPhrase='" + reasonPhrase ) );
  }

  @Test
  public void testEqualsWithSameObject() {
    closeReasonInfo = new CloseReasonInfo( 1000, "Normal" );
    assertTrue( closeReasonInfo.equals( closeReasonInfo ) );
  }

  @Test
  public void testEqualsWithNull() {
    closeReasonInfo = new CloseReasonInfo( 1000, "Normal" );
    assertFalse( closeReasonInfo.equals( null ) );
  }

  @Test
  public void testEqualsWithDifferentClass() {
    closeReasonInfo = new CloseReasonInfo( 1000, "Normal" );
    assertFalse( closeReasonInfo.equals( "different" ) );
  }

  @Test
  public void testEqualsWithSameValues() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1000, "Normal" );

    assertTrue( info1.equals( info2 ) );
    assertTrue( info2.equals( info1 ) );
  }

  @Test
  public void testEqualsWithDifferentCloseCode() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1001, "Normal" );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithDifferentReasonPhrase() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1000, "Different" );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithNullReasonPhrases() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, null );
    CloseReasonInfo info2 = new CloseReasonInfo( 1000, null );

    assertTrue( info1.equals( info2 ) );
  }

  @Test
  public void testEqualsWithOneNullReasonPhrase() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1000, null );

    assertFalse( info1.equals( info2 ) );
  }

  @Test
  public void testHashCodeConsistency() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1000, "Normal" );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeDifferentValues() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1001, "Normal" );

    assertNotEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeWithNullReasonPhrase() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, null );
    CloseReasonInfo info2 = new CloseReasonInfo( 1000, null );

    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsContract() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1000, "Normal" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1000, "Normal" );

    assertTrue( info1.equals( info2 ) );
    assertEquals( info1.hashCode(), info2.hashCode() );
  }

  @Test
  public void testHashCodeAndEqualsWithMultipleInstances() {
    CloseReasonInfo info1 = new CloseReasonInfo( 1002, "Protocol Error" );
    CloseReasonInfo info2 = new CloseReasonInfo( 1002, "Protocol Error" );
    CloseReasonInfo info3 = new CloseReasonInfo( 1003, "Unsupported Data" );

    assertEquals( info1, info2 );
    assertEquals( info1.hashCode(), info2.hashCode() );
    assertNotEquals( info1, info3 );
    assertNotEquals( info1.hashCode(), info3.hashCode() );
  }
}

