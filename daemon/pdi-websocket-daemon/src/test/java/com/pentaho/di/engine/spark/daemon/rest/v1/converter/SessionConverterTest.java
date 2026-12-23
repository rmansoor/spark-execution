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

package com.pentaho.di.engine.spark.daemon.rest.v1.converter;

import com.pentaho.di.engine.spark.daemon.rest.v1.response.SessionInfo;
import jakarta.websocket.Session;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.when;

/**
 * Unit tests for SessionConverter.
 * Tests the conversion of Session objects to SessionInfo POJOs.
 *
 * @author fcamara
 */
public class SessionConverterTest {

  private static final String SESSION_ID = "test-session-123";
  private static final String DEFAULT_SESSION_ID = "default-session-id";
  private static final String UNKNOWN_SESSION_ID = "unknown";

  private SessionConverter sessionConverter;

  @Mock
  private Session session;

  private AutoCloseable closeable;

  @Before
  public void setUp() {
    closeable = MockitoAnnotations.openMocks( this );
    sessionConverter = new SessionConverter();

    // Setup common mock behaviors
    when( session.getId() ).thenReturn( SESSION_ID );
  }

  @After
  public void tearDown() throws Exception {
    if ( closeable != null ) {
      closeable.close();
    }
  }

  // ========== Tests for toSessionInfo ==========

  /**
   * Test converting null Session returns null
   */
  @Test
  public void testToSessionInfo_NullInput() {
    SessionInfo result = sessionConverter.toSessionInfo( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test converting valid Session returns SessionInfo with correct ID
   */
  @Test
  public void testToSessionInfo_ValidSession() {
    SessionInfo result = sessionConverter.toSessionInfo( session );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should match", SESSION_ID, result.getId() );
  }

  // ========== Tests for createSessionInfo ==========

  /**
   * Test createSessionInfo with null returns null
   */
  @Test
  public void testCreateSessionInfo_NullInput() {
    SessionInfo result = sessionConverter.createSessionInfo( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test createSessionInfo delegates to toSessionInfo
   */
  @Test
  public void testCreateSessionInfo_ValidSession() {
    SessionInfo result = sessionConverter.createSessionInfo( session );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should match", SESSION_ID, result.getId() );
  }

  // ========== Tests for copySessionInfo ==========

  /**
   * Test copySessionInfo with null returns null
   */
  @Test
  public void testCopySessionInfo_NullInput() {
    SessionInfo result = sessionConverter.copySessionInfo( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test copySessionInfo creates a defensive copy
   */
  @Test
  public void testCopySessionInfo_ValidSessionInfo() {
    SessionInfo original = new SessionInfo( SESSION_ID );

    SessionInfo result = sessionConverter.copySessionInfo( original );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should match", SESSION_ID, result.getId() );
  }

  // ========== Tests for fromOpenSession ==========

  /**
   * Test fromOpenSession with null returns null
   */
  @Test
  public void testFromOpenSession_NullInput() {
    SessionInfo result = sessionConverter.fromOpenSession( null );
    assertNull( "Result should be null for null input", result );
  }

  /**
   * Test fromOpenSession with open session returns SessionInfo
   */
  @Test
  public void testFromOpenSession_OpenSession() {
    when( session.isOpen() ).thenReturn( true );

    SessionInfo result = sessionConverter.fromOpenSession( session );

    assertNotNull( "Result should not be null for open session", result );
    assertEquals( "Session ID should match", SESSION_ID, result.getId() );
  }

  /**
   * Test fromOpenSession with closed session returns null
   */
  @Test
  public void testFromOpenSession_ClosedSession() {
    when( session.isOpen() ).thenReturn( false );

    SessionInfo result = sessionConverter.fromOpenSession( session );

    assertNull( "Result should be null for closed session", result );
  }

  // ========== Tests for toSessionInfoSafe with default ID ==========

  /**
   * Test toSessionInfoSafe with null session returns default SessionInfo
   */
  @Test
  public void testToSessionInfoSafe_NullSession_WithDefaultId() {
    SessionInfo result = sessionConverter.toSessionInfoSafe( null, DEFAULT_SESSION_ID );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should be default", DEFAULT_SESSION_ID, result.getId() );
  }

  /**
   * Test toSessionInfoSafe with valid session returns SessionInfo with session ID
   */
  @Test
  public void testToSessionInfoSafe_ValidSession_WithDefaultId() {
    SessionInfo result = sessionConverter.toSessionInfoSafe( session, DEFAULT_SESSION_ID );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should match session", SESSION_ID, result.getId() );
  }

  // ========== Tests for toSessionInfoSafe without default ID ==========

  /**
   * Test toSessionInfoSafe with null session returns SessionInfo with "unknown" ID
   */
  @Test
  public void testToSessionInfoSafe_NullSession_UnknownDefault() {
    SessionInfo result = sessionConverter.toSessionInfoSafe( null );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should be 'unknown'", UNKNOWN_SESSION_ID, result.getId() );
  }

  /**
   * Test toSessionInfoSafe with valid session returns SessionInfo with session ID
   */
  @Test
  public void testToSessionInfoSafe_ValidSession_UnknownDefault() {
    SessionInfo result = sessionConverter.toSessionInfoSafe( session );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should match session", SESSION_ID, result.getId() );
  }

  // ========== Edge case tests ==========

  /**
   * Test toSessionInfo with session returning null ID
   */
  @Test
  public void testToSessionInfo_SessionWithNullId() {
    when( session.getId() ).thenReturn( null );

    SessionInfo result = sessionConverter.toSessionInfo( session );

    assertNotNull( "Result should not be null", result );
    assertNull( "Session ID should be null", result.getId() );
  }

  /**
   * Test toSessionInfo with session returning empty ID
   */
  @Test
  public void testToSessionInfo_SessionWithEmptyId() {
    when( session.getId() ).thenReturn( "" );

    SessionInfo result = sessionConverter.toSessionInfo( session );

    assertNotNull( "Result should not be null", result );
    assertEquals( "Session ID should be empty", "", result.getId() );
  }
}

