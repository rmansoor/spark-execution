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

package com.pentaho.di.engine.spark.daemon.validation;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import jakarta.validation.ConstraintValidatorContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class URLValidatorTest {

  @Mock
  private ConstraintValidatorContext constraintValidatorContext;

  @Mock
  private ConstraintValidatorContext.ConstraintViolationBuilder constraintViolationBuilder;

  @Mock
  private MessageLoader messageLoader;

  private ApplicationProperties applicationProperties;

  @Before
  public void setUp() {
    applicationProperties = new ApplicationProperties();

    // Setup mock behavior
    when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
      .thenReturn( constraintViolationBuilder );
    when( constraintViolationBuilder.addConstraintViolation() )
      .thenReturn( constraintValidatorContext );

    // Setup message loader mock
    when( messageLoader.get( anyString() ) ).thenReturn( "Test message" );
    when( messageLoader.get( anyString(), anyString() ) ).thenReturn( "Test message with param" );
    when( messageLoader.get( anyString(), anyString(), anyString() ) ).thenReturn( "Test message with params" );
  }

  @Test
  public void testIsValid_WithValidWebSocketURL_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "ws://localhost:8080/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'ws://localhost:8080/websocket' websocket URL", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidSecureWebSocketURL_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "wss://localhost:8443/secure-websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'wss://localhost:8443/secure-websocket' websocket URL", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidWebSocketURLWithPath_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "ws://example.com:9090/path/to/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for websocket URL with path", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidSecureWebSocketURLWithQueryParams_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "wss://example.com:8443/websocket?token=abc123&session=xyz789" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for secure websocket URL with query parameters", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidWebSocketURLNoPort_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "ws://example.com/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for websocket URL without explicit port", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidHTTPURL_ShouldReturnFalse() {
    // Arrange
    setWebsocketURL( "http://localhost:8080/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for HTTP URL (not websocket)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidHTTPSURL_ShouldReturnFalse() {
    // Arrange
    setWebsocketURL( "https://localhost:8443/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for HTTPS URL (not websocket)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidMalformedURL_ShouldReturnFalse() {
    // Arrange
    setWebsocketURL( "not-a-valid-url" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for malformed URL", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidFTPURL_ShouldReturnFalse() {
    // Arrange
    setWebsocketURL( "ftp://example.com/file.txt" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for FTP URL", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullWebsocketURL_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( null );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for null websocket URL (optional field)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyWebsocketURL_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for empty websocket URL (optional field)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWhitespaceOnlyURL_ShouldReturnFalse() {
    // Arrange
    setWebsocketURL( "   " );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for whitespace-only URL", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWebSocketURLWithFragment_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "ws://example.com:8080/websocket#section1" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for websocket URL with fragment", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWebSocketURLCaseSensitivity_ShouldValidateCorrectly() {
    // Test various case variations for websocket schemes - all should be valid since isValidWebsocketURL converts to lowercase
    String[] validWebSocketURLs = {
      "ws://example.com/websocket",
      "wss://example.com/websocket",
      "WS://example.com/websocket",
      "WSS://example.com/websocket",
      "Ws://example.com/websocket",
      "Wss://example.com/websocket"
    };

    for ( String url : validWebSocketURLs ) {
      // Reset mocks for each test
      reset( constraintValidatorContext, constraintViolationBuilder );
      when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
        .thenReturn( constraintViolationBuilder );
      when( constraintViolationBuilder.addConstraintViolation() )
        .thenReturn( constraintValidatorContext );

      setWebsocketURL( url );

      boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "URL '" + url + "' should be valid (case insensitive websocket schemes)", result );
    }

    // Test invalid schemes that don't contain ws or wss
    String[] invalidSchemeURLs = {
      "http://example.com/websocket",
      "https://example.com/websocket",
      "ftp://example.com/websocket"
    };

    for ( String url : invalidSchemeURLs ) {
      // Reset mocks for each test
      reset( constraintValidatorContext, constraintViolationBuilder );
      when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
        .thenReturn( constraintViolationBuilder );
      when( constraintViolationBuilder.addConstraintViolation() )
        .thenReturn( constraintValidatorContext );

      setWebsocketURL( url );

      boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "URL '" + url + "' should be invalid (non-websocket scheme)", result );
    }
  }

  @Test
  public void testIsValid_WithIPAddressWebSocketURL_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "ws://192.168.1.100:8080/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for websocket URL with IP address", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithIPv6AddressWebSocketURL_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "ws://[::1]:8080/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for websocket URL with IPv6 address", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidPortWebSocketURL_ShouldReturnFalse() {
    // Arrange
    setWebsocketURL( "ws://example.com:99999/websocket" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for websocket URL with invalid port", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = URLValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWebSocketURLContainingSpecialCharacters_ShouldReturnTrue() {
    // Arrange
    setWebsocketURL( "ws://example.com:8080/websocket?param=value&other=test%20data" );

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for websocket URL with special characters", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidSchemeWebSocketURL_ShouldReturnFalse() {
    // Test various invalid schemes
    String[] invalidSchemes = {
      "file://example.com/websocket",
      "mailto:user@example.com",
      "tel:+1234567890",
      "javascript:alert('test')",
      "data:text/plain;base64,SGVsbG8="
    };

    for ( String url : invalidSchemes ) {
      // Reset mocks for each test
      reset( constraintValidatorContext, constraintViolationBuilder );
      when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
        .thenReturn( constraintViolationBuilder );
      when( constraintViolationBuilder.addConstraintViolation() )
        .thenReturn( constraintValidatorContext );

      setWebsocketURL( url );

      boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "URL '" + url + "' should be invalid", result );
    }
  }

  @Test
  public void testIsValid_WithInvalidCharactersInURL_ShouldReturnFalse() {
    // Arrange
    setWebsocketURL( "ws://example .com:8080/websocket" ); // space in hostname

    // Act
    boolean result = URLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for URL with invalid characters", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  // Helper method to set websocket URL using public setter method
  private void setWebsocketURL( String value ) {
    applicationProperties.setWebsocketURL( value );
  }
}
