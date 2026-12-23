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

import java.io.File;
import java.io.IOException;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.lenient;

@RunWith( MockitoJUnitRunner.class )
public class SSLValidatorTest {

  @Mock
  private ConstraintValidatorContext constraintValidatorContext;

  @Mock
  private ConstraintValidatorContext.ConstraintViolationBuilder constraintViolationBuilder;

  @Mock
  private MessageLoader messageLoader;

  private ApplicationProperties applicationProperties;

  private File tempKeyStoreFile;

  @Before
  public void setUp() throws IOException {
    applicationProperties = new ApplicationProperties();

    // Setup mock behavior using lenient() to avoid unnecessary stubbing exceptions
    lenient().when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
      .thenReturn( constraintViolationBuilder );
    lenient().when( constraintViolationBuilder.addConstraintViolation() )
      .thenReturn( constraintValidatorContext );

    // Setup message loader mock
    lenient().when( messageLoader.get( anyString() ) ).thenReturn( "Test message" );
    lenient().when( messageLoader.get( anyString(), anyString() ) ).thenReturn( "Test message with param" );
    lenient().when( messageLoader.get( anyString(), anyString(), anyString() ) ).thenReturn( "Test message with params" );

    // Create a temporary keystore file for testing
    tempKeyStoreFile = File.createTempFile( "test-keystore", ".jks" );
    tempKeyStoreFile.deleteOnExit();
  }

  @Test
  public void testIsValid_WithSslDisabled_ShouldReturnTrue() {
    // Arrange
    setSslEnabled( false );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid when SSL is disabled", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidSslConfiguration_ShouldReturnTrue() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );
    setWebsocketURL( "wss://localhost:8443/websocket" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid with proper SSL configuration", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMissingPort_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( -1 );
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when SSL port is -1", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidPort_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 70000 ); // Invalid port > 65535
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with port > 65535", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNegativePort_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( -5 ); // Invalid negative port other than -1
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with negative port other than -1", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMissingKeyStorePath_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( null );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when keystore path is missing", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyKeyStorePath_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( "" );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when keystore path is empty", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNonExistentKeyStorePath_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( "/non/existent/path/keystore.jks" );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when keystore path does not exist", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMissingKeyStoreType_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( null );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when keystore type is missing", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyKeyStoreType_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when keystore type is empty", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMissingCertType_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( null );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when certificate type is missing", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyCertType_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( "" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when certificate type is empty", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleErrors_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( -1 ); // Missing port
    setSslKeyStorePath( null ); // Missing keystore path
    setKeyStoreType( "" ); // Empty keystore type
    setCertType( null ); // Missing cert type

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with multiple configuration errors", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 4 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidPortRange_ShouldReturnTrue() {
    // Test various valid port numbers
    int[] validPorts = { 0, 1, 80, 443, 8080, 8443, 65535 };

    for ( int port : validPorts ) {
      setSslEnabled( true );
      setSslServerPort( port );
      setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
      setKeyStoreType( "JKS" );
      setCertType( "RSA" );

      boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Port " + port + " should be valid", result );
      verify( constraintValidatorContext, atLeast( 1 ) ).disableDefaultConstraintViolation();
      verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
    }
  }

  @Test
  public void testIsValid_WithBothSecureAndUnsecurePorts_ShouldReturnTrue() {
    // Arrange - This should only generate a warning, not fail validation
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setHttpPort( 8080 ); // Both secure and unsecure ports enabled
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid even with both secure and unsecure ports (warning only)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNonWssWebsocketURL_ShouldReturnTrue() {
    // Arrange - This should only generate a warning, not fail validation
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );
    setWebsocketURL( "ws://localhost:8080/websocket" ); // HTTP instead of HTTPS

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid even with non-wss websocket URL (warning only)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithDifferentKeyStoreTypes_ShouldReturnTrue() {
    // Test various keystore types
    String[] keyStoreTypes = { "JKS", "PKCS12", "PKCS11", "BKS" };

    for ( String keyStoreType : keyStoreTypes ) {
      setSslEnabled( true );
      setSslServerPort( 8443 );
      setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
      setKeyStoreType( keyStoreType );
      setCertType( "RSA" );

      boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "KeyStore type '" + keyStoreType + "' should be valid", result );
      verify( constraintValidatorContext, atLeast( 1 ) ).disableDefaultConstraintViolation();
      verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
    }
  }

  @Test
  public void testIsValid_WithDifferentCertTypes_ShouldReturnTrue() {
    // Test various certificate types
    String[] certTypes = { "RSA", "DSA", "EC", "ECDSA" };

    for ( String certType : certTypes ) {
      setSslEnabled( true );
      setSslServerPort( 8443 );
      setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
      setKeyStoreType( "JKS" );
      setCertType( certType );

      boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Certificate type '" + certType + "' should be valid", result );
      verify( constraintValidatorContext, atLeast( 1 ) ).disableDefaultConstraintViolation();
      verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
    }
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = SSLValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWhitespaceKeyStorePath_ShouldReturnFalse() {
    // Arrange
    setSslEnabled( true );
    setSslServerPort( 8443 );
    setSslKeyStorePath( "   " ); // Whitespace only
    setKeyStoreType( "JKS" );
    setCertType( "RSA" );

    // Act
    boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when keystore path is whitespace only", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, atLeast( 1 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidWebsocketURLs_ShouldReturnTrue() {
    // Test various valid websocket URLs
    String[] validWebsocketURLs = {
      "wss://localhost:8443/websocket",
      "wss://example.com:443/ws",
      "wss://192.168.1.1:8443/socket"
    };

    for ( String websocketURL : validWebsocketURLs ) {

      setSslEnabled( true );
      setSslServerPort( 8443 );
      setSslKeyStorePath( tempKeyStoreFile.getAbsolutePath() );
      setKeyStoreType( "JKS" );
      setCertType( "RSA" );
      setWebsocketURL( websocketURL );

      boolean result = SSLValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "WebSocket URL '" + websocketURL + "' should be valid", result );
      verify( constraintValidatorContext, atLeast( 1 ) ).disableDefaultConstraintViolation();
      verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
    }
  }

  // Helper methods to set values using public setter methods
  private void setSslEnabled( boolean value ) {
    applicationProperties.setSslEnabled( value );
  }

  private void setSslServerPort( int value ) {
    applicationProperties.setSslServerPort( value );
  }

  private void setSslKeyStorePath( String value ) {
    applicationProperties.setSslKeyStorePath( value );
  }

  private void setKeyStoreType( String value ) {
    applicationProperties.setKeyStoreType( value );
  }

  private void setCertType( String value ) {
    applicationProperties.setCertType( value );
  }

  private void setWebsocketURL( String value ) {
    applicationProperties.setWebsocketURL( value );
  }

  private void setHttpPort( int value ) {
    applicationProperties.setHttpPort( value );
  }
}
