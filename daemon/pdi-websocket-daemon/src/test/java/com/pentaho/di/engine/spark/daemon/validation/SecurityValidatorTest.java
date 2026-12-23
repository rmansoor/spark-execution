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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class SecurityValidatorTest {

  @Mock
  private ConstraintValidatorContext constraintValidatorContext;

  @Mock
  private ConstraintValidatorContext.ConstraintViolationBuilder constraintViolationBuilder;

  @Mock
  private MessageLoader messageLoader;

  private ApplicationProperties applicationProperties;

  private File tempKeytabFile;

  @Before
  public void setUp() throws IOException {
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

    // Create temporary files for testing
    tempKeytabFile = File.createTempFile( "test", ".keytab" );
    tempKeytabFile.deleteOnExit();
  }

  // Main Kerberos Configuration Tests

  @Test
  public void testIsValid_WithNoKerberosConfiguration_ShouldReturnTrue() {
    // Arrange - no kerberos configuration set

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid with no Kerberos configuration", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidMainKerberosConfiguration_ShouldReturnTrue() {
    // Arrange
    setKeytab( tempKeytabFile.getAbsolutePath() );
    setKerberosPrincipal( "user@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid with complete main Kerberos configuration", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidKeytabPath_ShouldReturnFalse() {
    // Arrange
    setKeytab( "/invalid/path/user.keytab" );
    setKerberosPrincipal( "user@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with non-existent keytab path", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithKeytabButNoPrincipal_ShouldReturnFalse() {
    // Arrange
    setKeytab( tempKeytabFile.getAbsolutePath() );
    setKerberosPrincipal( null );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with keytab but no principal", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithPrincipalButNoKeytab_ShouldReturnFalse() {
    // Arrange
    setKeytab( null );
    setKerberosPrincipal( "user@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with principal but no keytab", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyKeytab_ShouldReturnFalse() {
    // Arrange
    setKeytab( "" );
    setKerberosPrincipal( "user@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with empty keytab", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyPrincipal_ShouldReturnFalse() {
    // Arrange
    setKeytab( tempKeytabFile.getAbsolutePath() );
    setKerberosPrincipal( "" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with empty principal", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  // HTTP Security Kerberos Configuration Tests

  @Test
  public void testIsValid_WithValidHttpSecurityKerberos_ShouldReturnTrue() {
    // Arrange
    setHttpSecurityKeytabLocation( tempKeytabFile.getAbsolutePath() );
    setHttpSecurityPrincipal( "http@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid with complete HTTP security Kerberos configuration", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithHttpSecurityKeytabButNoPrincipal_ShouldReturnFalse() {
    // Arrange
    setHttpSecurityKeytabLocation( tempKeytabFile.getAbsolutePath() );
    setHttpSecurityPrincipal( null );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with HTTP keytab but no principal", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithHttpSecurityPrincipalButNoKeytab_ShouldReturnFalse() {
    // Arrange
    setHttpSecurityKeytabLocation( null );
    setHttpSecurityPrincipal( "http@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with HTTP principal but no keytab", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidHttpSecurityKeytabPath_ShouldReturnFalse() {
    // Arrange
    setHttpSecurityKeytabLocation( "/invalid/path/http.keytab" );
    setHttpSecurityPrincipal( "http@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with non-existent HTTP keytab path", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  // Driver Security Kerberos Configuration Tests

  @Test
  public void testIsValid_WithValidDriverSecurityKerberos_ShouldReturnTrue() {
    // Arrange
    setDriverSecurityKeytabLocation( tempKeytabFile.getAbsolutePath() );
    setDriverSecurityPrincipal( "driver@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid with complete driver security Kerberos configuration", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithDriverSecurityKeytabButNoPrincipal_ShouldReturnFalse() {
    // Arrange
    setDriverSecurityKeytabLocation( tempKeytabFile.getAbsolutePath() );
    setDriverSecurityPrincipal( null );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with driver keytab but no principal", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithDriverSecurityPrincipalButNoKeytab_ShouldReturnFalse() {
    // Arrange
    setDriverSecurityKeytabLocation( null );
    setDriverSecurityPrincipal( "driver@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with driver principal but no keytab", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidDriverSecurityKeytabPath_ShouldReturnFalse() {
    // Arrange
    setDriverSecurityKeytabLocation( "/invalid/path/driver.keytab" );
    setDriverSecurityPrincipal( "driver@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with non-existent driver keytab path", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  // Combined Configuration Tests

  @Test
  public void testIsValid_WithAllValidSecurityConfigurations_ShouldReturnTrue() {
    // Arrange - All Kerberos configurations
    setKeytab( tempKeytabFile.getAbsolutePath() );
    setKerberosPrincipal( "user@REALM.COM" );
    setHttpSecurityKeytabLocation( tempKeytabFile.getAbsolutePath() );
    setHttpSecurityPrincipal( "http@REALM.COM" );
    setDriverSecurityKeytabLocation( tempKeytabFile.getAbsolutePath() );
    setDriverSecurityPrincipal( "driver@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid with all security configurations properly set", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleViolations_ShouldReturnFalse() {
    // Arrange - Multiple invalid configurations
    setKeytab( "/invalid/path/user.keytab" );
    setKerberosPrincipal( "user@REALM.COM" );
    setHttpSecurityKeytabLocation( "/invalid/path/http.keytab" );
    setHttpSecurityPrincipal( "http@REALM.COM" );
    setDriverSecurityKeytabLocation( "/invalid/path/driver.keytab" );
    setDriverSecurityPrincipal( "driver@REALM.COM" );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with multiple violations", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 3 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMixedValidAndInvalidConfigurations_ShouldReturnFalse() {
    // Arrange - Mix of valid and invalid configurations
    setKeytab( tempKeytabFile.getAbsolutePath() );
    setKerberosPrincipal( "user@REALM.COM" );
    setHttpSecurityKeytabLocation( "/invalid/path/http.keytab" );
    setHttpSecurityPrincipal( "http@REALM.COM" );
    setDriverSecurityKeytabLocation( tempKeytabFile.getAbsolutePath() );
    setDriverSecurityPrincipal( null );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with mixed valid and invalid configurations", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 2 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithPartialMainKerberosConfiguration_ShouldReturnFalse() {
    // Test various partial configurations
    String[][] partialConfigs = {
      { tempKeytabFile.getAbsolutePath(), null },
      { tempKeytabFile.getAbsolutePath(), "" },
      { null, "user@REALM.COM" },
      { "", "user@REALM.COM" }
    };

    for ( String[] config : partialConfigs ) {
      // Reset for each test
      applicationProperties = new ApplicationProperties();
      reset( constraintValidatorContext, constraintViolationBuilder );
      when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
        .thenReturn( constraintViolationBuilder );
      when( constraintViolationBuilder.addConstraintViolation() )
        .thenReturn( constraintValidatorContext );

      setKeytab( config[0] );
      setKerberosPrincipal( config[1] );

      boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "Should be invalid with partial configuration: keytab='" + config[0] + "', principal='" + config[1] + "'", result );
    }
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = SecurityValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWhitespaceOnlyValues_ShouldReturnFalse() {
    // Arrange
    setKeytab( "   " );
    setKerberosPrincipal( "  \t  " );

    // Act
    boolean result = SecurityValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid with whitespace-only values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 2 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  // Helper methods to set values using public setter methods


  private void setKeytab( String value ) {
    applicationProperties.setKeytab( value );
  }

  private void setKerberosPrincipal( String value ) {
    applicationProperties.setKerberosPrincipal( value );
  }

  private void setHttpSecurityKeytabLocation( String value ) {
    applicationProperties.setHttpSecurityKeytabLocation( value );
  }

  private void setHttpSecurityPrincipal( String value ) {
    applicationProperties.setHttpSecurityPrincipal( value );
  }

  private void setDriverSecurityKeytabLocation( String value ) {
    applicationProperties.setDriverSecurityKeytabLocation( value );
  }

  private void setDriverSecurityPrincipal( String value ) {
    applicationProperties.setDriverSecurityPrincipal( value );
  }
}
