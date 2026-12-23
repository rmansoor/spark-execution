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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class PortValidatorTest {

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
  public void testIsValid_WithValidPorts_ShouldReturnTrue() {
    // Arrange
    setHttpPort( 8080 );
    setDriverDebugPort( 5005 );
    setExecutorDebugPort( 5006 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for valid port numbers", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithDisabledPorts_ShouldReturnTrue() {
    // Arrange
    setHttpPort( -1 );
    setDriverDebugPort( -1 );
    setExecutorDebugPort( -1 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for disabled ports (-1)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithZeroPorts_ShouldReturnTrue() {
    // Arrange
    setHttpPort( 0 );
    setDriverDebugPort( 0 );
    setExecutorDebugPort( 0 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for port 0", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMaxValidPorts_ShouldReturnTrue() {
    // Arrange
    setHttpPort( 65535 );
    setDriverDebugPort( 65535 );
    setExecutorDebugPort( 65535 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for maximum valid port (65535)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidHttpPort_ShouldReturnFalse() {
    // Arrange
    setHttpPort( 65536 );
    setDriverDebugPort( 5005 );
    setExecutorDebugPort( 5006 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for HTTP port exceeding maximum", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidDriverDebugPort_ShouldReturnFalse() {
    // Arrange
    setHttpPort( 8080 );
    setDriverDebugPort( -2 );
    setExecutorDebugPort( 5006 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for driver debug port less than -1", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidExecutorDebugPort_ShouldReturnFalse() {
    // Arrange
    setHttpPort( 8080 );
    setDriverDebugPort( 5005 );
    setExecutorDebugPort( 65536 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for executor debug port exceeding maximum", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleInvalidPorts_ShouldReturnFalse() {
    // Arrange
    setHttpPort( -2 );
    setDriverDebugPort( 65536 );
    setExecutorDebugPort( 65537 );

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for multiple invalid ports", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 3 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidPortRangeBoundaries_ShouldValidateCorrectly() {
    // Test edge cases at port range boundaries
    int[] validPorts = { -1, 0, 1, 80, 443, 8080, 65534, 65535 };

    for ( int port : validPorts ) {
      setHttpPort( port );
      setDriverDebugPort( port );
      setExecutorDebugPort( port );

      boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Port " + port + " should be valid", result );
    }
  }

  @Test
  public void testIsValid_WithInvalidPortRangeBoundaries_ShouldValidateCorrectly() {
    // Test edge cases outside valid port range
    int[] invalidPorts = { -2, -10, 65536, 65537, 100000 };

    for ( int port : invalidPorts ) {
      // Reset the application properties for each test
      applicationProperties = new ApplicationProperties();

      setHttpPort( port );
      setDriverDebugPort( 5005 ); // Set valid values for other ports
      setExecutorDebugPort( 5006 );

      boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "Port " + port + " should be invalid", result );
    }
  }

  @Test
  public void testIsValid_WithMixedValidAndInvalidPorts_ShouldReturnFalse() {
    // Arrange - mix of valid and invalid ports
    setHttpPort( 8080 );        // valid
    setDriverDebugPort( -2 );   // invalid
    setExecutorDebugPort( 5006 ); // valid

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when any port is invalid", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = PortValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWellKnownPorts_ShouldReturnTrue() {
    // Test with well-known port numbers
    setHttpPort( 80 );    // HTTP
    setDriverDebugPort( 443 );  // HTTPS
    setExecutorDebugPort( 22 );   // SSH

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for well-known ports", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithHighRangePorts_ShouldReturnTrue() {
    // Test with ports in the high range
    setHttpPort( 49152 );   // Start of dynamic/private port range
    setDriverDebugPort( 60000 );
    setExecutorDebugPort( 65535 ); // Maximum valid port

    // Act
    boolean result = PortValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for high range ports", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  // Helper methods to set values using public setter methods
  private void setHttpPort( int value ) {
    applicationProperties.setHttpPort( value );
  }

  private void setDriverDebugPort( int value ) {
    applicationProperties.setDriverDebugPort( value );
  }

  private void setExecutorDebugPort( int value ) {
    applicationProperties.setExecutorDebugPort( value );
  }
}
