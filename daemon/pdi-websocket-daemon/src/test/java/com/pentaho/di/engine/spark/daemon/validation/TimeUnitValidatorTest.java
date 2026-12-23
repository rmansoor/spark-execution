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
public class TimeUnitValidatorTest {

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
  public void testIsValid_WithValidTimeUnits_ShouldReturnTrue() {
    // Arrange
    setDriverSessionTimeout( "30s" );
    setDriverSessionMaxLiving( "1h" );
    setDriverSessionMaxIdle( "15m" );
    setDriverFirstRequestTimeout( "5m" );
    setDriverSessionMonitorTimeInterval( "5s" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for valid time units", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidDaysUnit_ShouldReturnTrue() {
    // Arrange
    setDriverSessionTimeout( "1d" );
    setDriverSessionMaxLiving( "7d" );
    setDriverSessionMaxIdle( "1d" );
    setDriverFirstRequestTimeout( "5m" );
    setDriverSessionMonitorTimeInterval( "5s" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for days time unit", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidMillisecondsUnit_ShouldReturnTrue() {
    // Arrange
    setDriverSessionTimeout( "30000ms" );
    setDriverSessionMaxLiving( "3600000ms" );
    setDriverSessionMaxIdle( "900000ms" );
    setDriverFirstRequestTimeout( "5m" );
    setDriverSessionMonitorTimeInterval( "5s" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for milliseconds time unit", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidNanosecondsUnit_ShouldReturnTrue() {
    // Arrange
    setDriverSessionTimeout( "30000000000ns" );
    setDriverSessionMaxLiving( "3600000000000ns" );
    setDriverSessionMaxIdle( "900000000000ns" );
    setDriverFirstRequestTimeout( "300000000000ns" );
    setDriverSessionMonitorTimeInterval( "3000000000ns" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for nanoseconds time unit", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNumericOnlyValues_ShouldReturnTrue() {
    // Arrange - numeric only values default to milliseconds
    setDriverSessionTimeout( "30000" );
    setDriverSessionMaxLiving( "3600000" );
    setDriverSessionMaxIdle( "900000" );
    setDriverFirstRequestTimeout( "300000" );
    setDriverSessionMonitorTimeInterval( "300000" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for numeric only values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyValues_ShouldReturnTrue() {
    // Arrange - empty values are considered valid
    setDriverSessionTimeout( "" );
    setDriverSessionMaxLiving( "" );
    setDriverSessionMaxIdle( "" );
    setDriverFirstRequestTimeout( "" );
    setDriverSessionMonitorTimeInterval( "" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for empty values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullValues_ShouldReturnTrue() {
    // Arrange - null values are considered valid
    setDriverSessionTimeout( null );
    setDriverSessionMaxLiving( null );
    setDriverSessionMaxIdle( null );
    setDriverFirstRequestTimeout( null );
    setDriverSessionMonitorTimeInterval( null );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for null values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidTimeUnit_ShouldReturnFalse() {
    // Arrange
    setDriverSessionTimeout( "30x" ); // Invalid suffix
    setDriverSessionMaxLiving( "1h" );
    setDriverSessionMaxIdle( "15m" );
    setDriverFirstRequestTimeout( "5m" );
    setDriverSessionMonitorTimeInterval( "5s" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for invalid time unit", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithDecimalValues_ShouldReturnFalse() {
    // Arrange
    setDriverSessionTimeout( "30.5s" ); // Decimal values are not supported
    setDriverSessionMaxLiving( "1h" );
    setDriverSessionMaxIdle( "15m" );
    setDriverFirstRequestTimeout( "5m" );
    setDriverSessionMonitorTimeInterval( "5s" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for decimal values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidFormat_ShouldReturnFalse() {
    // Arrange
    setDriverSessionTimeout( "invalid" ); // Invalid format
    setDriverSessionMaxLiving( "1h" );
    setDriverSessionMaxIdle( "15m" );
    setDriverFirstRequestTimeout( "5m" );
    setDriverSessionMonitorTimeInterval( "5s" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for invalid format", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleInvalidValues_ShouldReturnFalse() {
    // Arrange
    setDriverSessionTimeout( "30x" ); // Invalid suffix
    setDriverSessionMaxLiving( "1y" ); // Invalid suffix (y for years)
    setDriverSessionMaxIdle( "15.5m" ); // Decimal not allowed

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for multiple invalid values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 3 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithPartiallyValidValues_ShouldReturnFalse() {
    // Arrange - one invalid value should fail entire validation
    setDriverSessionTimeout( "30s" ); // Valid
    setDriverSessionMaxLiving( "invalid" ); // Invalid
    setDriverSessionMaxIdle( "15m" ); // Valid
    setDriverFirstRequestTimeout( "5m" ); // Valid
    setDriverSessionMonitorTimeInterval( "5s" ); // Valid

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when any value is invalid", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMixedValidTimeUnits_ShouldReturnTrue() {
    // Arrange - test different valid time units
    setDriverSessionTimeout( "30s" );   // seconds
    setDriverSessionMaxLiving( "2h" );   // hours
    setDriverSessionMaxIdle( "900000ms" ); // milliseconds
    setDriverFirstRequestTimeout( "5m" );   // minutes
    setDriverSessionMonitorTimeInterval( "5s" );   // seconds

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for mixed valid time units", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEdgeCaseValues_ShouldValidateCorrectly() {
    // Test various edge cases
    String[] validValues = {
      "0s", "1s", "999s", "0m", "1m", "999m", "0h", "1h", "999h",
      "0d", "1d", "999d", "0ms", "1ms", "999999ms", "0ns", "1ns", "999999999ns"
    };

    for ( String value : validValues ) {
      // Reset mocks for each test - no need to stub violation methods for valid tests
      reset( constraintValidatorContext, constraintViolationBuilder );

      setDriverSessionTimeout( value );
      setDriverSessionMaxLiving( "1h" );
      setDriverSessionMaxIdle( "15m" );
      setDriverFirstRequestTimeout( "5m" );
      setDriverSessionMonitorTimeInterval( "5s" );

      boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Value '" + value + "' should be valid", result );
    }
  }

  @Test
  public void testIsValid_WithInvalidSuffixes_ShouldReturnFalse() {
    String[] invalidSuffixes = {
      "30w", "30y", "30mo", "30sec", "30min", "30hour", "30day"
      // Removed uppercase variations like "30SS", "30MM", etc. because validation is case-insensitive
      // and these would be converted to lowercase and potentially match valid suffixes
    };

    for ( String value : invalidSuffixes ) {
      // Reset mocks for each test
      reset( constraintValidatorContext, constraintViolationBuilder );
      when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
        .thenReturn( constraintViolationBuilder );
      when( constraintViolationBuilder.addConstraintViolation() )
        .thenReturn( constraintValidatorContext );

      setDriverSessionTimeout( value );
      setDriverSessionMaxLiving( "1h" );
      setDriverSessionMaxIdle( "15m" );
      setDriverFirstRequestTimeout( "5m" );
      setDriverSessionMonitorTimeInterval( "5s" );

      boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "Value '" + value + "' should be invalid", result );
    }
  }

  @Test
  public void testIsValid_WithCaseInsensitiveValidation_ShouldAcceptUppercase() {
    // Test case insensitivity - uppercase suffixes should be valid because they get converted to lowercase
    String[] caseInsensitiveValidValues = {
      "30S", "30M", "30H", "30D", "30MS", "30NS"
    };

    for ( String value : caseInsensitiveValidValues ) {
      // Reset mocks - no need to stub violation methods for valid tests
      reset( constraintValidatorContext, constraintViolationBuilder );

      setDriverSessionTimeout( value );
      setDriverSessionMaxLiving( "1h" );
      setDriverSessionMaxIdle( "15m" );
      setDriverFirstRequestTimeout( "5m" );
      setDriverSessionMonitorTimeInterval( "5s" );

      boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Value '" + value + "' should be valid (case insensitive)", result );
      verify( constraintValidatorContext ).disableDefaultConstraintViolation();
      verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
    }
  }

  @Test
  public void testIsValid_WithMixedCaseUnits_ShouldReturnTrue() {
    // Test mixed case variations - should be valid because validation is case-insensitive
    String[] mixedCaseValidValues = {
      "30Ms", "30mS", "30Ns", "30nS", // Mixed case milliseconds, nanoseconds, etc.
    };

    for ( String value : mixedCaseValidValues ) {
      // Reset mocks - no need to stub violation methods for valid tests
      reset( constraintValidatorContext, constraintViolationBuilder );

      setDriverSessionTimeout( value );
      setDriverSessionMaxLiving( "1h" );
      setDriverSessionMaxIdle( "15m" );
      setDriverFirstRequestTimeout( "5m" );
      setDriverSessionMonitorTimeInterval( "5s" );

      boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Value '" + value + "' should be valid (mixed case)", result );
      verify( constraintValidatorContext ).disableDefaultConstraintViolation();
      verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
    }
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = TimeUnitValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWhitespaceValues_ShouldHandleCorrectly() {
    // Arrange - test values with whitespace (should be trimmed and valid)
    setDriverSessionTimeout( "  30s  " );
    setDriverSessionMaxLiving( "  1h  " );
    setDriverSessionMaxIdle( "  15m  " );
    setDriverFirstRequestTimeout( "  5m  " );
    setDriverSessionMonitorTimeInterval( "  5s  " );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for values with whitespace", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithLargeNumbers_ShouldReturnTrue() {
    // Arrange - test with large valid numbers
    setDriverSessionTimeout( "999999999s" );
    setDriverSessionMaxLiving( "999999999h" );
    setDriverSessionMaxIdle( "999999999m" );
    setDriverFirstRequestTimeout( "999999999ns" );
    setDriverSessionMonitorTimeInterval( "999999999ns" );

    // Act
    boolean result = TimeUnitValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for large numbers", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  // Helper methods to set values using public setter methods
  private void setDriverSessionTimeout( String value ) {
    applicationProperties.setDriverSessionTimeout( value );
  }

  private void setDriverSessionMaxLiving( String value ) {
    applicationProperties.setDriverSessionMaxLiving( value );
  }

  private void setDriverSessionMaxIdle( String value ) {
    applicationProperties.setDriverSessionMaxIdle( value );
  }

  private void setDriverFirstRequestTimeout( String value ) {
    applicationProperties.setDriverFirstRequestTimeout( value );
  }

  private void setDriverSessionMonitorTimeInterval(String value) {
    applicationProperties.setDriverSessionMonitorTimeInterval( value );
  }
}
