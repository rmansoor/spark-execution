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
public class MemSizeValidatorTest {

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
  public void testIsValid_WithValidDriverMemory_ShouldReturnTrue() {
    // Arrange
    setSparkDriverMemory( "1g" );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for '1g' driver memory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidExecutorMemory_ShouldReturnTrue() {
    // Arrange
    setSparkExecutorMemory( "2G" );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for '2G' executor memory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidMemorySizePatterns_ShouldReturnTrue() {
    // Test various valid memory size patterns
    String[] validMemorySizes = {
      "1g", "2G", "512m", "1024M", "2048k", "4096K", "1t", "2T",
      "1gb", "2GB", "512mb", "1024MB", "2048kb", "4096KB", "1tb", "2TB",
      "100", "1000", "10000"
    };

    for ( String memorySize : validMemorySizes ) {
      // Reset for each test
      setUp();

      setSparkDriverMemory( memorySize );

      boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Memory size '" + memorySize + "' should be valid", result );
    }
  }

  @Test
  public void testIsValid_WithInvalidDriverMemory_ShouldReturnFalse() {
    // Arrange
    setSparkDriverMemory( "invalid-memory" );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for 'invalid-memory' driver memory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidExecutorMemory_ShouldReturnFalse() {
    // Arrange
    setSparkExecutorMemory( "1.5g" );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for '1.5g' executor memory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidMemorySizePatterns_ShouldReturnFalse() {
    // Test various invalid memory size patterns
    String[] invalidMemorySizes = {
      "1.5g", "2.0G", "512.5m", "abc", "1x", "2y",
      "1gg", "2GM", "512mk", "1gb2", "g1", "m512", "1 g", "2 G"
    };

    for ( String memorySize : invalidMemorySizes ) {
      // Reset mocks
      reset( constraintValidatorContext, constraintViolationBuilder );
      when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
        .thenReturn( constraintViolationBuilder );
      when( constraintViolationBuilder.addConstraintViolation() )
        .thenReturn( constraintValidatorContext );

      setSparkDriverMemory( memorySize );

      boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "Memory size '" + memorySize + "' should be invalid", result );
    }
  }

  @Test
  public void testIsValid_WithEmptyMemoryValues_ShouldReturnTrue() {
    // Arrange - empty values should be considered valid (optional fields)
    setSparkDriverMemory( "" );
    setSparkExecutorMemory( "" );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for empty memory values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullMemoryValues_ShouldReturnTrue() {
    // Arrange - null values should be considered valid (optional fields)
    setSparkDriverMemory( null );
    setSparkExecutorMemory( null );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for null memory values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleInvalidValues_ShouldReturnFalse() {
    // Arrange
    setSparkDriverMemory( "invalid-driver" );
    setSparkExecutorMemory( "invalid-executor" );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for multiple invalid values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 2 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMixedValidAndInvalidValues_ShouldReturnFalse() {
    // Arrange
    setSparkDriverMemory( "1g" ); // valid
    setSparkExecutorMemory( "invalid-executor" ); // invalid

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when any field is invalid", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 1 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithCaseSensitivity_ShouldValidateCorrectly() {
    // Test case sensitivity - should be case insensitive for units
    String[] validCaseVariations = {
      "1g", "1G", "512m", "512M", "2048k", "2048K", "1t", "1T",
      "1gb", "1GB", "512mb", "512MB", "2048kb", "2048KB", "1tb", "1TB"
    };

    for ( String memorySize : validCaseVariations ) {
      // Reset for each test
      setUp();

      setSparkDriverMemory( memorySize );

      boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Memory size '" + memorySize + "' should be valid (case insensitive)", result );
    }
  }

  @Test
  public void testIsValid_WithMixedCaseUnits_ShouldReturnTrue() {
    // Test mixed case variations - should be valid because validation is case-insensitive
    String[] mixedCaseValidValues = {
      "512Mb", "512mB", "1Gb", "1gB", "2Tb", "2tB", "256Kb", "256kB", // Mixed case variations
      "1024mB", "2048Mb", "4gB", "8Gb", "16tB", "32Tb", "512kB", "1024Kb"
    };

    for ( String value : mixedCaseValidValues ) {
      // Reset mocks - no need to stub violation methods for valid tests
      reset( constraintValidatorContext, constraintViolationBuilder );

      setSparkDriverMemory( value );
      setSparkExecutorMemory( "1g" ); // Keep other value valid

      boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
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
    boolean result = MemSizeValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWhitespaceMemoryValues_ShouldValidateCorrectly() {
    // Arrange - whitespace should be trimmed and validated
    setSparkDriverMemory( "  1g  " );
    setSparkExecutorMemory( " 512m " );

    // Act
    boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for memory values with whitespace", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithLargeMemoryValues_ShouldValidateCorrectly() {
    // Test with large memory values
    String[] largeMemoryValues = {
      "999999999999g", "999999999999G", "999999999999t", "999999999999T"
    };

    for ( String memorySize : largeMemoryValues ) {
      // Reset for each test
      setUp();

      setSparkDriverMemory( memorySize );

      boolean result = MemSizeValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Large memory size '" + memorySize + "' should be valid", result );
    }
  }

  // Helper methods to set values using public setter methods
  private void setSparkDriverMemory( String value ) {
    applicationProperties.setSparkDriverMemory( value );
  }

  private void setSparkExecutorMemory( String value ) {
    applicationProperties.setSparkExecutorMemory( value );
  }
}
