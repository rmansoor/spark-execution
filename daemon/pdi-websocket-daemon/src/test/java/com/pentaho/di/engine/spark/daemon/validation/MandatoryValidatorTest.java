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
public class MandatoryValidatorTest {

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
  public void testIsValid_WithAllValidMandatoryFields_ShouldReturnTrue() {
    // Arrange
    setAllMandatoryFields();

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid when all mandatory fields are set", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullWebsocketURL_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setWebsocketURL( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null websocketURL", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyWebsocketURL_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setWebsocketURL( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty websocketURL", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullHadoopUser_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setHadoopUser( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null hadoopUser", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptyHadoopUser_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setHadoopUser( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty hadoopUser", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkHome_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkHome( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkHome", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkHome_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkHome( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkHome", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkMaster_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkMaster( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkMaster", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkMaster_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkMaster( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkMaster", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkDeployMode_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkDeployMode( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkDeployMode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkDeployMode_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkDeployMode( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkDeployMode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkApp_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkApp( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkApp", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkApp_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkApp( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkApp", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkAppJar_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkAppJar( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkAppJar", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkAppJar_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkAppJar( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkAppJar", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkAppClass_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkAppClass( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkAppClass", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkAppClass_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkAppClass( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkAppClass", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkDriverMemory_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkDriverMemory( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkDriverMemory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkDriverMemory_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkDriverMemory( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkDriverMemory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkExecutorMemory_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkExecutorMemory( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null sparkExecutorMemory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkExecutorMemory_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setSparkExecutorMemory( "" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty sparkExecutorMemory", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleMissingFields_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setWebsocketURL( null );
    applicationProperties.setHadoopUser( "" );
    applicationProperties.setSparkHome( null );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when multiple mandatory fields are missing", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 3 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithWhitespaceOnlyFields_ShouldReturnFalse() {
    // Arrange
    setAllMandatoryFields();
    applicationProperties.setWebsocketURL( "   " );
    applicationProperties.setHadoopUser( "\t" );
    applicationProperties.setSparkHome( "\n" );

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for whitespace-only fields", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 3 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = MandatoryValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithPartialValidFields_ShouldReturnFalse() {
    // Arrange - set only some mandatory fields
    applicationProperties.setWebsocketURL( "ws://localhost:8080" );
    applicationProperties.setHadoopUser( "testUser" );
    applicationProperties.setSparkHome( "/spark/home" );
    // Leave other mandatory fields as null

    // Act
    boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when only some mandatory fields are set", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 7 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidFieldsButOneEmpty_ShouldValidateIndividualFields() {
    // Test each field individually to ensure proper validation
    applicationProperties.setSparkAppJar( "/path/to/engine.jar" );
    String[] testCases = {
      "websocketURL", "hadoopUser", "sparkHome", "sparkMaster", "sparkDeployMode",
      "sparkApp", "sparkAppClass", "sparkDriverMemory", "sparkExecutorMemory"
    };

    for ( String field : testCases ) {
      // Reset mocks for each test case
      reset( constraintValidatorContext, constraintViolationBuilder );
      when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
        .thenReturn( constraintViolationBuilder );
      when( constraintViolationBuilder.addConstraintViolation() )
        .thenReturn( constraintValidatorContext );

      // Set all fields valid, then make one field invalid
      setAllMandatoryFields();
      setFieldToEmpty( field );

      boolean result = MandatoryValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "Field '" + field + "' should cause validation to fail when empty", result );
    }
  }

  // Helper methods to set values using public setter methods
  private void setAllMandatoryFields() {
    applicationProperties.setWebsocketURL( "ws://localhost:8080" );
    applicationProperties.setHadoopUser( "testUser" );
    applicationProperties.setSparkHome( "/spark/home" );
    applicationProperties.setSparkMaster( "yarn" );
    applicationProperties.setSparkDeployMode( "cluster" );
    applicationProperties.setSparkApp( "/path/to/app-home" );
    applicationProperties.setSparkAppJar( "/path/to/app-home/pdi-spark-driver.jar" );
    applicationProperties.setSparkAppClass( "com.example.App" );
    applicationProperties.setSparkDriverMemory( "1g" );
    applicationProperties.setSparkExecutorMemory( "2g" );
  }

  private void setFieldToEmpty( String fieldName ) {
    switch ( fieldName ) {
      case "websocketURL":
        applicationProperties.setWebsocketURL( "" );
        break;
      case "hadoopUser":
        applicationProperties.setHadoopUser( "" );
        break;
      case "sparkHome":
        applicationProperties.setSparkHome( "" );
        break;
      case "sparkMaster":
        applicationProperties.setSparkMaster( "" );
        break;
      case "sparkDeployMode":
        applicationProperties.setSparkDeployMode( "" );
        break;
      case "sparkApp":
        applicationProperties.setSparkApp( "" );
        break;
      case "sparkAppJar":
        applicationProperties.setSparkAppJar( "" );
        break;
      case "sparkAppClass":
        applicationProperties.setSparkAppClass( "" );
        break;
      case "sparkDriverMemory":
        applicationProperties.setSparkDriverMemory( "" );
        break;
      case "sparkExecutorMemory":
        applicationProperties.setSparkExecutorMemory( "" );
        break;
    }
  }
}
