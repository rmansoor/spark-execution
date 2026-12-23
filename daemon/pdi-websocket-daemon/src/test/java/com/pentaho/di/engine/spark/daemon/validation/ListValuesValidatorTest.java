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
public class ListValuesValidatorTest {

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
  public void testIsValid_WithValidLocalSparkMaster_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "local" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'local' spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidLocalSparkMasterWithCores_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "local[4]" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'local[4]' spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidLocalSparkMasterWithWildcard_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "local[*]" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'local[*]' spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidYarnSparkMaster_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'yarn' spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidClientDeployMode_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "yarn" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'client' deploy mode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidClusterDeployMode_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'cluster' deploy mode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidSparkMaster_ShouldReturnFalse() {
    // Arrange
    setSparkMaster( "invalid-master" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for 'invalid-master' spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidSparkDeployMode_ShouldReturnFalse() {
    // Arrange
    setSparkMaster( "yarn" );
    setSparkDeployMode( "invalid-mode" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for 'invalid-mode' deploy mode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkMaster_ShouldReturnFalse() {
    // Arrange
    setSparkMaster( null );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkMaster_ShouldReturnFalse() {
    // Arrange
    setSparkMaster( "" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithBothInvalidValues_ShouldReturnFalse() {
    // Arrange
    setSparkMaster( "invalid-master" );
    setSparkDeployMode( "invalid-mode" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for both invalid values", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 2 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithBasicLocalPatterns_ShouldValidateCorrectly() {
    // Test basic valid local patterns
    String[] validLocalPatterns = {
      "local",
      "local[4]",
      "local[*]"
    };

    for ( String pattern : validLocalPatterns ) {
      setSparkMaster( pattern );
      setSparkDeployMode( "client" );

      boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertTrue( "Pattern '" + pattern + "' should be valid", result );
    }

    // Test basic invalid local patterns
    String[] invalidLocalPatterns = {
      "local[]",
      "localx"
    };

    // Reset mocks for invalid patterns test
    reset( constraintValidatorContext, constraintViolationBuilder );
    when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
      .thenReturn( constraintViolationBuilder );
    when( constraintViolationBuilder.addConstraintViolation() )
      .thenReturn( constraintValidatorContext );

    for ( String pattern : invalidLocalPatterns ) {
      setSparkMaster( pattern );
      setSparkDeployMode( "client" );

      boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
      assertFalse( "Pattern '" + pattern + "' should be invalid", result );
    }
  }


  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = ListValuesValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkDeployMode_ShouldReturnFalse() {
    // Arrange
    setSparkMaster( "yarn" );
    setSparkDeployMode( null );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for null deploy mode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkDeployMode_ShouldReturnFalse() {
    // Arrange
    setSparkMaster( "yarn" );
    setSparkDeployMode( "" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for empty deploy mode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidKubernetesSparkMaster_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "k8s://kubernetes.default.svc.cluster.local:443" );
    setSparkDeployMode( "cluster" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for 'k8s://' spark master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidKubernetesSparkMaster_ShouldReturnFalse() {
    // Arrange - Testing basic invalid k8s URL
    setSparkMaster( "k8sx://random-host.com:9099" ); // Missing ports and hostname
    setSparkDeployMode( "cluster" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for k8s URL missing port", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidSparkStandaloneSparkMaster_ShouldReturnFalse() {
    // Arrange - Testing basic invalid spark:// URL
    setSparkMaster( "spark://localhost" ); // Missing port
    setSparkDeployMode( "client" );

    // Act
    boolean result = ListValuesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for spark URL missing port", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  // Helper methods to set values using public setter methods
  private void setSparkMaster( String value ) {
    applicationProperties.setSparkMaster( value );
  }

  private void setSparkDeployMode( String value ) {
    applicationProperties.setSparkDeployMode( value );
  }
}
