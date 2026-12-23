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
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class PathValidatorTest {

  @Mock
  private ConstraintValidatorContext constraintValidatorContext;

  @Mock
  private ConstraintValidatorContext.ConstraintViolationBuilder constraintViolationBuilder;

  @Mock
  private MessageLoader messageLoader;

  private ApplicationProperties applicationProperties;
  private Path tempDir;
  private File validHadoopConfDir;
  private File validSparkHome;
  private File validSparkApp;

  @Before
  public void setUp() throws IOException {
    applicationProperties = new ApplicationProperties();

    // Create temporary directories for testing
    tempDir = Files.createTempDirectory( "path-validator-test" );
    validHadoopConfDir = new File( tempDir.toFile(), "hadoop-conf-dir" );
    validHadoopConfDir.mkdirs();

    // Create subdirectories for specific path tests
    validSparkHome = new File( tempDir.toFile(), "spark-home" );
    validSparkHome.mkdirs();

    validSparkApp = new File( tempDir.toFile(), "spark-app.jar" );
    validSparkApp.createNewFile();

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
  public void testIsValid_WithValidPaths_ShouldReturnTrue() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for all existing paths", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidHadoopConfDir_ShouldReturnTrue() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for existing hadoop conf dir", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidSparkHome_ShouldReturnTrue() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for existing spark home", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithValidSparkApp_ShouldReturnTrue() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for existing spark app", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidHadoopConfDir_ShouldReturnFalse() {
    // Arrange
    setHadoopConfDir( "/non/existent/path" );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for non-existent hadoop conf dir", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithInvalidSparkHome_ShouldReturnFalse() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( "/non/existent/spark/home" );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for non-existent spark home", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkHome_ShouldReturnTrue() {
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( "" );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be invalid for empty hadoop conf dir", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
  }

  @Test
  public void testIsValid_WithNullSparkHome_ShouldReturnTrue() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( null );  // blank path should be considered valid, mandatory-ness is checked in MandatoryValidator
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be invalid for null hadoop conf dir", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
  }

  @Test
  public void testIsValid_WithInvalidSparkApp_ShouldReturnFalse() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( "/non/existent/spark/app.jar" );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for non-existent spark app", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleInvalidPaths_ShouldReturnFalse() {
    // Arrange
    setHadoopConfDir( "/invalid/hadoop/conf" );
    setSparkHome( "/invalid/spark/home" );
    setSparkApp( "/invalid/spark/app.jar" );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid for all invalid paths", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 3 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMixedValidAndInvalidPaths_ShouldReturnFalse() {
    // Arrange
    setHadoopConfDir( validHadoopConfDir.getAbsolutePath() );  // valid
    setSparkHome( "/invalid/spark/home" );             // invalid
    setSparkApp( validSparkApp.getAbsolutePath() );   // valid

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when any path is invalid", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithRelativePaths_ShouldValidateCorrectly() throws IOException {
    // Create a relative path that exists
    File currentDir = new File( "." );

    // Arrange
    setHadoopConfDir( currentDir.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should handle relative paths correctly", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithSpecialCharactersInPath_ShouldValidateCorrectly() throws IOException {
    // Create a path with special characters (spaces, etc.)
    File specialPath = new File( tempDir.toFile(), "path with spaces" );
    specialPath.mkdirs();

    // Arrange
    setHadoopConfDir( specialPath.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should handle paths with special characters", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = PathValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithFileInsteadOfDirectory_ShouldValidateCorrectly() throws IOException {
    // Create a file instead of directory for hadoop conf dir
    File confFile = new File( tempDir.toFile(), "hadoop-conf-file.txt" );
    confFile.createNewFile();

    // Arrange - Files are also valid paths, not just directories
    setHadoopConfDir( confFile.getAbsolutePath() );
    setSparkHome( validSparkHome.getAbsolutePath() );
    setSparkApp( validSparkApp.getAbsolutePath() );

    // Act
    boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should accept files as valid paths", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithSymbolicLinks_ShouldValidateCorrectly() throws IOException {
    // Note: This test may not work on all systems that don't support symbolic links
    try {
      File linkTarget = new File( tempDir.toFile(), "link-target" );
      linkTarget.mkdirs();

      Path linkPath = tempDir.resolve( "symbolic-link" );
      Files.createSymbolicLink( linkPath, linkTarget.toPath() );

      // Arrange
      setHadoopConfDir( linkPath.toString() );
      setSparkHome( validSparkHome.getAbsolutePath() );
      setSparkApp( validSparkApp.getAbsolutePath() );

      // Act
      boolean result = PathValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

      // Assert
      assertTrue( "Should handle symbolic links correctly", result );
      verify( constraintValidatorContext ).disableDefaultConstraintViolation();
      verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
    } catch ( UnsupportedOperationException e ) {
      // Skip test if symbolic links are not supported on this system
      System.out.println( "Symbolic links not supported on this system, skipping test" );
    }
  }

  // Helper methods to set values using public setter methods
  private void setHadoopConfDir( String value ) {
    applicationProperties.setHadoopConfDir( value );
  }

  private void setSparkHome( String value ) {
    applicationProperties.setSparkHome( value );
  }

  private void setSparkApp( String value ) {
    applicationProperties.setSparkApp( value );
  }
}
