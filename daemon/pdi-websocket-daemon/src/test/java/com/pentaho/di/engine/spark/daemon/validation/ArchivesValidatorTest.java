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
public class ArchivesValidatorTest {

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
  public void testIsValid_WithLocalMasterAndClientMode_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "local" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for local master with client mode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithLocalMasterWithCoresAndClientMode_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "local[4]" );
    setSparkDeployMode( "client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for local[4] master with client mode", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithLocalMasterAndClusterMode_ShouldReturnTrue() {
    // Arrange
    setSparkMaster( "local" );
    setSparkDeployMode( "cluster" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for local master with cluster mode (warns but doesn't fail)", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithRemoteMasterClientModeAndValidExecutorArchive_ShouldReturnTrue() {
    // Arrange - Remote master (yarn) + client mode requires executor archive
    setSparkMaster( "yarn" );
    setSparkDeployMode( "client" );
    setSparkArchives( "file.zip#pdi-spark-client,other.tar.gz#other-dir" );
    setArchiveDirNameExecutor( "pdi-spark-client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid when executor archive directory name is present in spark.archives", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithKubernetesMasterAndImageSparkApp_ArchivesNotRequired() {
    // CWDI-346: the container image carries the PDI assemblies, so spark.archives is not needed
    for ( String mode : new String[] { "client", "cluster" } ) {
      setSparkMaster( "k8s://https://127.0.0.1:6443" );
      setSparkDeployMode( mode );
      setSparkArchives( null );
      applicationProperties.setKubernetesImageSparkApp( "/opt/pdi/data-integration" );

      assertTrue( mode, ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader ) );
    }
  }

  @Test
  public void testIsValid_WithDatabricks_ArchivesNotRequired() {
    // S2: the staged init script unpacks the assemblies on every node of the job cluster
    for ( String mode : new String[] { "client", "cluster" } ) {
      setSparkMaster( "databricks" );
      setSparkDeployMode( mode );
      setSparkArchives( null );
      setArchiveDirNameExecutor( null );

      assertTrue( mode, ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader ) );
    }
  }

  @Test
  public void testIsValid_WithKubernetesMasterWithoutImageSparkApp_StillNeedsArchives() {
    setSparkMaster( "k8s://https://127.0.0.1:6443" );
    setSparkDeployMode( "client" );
    setSparkArchives( "file.zip#other-dir" );
    setArchiveDirNameExecutor( "pdi-spark-executor" );

    assertFalse( ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader ) );
  }

  @Test
  public void testIsValid_WithRemoteMasterClientModeAndMissingExecutorArchive_ShouldReturnFalse() {
    // Arrange - Remote master (yarn) + client mode requires executor archive
    setSparkMaster( "yarn" );
    setSparkDeployMode( "client" );
    setSparkArchives( "file.zip#other-dir" );
    setArchiveDirNameExecutor( "pdi-spark-client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when executor archive directory name is missing from spark.archives", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithRemoteMasterClusterModeAndValidBothArchives_ShouldReturnTrue() {
    // Arrange - Remote master (yarn) + cluster mode requires both executor and metastore archives
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );
    setSparkArchives( "file1.zip#pdi-spark-client,file2.tar.gz#pdi-spark-metastore" );
    setArchiveDirNameExecutor( "pdi-spark-client" );
    setArchiveDirNameMetastore( "pdi-spark-metastore" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid when both executor and metastore archive directory names are present", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithRemoteMasterClusterModeAndMissingExecutorArchive_ShouldReturnFalse() {
    // Arrange - Remote master (yarn) + cluster mode requires both archives
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );
    setSparkArchives( "file.zip#pdi-spark-metastore" );
    setArchiveDirNameExecutor( "pdi-spark-client" );
    setArchiveDirNameMetastore( "pdi-spark-metastore" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when executor archive directory name is missing", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithRemoteMasterClusterModeAndMissingMetastoreArchive_ShouldReturnFalse() {
    // Arrange - Remote master (yarn) + cluster mode requires both archives
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );
    setSparkArchives( "file.zip#pdi-spark-client" );
    setArchiveDirNameExecutor( "pdi-spark-client" );
    setArchiveDirNameMetastore( "pdi-spark-metastore" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when metastore archive directory name is missing", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithRemoteMasterClusterModeAndMissingBothArchives_ShouldReturnFalse() {
    // Arrange - Remote master (yarn) + cluster mode requires both archives
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );
    setSparkArchives( "file.zip#other-dir" );
    setArchiveDirNameExecutor( "pdi-spark-client" );
    setArchiveDirNameMetastore( "pdi-spark-metastore" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when both archive directory names are missing", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, times( 2 ) ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithSparkStandaloneMasterAndClientMode_ShouldValidateExecutorArchive() {
    // Arrange - Spark standalone master is considered remote
    setSparkMaster( "spark://localhost:7077" );
    setSparkDeployMode( "client" );
    setSparkArchives( "file.zip#pdi-spark-client" );
    setArchiveDirNameExecutor( "pdi-spark-client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for spark standalone master with valid executor archive", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithK8sMasterAndClusterMode_ShouldValidateBothArchives() {
    // Arrange - Kubernetes master is considered remote
    setSparkMaster( "k8s://kubernetes.default.svc.cluster.local:443" );
    setSparkDeployMode( "cluster" );
    setSparkArchives( "file1.zip#pdi-spark-client,file2.tar.gz#pdi-spark-metastore" );
    setArchiveDirNameExecutor( "pdi-spark-client" );
    setArchiveDirNameMetastore( "pdi-spark-metastore" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid for k8s master with both valid archives", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithNullSparkArchives_ShouldReturnFalseForRemoteMaster() {
    // Arrange - Remote master with null spark.archives
    setSparkMaster( "yarn" );
    setSparkDeployMode( "client" );
    setSparkArchives( null );
    setArchiveDirNameExecutor( "pdi-spark-client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when spark.archives is null for remote master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithEmptySparkArchives_ShouldReturnFalseForRemoteMaster() {
    // Arrange - Remote master with empty spark.archives
    setSparkMaster( "yarn" );
    setSparkDeployMode( "client" );
    setSparkArchives( "" );
    setArchiveDirNameExecutor( "pdi-spark-client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should be invalid when spark.archives is empty for remote master", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithMultipleArchivesFormat_ShouldValidateCorrectly() {
    // Arrange - Test with comma-separated list of archives
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );
    setSparkArchives( "file1.jar,file2.tar.gz#pdi-spark-client,file3.tgz,file4.zip#pdi-spark-metastore" );
    setArchiveDirNameExecutor( "pdi-spark-client" );
    setArchiveDirNameMetastore( "pdi-spark-metastore" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertTrue( "Should be valid with multiple archive formats", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext, never() ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsValid_WithReflectionException_ShouldReturnFalse() {
    // Create a test bean that will cause reflection issues
    Object invalidBean = new Object(); // Object without required properties

    // Act
    boolean result = ArchivesValidator.isValid( invalidBean, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should return false when reflection exception occurs", result );
    verify( constraintValidatorContext ).disableDefaultConstraintViolation();
    verify( constraintValidatorContext ).buildConstraintViolationWithTemplate( anyString() );
  }

  @Test
  public void testIsLocalMaster_WithLocalPrefix_ShouldReturnTrue() {
    // Test helper method
    assertTrue( "Should identify 'local' as local master", ArchivesValidator.isLocalMaster( "local" ) );
    assertTrue( "Should identify 'local[4]' as local master", ArchivesValidator.isLocalMaster( "local[4]" ) );
    assertTrue( "Should identify 'local[*]' as local master", ArchivesValidator.isLocalMaster( "local[*]" ) );
  }

  @Test
  public void testIsLocalMaster_WithRemoteMaster_ShouldReturnFalse() {
    // Test helper method
    assertFalse( "Should not identify 'yarn' as local master", ArchivesValidator.isLocalMaster( "yarn" ) );
    assertFalse( "Should not identify 'spark://host:7077' as local master",
      ArchivesValidator.isLocalMaster( "spark://host:7077" ) );
    assertFalse( "Should not identify null as local master", ArchivesValidator.isLocalMaster( null ) );
  }

  @Test
  public void testIsRemoteMaster_WithRemoteMaster_ShouldReturnTrue() {
    // Test helper method
    assertTrue( "Should identify 'yarn' as remote master", ArchivesValidator.isRemoteMaster( "yarn" ) );
    assertTrue( "Should identify 'spark://host:7077' as remote master",
      ArchivesValidator.isRemoteMaster( "spark://host:7077" ) );
    assertTrue( "Should identify 'k8s://host:443' as remote master",
      ArchivesValidator.isRemoteMaster( "k8s://host:443" ) );
  }

  @Test
  public void testIsRemoteMaster_WithLocalMaster_ShouldReturnFalse() {
    // Test helper method
    assertFalse( "Should not identify 'local' as remote master", ArchivesValidator.isRemoteMaster( "local" ) );
    assertFalse( "Should not identify 'local[4]' as remote master", ArchivesValidator.isRemoteMaster( "local[4]" ) );
    assertFalse( "Should not identify null as remote master", ArchivesValidator.isRemoteMaster( null ) );
  }

  @Test
  public void testIsClusterDeployMode_WithClusterMode_ShouldReturnTrue() {
    // Test helper method
    assertTrue( "Should identify 'cluster' as cluster deploy mode",
      ArchivesValidator.isClusterDeployMode( "cluster" ) );
  }

  @Test
  public void testIsClusterDeployMode_WithOtherMode_ShouldReturnFalse() {
    // Test helper method
    assertFalse( "Should not identify 'client' as cluster deploy mode",
      ArchivesValidator.isClusterDeployMode( "client" ) );
    assertFalse( "Should not identify null as cluster deploy mode",
      ArchivesValidator.isClusterDeployMode( null ) );
  }

  @Test
  public void testIsClientDeployMode_WithClientMode_ShouldReturnTrue() {
    // Test helper method
    assertTrue( "Should identify 'client' as client deploy mode",
      ArchivesValidator.isClientDeployMode( "client" ) );
  }

  @Test
  public void testIsClientDeployMode_WithOtherMode_ShouldReturnFalse() {
    // Test helper method
    assertFalse( "Should not identify 'cluster' as client deploy mode",
      ArchivesValidator.isClientDeployMode( "cluster" ) );
    assertFalse( "Should not identify null as client deploy mode",
      ArchivesValidator.isClientDeployMode( null ) );
  }

  @Test
  public void testIsValid_WithArchiveDirectoryNameInDifferentPosition_ShouldValidateCorrectly() {
    // Arrange - Test with directory name at start, middle, and end of archives list
    setSparkMaster( "yarn" );
    setSparkDeployMode( "cluster" );

    // Test 1: Directory names at start
    setSparkArchives( "this.tgz#pdi-spark-client,other.zip#pdi-spark-metastore" );
    setArchiveDirNameExecutor( "pdi-spark-client" );
    setArchiveDirNameMetastore( "pdi-spark-metastore" );
    boolean result1 = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
    assertTrue( "Should find directory names at start of list", result1 );

    reset( constraintValidatorContext, constraintViolationBuilder );

    // Test 2: Directory names at end
    setSparkArchives( "other1.jar,other2.tar.gz,file1.zip#pdi-spark-client,file2.tgz#pdi-spark-metastore" );
    boolean result2 = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );
    assertTrue( "Should find directory names at end of list", result2 );
  }

  @Test
  public void testIsValid_WithPartialMatchInArchiveName_ShouldNotValidate() {
    // Arrange - Test that partial match doesn't count (e.g., "#pdi-spark-client-old" shouldn't match "#pdi-spark-client")
    setSparkMaster( "yarn" );
    setSparkDeployMode( "client" );
    setSparkArchives( "file.zip#pdi-spark-client-old" );
    setArchiveDirNameExecutor( "pdi-spark-client" );

    // Act
    boolean result = ArchivesValidator.isValid( applicationProperties, constraintValidatorContext, messageLoader );

    // Assert
    assertFalse( "Should not validate with partial match (substring contains, but not exact)", result );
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

  private void setSparkArchives( String value ) {
    applicationProperties.setSparkArchives( value );
  }

  private void setArchiveDirNameExecutor( String value ) {
    applicationProperties.setArchiveDirNameExecutor( value );
  }

  private void setArchiveDirNameMetastore( String value ) {
    applicationProperties.setArchiveDirNameMetastore( value );
  }
}

