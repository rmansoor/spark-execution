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
import jakarta.validation.ConstraintValidatorContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class ApplicationPropertyValidatorTest {

  @Mock
  private ConstraintValidatorContext constraintValidatorContext;

  @Mock
  private ConstraintValidatorContext.ConstraintViolationBuilder constraintViolationBuilder;

  private List<String> capturedConstraintValidatorMessages;

  private static final String DEFAULT_VIOLATION_MESSAGE = "<<Default violation message>>";

  private static final String INVALID_STRING = "   ";

  private static final String INVALID_COMPUTER_UNIT = "4-fZb";

  private ApplicationPropertyValidator testInstance;

  private ApplicationProperties applicationProperties;

  private Path tempDir;
  private File validHadoopConfDir;
  private File validSparkHome;
  private File validSparkApp;
  private File validSslKeyStore;
  private File validKeyTabFile;


  @Before
  public void setUp() throws Exception {
    testInstance = new ApplicationPropertyValidator();
    applicationProperties = new ApplicationProperties();
    capturedConstraintValidatorMessages = new ArrayList<>();

    // Setup mock behavior
    // Capture constraint violation messages
    when( constraintValidatorContext.buildConstraintViolationWithTemplate( anyString() ) )
      .thenAnswer( invocation -> {
        String message = invocation.getArgument( 0 );
        capturedConstraintValidatorMessages.add( message );
        System.out.println( "Constraint violation message: " + message );
        return constraintViolationBuilder;
      } );
    when( constraintViolationBuilder.addConstraintViolation() )
      .thenReturn( constraintValidatorContext );

    setupFileSystem();
  }

  private void setupFileSystem() throws Exception {
    // Create temporary directories for testing
    tempDir = Files.createTempDirectory( "path-validator-test" );
    // Create subdirectories for specific path tests
    validHadoopConfDir = createTempFileOrDir( tempDir.toFile(), "/hadoop/conf" );
    validSparkHome = createTempFileOrDir( tempDir.toFile(),  "/spark/home" );
    validSparkApp = createTempFileOrDir( tempDir.toFile(), "/path/to/app.jar" );
    validSslKeyStore = createTempFileOrDir( tempDir.toFile(), "/path/to/keystore.jks" );
    validKeyTabFile = createTempFileOrDir( tempDir.toFile(), "/path/to/http.keytab" );
  }

  /**
   * Creates a temporary file or directory structure for testing purposes.
   * <p>
   * This method creates a file or directory at the specified path relative to the parent directory.
   * It automatically creates any necessary parent directories in the path. The created file or
   * directory is marked for deletion when the JVM exits.
   * </p>
   * <p>
   * Note: The method has a logical issue - it calls {@code mkdirs()} which creates directories,
   * but then checks {@code isFile()} which will always be false after creating directories.
   * This means files are never actually created, only directory structures.
   * </p>
   *
   * @param parent the parent directory where the file or directory should be created
   * @param child the relative path from the parent directory to the file or directory to create
   * @return the created File object representing the file or directory
   * @throws Exception if an error occurs during file or directory creation
   */
  private File createTempFileOrDir( File parent, String child ) throws Exception {
    File file = new File( parent, child );
    file.deleteOnExit();
    file.mkdirs();
    if ( file.isFile() ) {
      file.createNewFile();
    }
    return file;
  }

  @Test
  public void testIsValid_NullObject_ShouldReturnTrue() {
    ApplicationPropertyValidator validator = new ApplicationPropertyValidator();
    boolean result = validator.isValid( null, constraintValidatorContext );
    assertTrue( result );
  }

  @Test
  public void testIsValid_AllMandatoryProperties_ShouldReturnTrue() {
    setAllMandatoryFields();
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertTrue( getFirstConstraintViolationMessage(), result );
    assertTrue( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_WebsocketURLMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setWebsocketURL( "invalid://bad-hostname:-3234" );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_HadoopUserMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setHadoopUser( INVALID_STRING );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkHomeMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkHome( "/some/invalid/path" );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkMasterMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkMaster(  "invalidMaster" );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkDeployModeMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkDeployMode( "invalidDeployMode" );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkAppJarMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkApp( INVALID_STRING );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkAppMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkApp( "/some/invalid/path" );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkAppClassMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkAppClass( INVALID_STRING );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkDriverMemoryMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkDriverMemory( INVALID_COMPUTER_UNIT );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkExecutorMemoryMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkExecutorMemory( INVALID_COMPUTER_UNIT );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_ArchiveDirNameMetastoreMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setArchiveDirNameMetastore( INVALID_COMPUTER_UNIT );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SparkArchivesMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setSparkArchives( INVALID_COMPUTER_UNIT );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_ArchiveDirNameExecutorMissingFromMandatoryProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    applicationProperties.setArchiveDirNameExecutor( INVALID_COMPUTER_UNIT );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_UnsecuredScenarioProperties_ShouldReturnTrue() {
    setAllMandatoryFields();
    setUnsecureScenarioFields();
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertTrue( getFirstConstraintViolationMessage(), result );
    assertTrue( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_DriverSessionTimeoutUnsecuredScenarioProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    setUnsecureScenarioFields();
    applicationProperties.setDriverSessionTimeout( "4score" );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_HttpPortUnsecuredScenarioProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    setUnsecureScenarioFields();
    applicationProperties.setHttpPort( -6981 );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SslScenarioProperties_ShouldReturnTrue() {
    setAllMandatoryFields();
    setSslScenarioFields();
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertTrue( getFirstConstraintViolationMessage(), result );
    assertTrue( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_MissingKeystoreTypeSslScenarioProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    setSslScenarioFields();
    applicationProperties.setKeyStoreType( INVALID_STRING );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_SecurityScenarioProperties_ShouldReturnTrue() {
    setAllMandatoryFields();
    setSecurityScenarioFields();
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertTrue( getFirstConstraintViolationMessage(), result );
    assertTrue( capturedConstraintValidatorMessages.isEmpty() );
  }

  @Test
  public void testIsValid_MissingKeystoreTypeSecurityScenarioProperties_ShouldReturnFalse() {
    setAllMandatoryFields();
    setSecurityScenarioFields();
    applicationProperties.setHttpSecurityPrincipal( INVALID_STRING );
    boolean result = testInstance.isValid( applicationProperties, constraintValidatorContext );
    assertFalse( getFirstConstraintViolationMessage(), result );
    assertFalse( capturedConstraintValidatorMessages.isEmpty() );
  }

  private void setAllMandatoryFields() {
    applicationProperties.setWebsocketURL( "ws://localhost:8080" );
    applicationProperties.setHadoopUser( "testUser" );
    applicationProperties.setSparkHome( validSparkHome.getAbsolutePath() );
    applicationProperties.setSparkMaster( "yarn" );
    applicationProperties.setSparkDeployMode( "cluster" );
    applicationProperties.setArchiveDirNameExecutor( "pdi-spark-client" );
    applicationProperties.setArchiveDirNameMetastore(  "pdi-spark-metastore" );
    applicationProperties.setSparkArchives( "this.tgz#pdi-spark-client,other.zip#pdi-spark-metastore" );
    applicationProperties.setSparkAppJar(  "/to/some/path/pdi-spark-app.jar" );
    applicationProperties.setSparkApp( validSparkApp.getAbsolutePath() );
    applicationProperties.setSparkAppClass( "com.example.App" );
    applicationProperties.setSparkDriverMemory( "1g" );
    applicationProperties.setSparkExecutorMemory( "2g" );
  }

  private void setUnsecureScenarioFields() {
    applicationProperties.setHttpPort( 54321 );
    applicationProperties.setDriverSessionTimeout( "500s" );
  }

  private void setSslScenarioFields() {
    applicationProperties.setSslEnabled( true );
    applicationProperties.setSslServerPort( 8443 );
    applicationProperties.setSslKeyStorePath( validSslKeyStore.getAbsolutePath() );
    applicationProperties.setKeyStoreType( "JKS" );
    applicationProperties.setCertType(  "RSA" );
  }

  private void setSecurityScenarioFields() {
    applicationProperties.setHttpSecurityKeytabLocation( validKeyTabFile.getAbsolutePath() );
    applicationProperties.setHttpSecurityPrincipal( "http@REALM.COM" );
  }

  private String getFirstConstraintViolationMessage() {
    return capturedConstraintValidatorMessages.stream().findFirst().orElse( DEFAULT_VIOLATION_MESSAGE );
  }
}
