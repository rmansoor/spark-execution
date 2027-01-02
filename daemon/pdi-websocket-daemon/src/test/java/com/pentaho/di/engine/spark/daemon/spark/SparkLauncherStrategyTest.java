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

package com.pentaho.di.engine.spark.daemon.spark;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import org.apache.spark.launcher.SparkLauncher;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.model.ActingPrincipal;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.junit4.SpringRunner;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * Created by ccaspanello on 9/1/17.
 */
@RunWith( SpringRunner.class )
public class SparkLauncherStrategyTest {

  private static String dummyKeytab;
  private static Principal principal;

  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();

  @SuppressWarnings("SpringJavaAutowiredMembersInspection")
  @Autowired
  private SparkLauncherStrategy launchStrategy;

  // Mock out properties bean so we can control the properties set for each test
  @MockitoBean
  private ApplicationProperties applicationProperties;

  @MockitoBean
  private SessionTracker sessionTracker;

  @MockitoBean
  private SparkLauncher sparkLauncher;

  @MockitoBean
  private SparkConfigGenerator sparkConfigGenerator;

  @BeforeClass
  public static void beforeClass() throws Exception {
    dummyKeytab = SparkLauncherStrategyTest.class.getClassLoader().getResource( "dummy.keytab" ).toURI().toURL().getPath();
    principal = new ActingPrincipal( "myName" );
  }

  @Test
  public void testAddSparkSecurityArgsProxyUser() throws IOException {
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "notNull" );
    given( applicationProperties.getKeytab() ).willReturn( dummyKeytab );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );
    verify( sparkLauncher ).addSparkArg( "--proxy-user", principal.getName() );
  }

  @Test
  public void testAddSparkSecurityArgsProxyUserNotSpecified() {
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "notNull" );
    given( applicationProperties.getKeytab() ).willReturn( dummyKeytab );

    assertThrows( RuntimeException.class, () -> {
      launchStrategy.addSparkSecurityArgs( null, sparkLauncher );
    } );
  }

  @Test
  public void testAddSparkSecurityArgsNoProxyUser() throws IOException {
    given( applicationProperties.isDisableProxyUser() ).willReturn( true );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "notNull" );
    given( applicationProperties.getKeytab() ).willReturn( dummyKeytab );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );
    verify( sparkLauncher ).addSparkArg( "--principal", applicationProperties.getKerberosPrincipal() );
    verify( sparkLauncher ).addSparkArg( "--keytab", dummyKeytab );
  }

  @Test
  public void testHasSecurityPropertiesFalse1() {
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( null );
    given( applicationProperties.getKeytab() ).willReturn( null );
    assertFalse( launchStrategy.hasSecurityProperties() );
  }

  @Test
  public void testHasSecurityPropertiesFalse2() {
    given( applicationProperties.isDisableProxyUser() ).willReturn( true );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( null );
    given( applicationProperties.getKeytab() ).willReturn( null );
    assertFalse( launchStrategy.hasSecurityProperties() );
  }

  @Test
  public void testAddSparkSecurityArgs_NoSecurityProperties() throws IOException {
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( null );
    given( applicationProperties.getKeytab() ).willReturn( null );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );

    // No interactions with sparkLauncher when security properties are not set
    verifyNoInteractions( sparkLauncher );
  }

  @Test
  public void testAddSparkSecurityArgs_KeytabFileExists_ProxyUserEnabled() throws IOException {
    File keytabFile = tempFolder.newFile( "keytab" );
    String keytabPath = keytabFile.getAbsolutePath();

    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getKeytab() ).willReturn( keytabPath );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );

    verify( sparkLauncher ).addSparkArg( "--proxy-user", principal.getName() );
  }

  @Test
  public void testAddSparkSecurityArgs_KeytabFileExists_ProxyUserDisabled() throws IOException {
    File keytabFile = tempFolder.newFile( "keytab" );
    String keytabPath = keytabFile.getAbsolutePath();
    String principalName = "principal@REALM";

    given( applicationProperties.isDisableProxyUser() ).willReturn( true );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( principalName );
    given( applicationProperties.getKeytab() ).willReturn( keytabPath );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );

    verify( sparkLauncher ).addSparkArg( "--principal", principalName );
    verify( sparkLauncher ).addSparkArg( "--keytab", keytabPath );
  }

  @Test
  public void testAddSparkSecurityArgs_KeytabFileDoesNotExist() throws IOException {
    String keytabPath = tempFolder.getRoot().getAbsolutePath() + "/nonexistent/keytab";

    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getKeytab() ).willReturn( keytabPath );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );

    // No interactions with sparkLauncher when keytab file doesn't exist
    verifyNoInteractions( sparkLauncher );
  }

  @Test
  public void testAddSparkSecurityArgs_AnonymousPrincipal_ThrowsException() throws IOException {
    File keytabFile = tempFolder.newFile( "keytab" );
    String keytabPath = keytabFile.getAbsolutePath();

    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getKeytab() ).willReturn( keytabPath );

    IOException exception = assertThrows( IOException.class, () -> {
      launchStrategy.addSparkSecurityArgs( ActingPrincipal.ANONYMOUS, sparkLauncher );
    } );

    // Verify exception message is the expected proxy user not specified error
    assertNotNull( exception.getMessage() );
    assertTrue( exception.getMessage().contains( "Proxy user is not specified" )
      || exception.getMessage().contains( "SparkRunner.ProxyUserNotSpecifiedError" ) );
  }

  @Test
  public void testAddSparkSecurityArgs_NullPrincipal_ProxyUserDisabled() throws IOException {
    File keytabFile = tempFolder.newFile( "keytab" );
    String keytabPath = keytabFile.getAbsolutePath();
    String principalName = "principal@REALM";

    given( applicationProperties.isDisableProxyUser() ).willReturn( true );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( principalName );
    given( applicationProperties.getKeytab() ).willReturn( keytabPath );

    // Should not throw exception when proxy user is disabled
    launchStrategy.addSparkSecurityArgs( null, sparkLauncher );

    verify( sparkLauncher ).addSparkArg( "--principal", principalName );
    verify( sparkLauncher ).addSparkArg( "--keytab", keytabPath );
  }

  @Test
  public void testAddSparkSecurityArgs_MultipleKeytabPaths() throws IOException {
    File keytabFile1 = tempFolder.newFile( "keytab1" );
    String keytabPath1 = keytabFile1.getAbsolutePath();
    String keytabPath2 = tempFolder.getRoot().getAbsolutePath() + "/nonexistent/keytab2";

    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );

    // First call - keytab exists
    given( applicationProperties.getKeytab() ).willReturn( keytabPath1 );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );
    verify( sparkLauncher ).addSparkArg( "--proxy-user", principal.getName() );

    // Reset mock
    Mockito.reset( sparkLauncher );

    // Second call - keytab doesn't exist
    given( applicationProperties.getKeytab() ).willReturn( keytabPath2 );

    launchStrategy.addSparkSecurityArgs( principal, sparkLauncher );
    verifyNoInteractions( sparkLauncher );
  }

  @Test
  public void testExecutionErrorsOnEmptyProps() {
    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<String, Object>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "notNull" );
      }},
      null,
      null,
      null,
      null
    );

    RequestData requestData = new RequestData.Builder()
      .withRequestID( executionRequest.getRequestId() )
      .withExecutionRequest( executionRequest )
      .withClientSession( null )
      .build();

    given( applicationProperties.getSparkDeployMode() ).willReturn( "notNull" );
    given( applicationProperties.getSparkMaster() ).willReturn( "notNull" );
    given( applicationProperties.isWriteConfigForEachRequest() ).willReturn( true );
    given( sessionTracker.getRequestData( anyString() ) ).willReturn( requestData );
    given( applicationProperties.getSparkApp() ).willReturn( "notNull" );

    assertThrows( IllegalArgumentException.class, () -> {
      launchStrategy.launch( executionRequest );
    } );
  }

  @Test
  public void testMapConfigToEnvironment_AllValuesSet() throws Exception {
    // Test that mapConfigToEnvironment sets all expected environment variables
    String sparkHome = "/opt/spark";
    String hadoopConfDir = "/etc/hadoop/conf";
    String hadoopUser = "testuser";
    boolean stepTuningOverride = false;

    given( applicationProperties.getSparkHome() ).willReturn( sparkHome );
    given( applicationProperties.getHadoopConfDir() ).willReturn( hadoopConfDir );
    given( applicationProperties.getHadoopUser() ).willReturn( hadoopUser );
    given( applicationProperties.isStepTuningOverrideForceCoalesceList() ).willReturn( stepTuningOverride );

    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path confDir = fs.getPath( "/tmp/spark-conf" );
    Files.createDirectories( confDir );

    Map<String, String> envMap = launchStrategy.mapConfigToEnvironment( confDir );

    // Verify all environment variables are set correctly
    assertNotNull( envMap );
    assertEquals( sparkHome, envMap.get( "SPARK_HOME" ) );
    assertEquals( confDir.toAbsolutePath().toString(), envMap.get( "SPARK_CONF_DIR" ) );
    assertEquals( hadoopConfDir, envMap.get( "HADOOP_CONF_DIR" ) );
    assertEquals( hadoopUser, envMap.get( "HADOOP_USER_NAME" ) );
    assertEquals( String.valueOf( stepTuningOverride ), envMap.get( "STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST" ) );

    // Verify the map has exactly 5 entries
    assertEquals( 5, envMap.size() );

    fs.close();
  }

  @Test
  public void testMapConfigToEnvironment_PassesTheLicenseActivationToTheLauncher() throws Exception {
    given( applicationProperties.getLicenseActivation() ).willReturn( " ACTIVATION-VALUE " );
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path confDir = fs.getPath( "/tmp/spark-conf" );
    Files.createDirectories( confDir );

    Map<String, String> envMap = launchStrategy.mapConfigToEnvironment( confDir );

    assertEquals( "ACTIVATION-VALUE", envMap.get( "HELIX_LICENSE" ) );
    assertEquals( 6, envMap.size() );
    fs.close();
  }

  @Test
  public void testMapConfigToEnvironment_GivesAClientModeDriverTheCallbackTokenAndCa() throws Exception {
    java.io.File token = java.io.File.createTempFile( "driver-token", ".txt" );
    token.deleteOnExit();
    Files.writeString( token.toPath(), "the-token\n" );
    given( applicationProperties.getDriverTokenSecretRef() ).willReturn( "file:" + token );
    given( applicationProperties.getDriverCa() ).willReturn( " /etc/pdi/daemon-ca.pem " );
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path confDir = fs.getPath( "/tmp/spark-conf" );
    Files.createDirectories( confDir );

    Map<String, String> envMap = launchStrategy.mapConfigToEnvironment( confDir );

    assertEquals( "the-token", envMap.get( "PDI_DAEMON_TOKEN" ) );
    assertEquals( "/etc/pdi/daemon-ca.pem", envMap.get( "PDI_DAEMON_CA" ) );
    fs.close();
  }

  @Test
  public void testMapConfigToEnvironment_WithNullValues() throws Exception {
    // Test that mapConfigToEnvironment handles null values
    given( applicationProperties.getSparkHome() ).willReturn( null );
    given( applicationProperties.getHadoopConfDir() ).willReturn( null );
    given( applicationProperties.getHadoopUser() ).willReturn( null );
    given( applicationProperties.isStepTuningOverrideForceCoalesceList() ).willReturn( false );

    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path confDir = fs.getPath( "/tmp/spark-conf" );
    Files.createDirectories( confDir );

    Map<String, String> envMap = launchStrategy.mapConfigToEnvironment( confDir );

    // Verify all environment variables are present (even with null values)
    assertNotNull( envMap );
    assertEquals( 5, envMap.size() );
    assertNull( envMap.get( "SPARK_HOME" ) );
    assertEquals( confDir.toAbsolutePath().toString(), envMap.get( "SPARK_CONF_DIR" ) );
    assertNull( envMap.get( "HADOOP_CONF_DIR" ) );
    assertNull( envMap.get( "HADOOP_USER_NAME" ) );
    assertEquals( "false", envMap.get( "STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST" ) );

    fs.close();
  }

  @Test
  public void testMapConfigToEnvironment_WithDifferentBooleanValues() throws Exception {
    // Test boolean value combinations
    given( applicationProperties.getSparkHome() ).willReturn( "/spark" );
    given( applicationProperties.getHadoopConfDir() ).willReturn( "/hadoop" );
    given( applicationProperties.getHadoopUser() ).willReturn( "user" );
    given( applicationProperties.isStepTuningOverrideForceCoalesceList() ).willReturn( true );

    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path confDir = fs.getPath( "/config" );
    Files.createDirectories( confDir );

    Map<String, String> envMap = launchStrategy.mapConfigToEnvironment( confDir );

    // Verify boolean values are correctly converted to strings
    assertEquals( "true", envMap.get( "STEP_TUNING_OVERRIDE_FORCE_COALESCE_LIST" ) );

    fs.close();
  }

  @Test
  public void testGetExtraLibPath_WithValidExtraLib() {
    String extraLib = "/some/path/to/extra/lib";
    given( applicationProperties.getExtraLib() ).willReturn( extraLib );

    Path result = launchStrategy.getExtraLibPath();

    assertNotNull( result );
    assertEquals( extraLib, result.toString() );
  }

  @Test
  public void testGetExtraLibPath_WithNull() {
    given( applicationProperties.getExtraLib() ).willReturn( null );

    Path result = launchStrategy.getExtraLibPath();

    assertNull( result );
  }

  @Test
  public void testGetExtraLibPath_WithEmptyString() {
    given( applicationProperties.getExtraLib() ).willReturn( "" );

    Path result = launchStrategy.getExtraLibPath();

    assertNull( result );
  }

  @Test
  public void testGetExtraLibPath_WithBlankString() {
    given( applicationProperties.getExtraLib() ).willReturn( "   " );

    Path result = launchStrategy.getExtraLibPath();

    assertNull( result );
  }

  @Test
  public void testGetAdditionalJarFolderPaths_WithValidPaths() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Files.createDirectories( dataIntegrationHome );

    String additionalJarFolderList = "plugins/lib1, plugins/lib2 ,plugins/lib3";

    List<Path> result = launchStrategy.getAdditionalJarFolderPaths( dataIntegrationHome, additionalJarFolderList );

    assertNotNull( result );
    assertEquals( 3, result.size() );
    assertEquals( fs.getPath( "/data-integration/plugins/lib1" ), result.get( 0 ) );
    assertEquals( fs.getPath( "/data-integration/plugins/lib2" ), result.get( 1 ) );
    assertEquals( fs.getPath( "/data-integration/plugins/lib3" ), result.get( 2 ) );

    fs.close();
  }

  @Test
  public void testGetAdditionalJarFolderPaths_WithNull() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Files.createDirectories( dataIntegrationHome );

    List<Path> result = launchStrategy.getAdditionalJarFolderPaths( dataIntegrationHome, null );

    assertNotNull( result );
    assertTrue( result.isEmpty() );

    fs.close();
  }

  @Test
  public void testGetAdditionalJarFolderPaths_WithEmptyString() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Files.createDirectories( dataIntegrationHome );

    List<Path> result = launchStrategy.getAdditionalJarFolderPaths( dataIntegrationHome, "" );

    assertNotNull( result );
    assertTrue( result.isEmpty() );

    fs.close();
  }

  @Test
  public void testGetAdditionalJarFolderPaths_WithBlankString() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );
    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Files.createDirectories( dataIntegrationHome );

    List<Path> result = launchStrategy.getAdditionalJarFolderPaths( dataIntegrationHome, "   " );

    assertNotNull( result );
    assertTrue( result.isEmpty() );

    fs.close();
  }

  @Test
  public void testGetAllJars_WithMultipleFolders() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path folder1 = fs.getPath( "/lib1" );
    Path folder2 = fs.getPath( "/lib2" );
    Path extralib = fs.getPath( "/extralib" );

    Files.createDirectories( folder1 );
    Files.createDirectories( folder2 );
    Files.createDirectories( extralib );

    // Create jar files
    Files.createFile( folder1.resolve( "lib1-jar1.jar" ) );
    Files.createFile( folder1.resolve( "lib1-jar2.jar" ) );
    Files.createFile( folder2.resolve( "lib2-jar1.jar" ) );
    Files.createFile( extralib.resolve( "extra-jar1.jar" ) );

    List<Path> additionalJarFolderPaths = Arrays.asList( folder1, folder2 );

    List<String> result = launchStrategy.getAllJars( additionalJarFolderPaths, extralib );

    assertNotNull( result );
    assertEquals( 4, result.size() );

    fs.close();
  }

  @Test
  public void testGetAllJars_WithNullExtraLib() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path folder1 = fs.getPath( "/lib1" );
    Files.createDirectories( folder1 );
    Files.createFile( folder1.resolve( "lib1-jar1.jar" ) );

    List<Path> additionalJarFolderPaths = Arrays.asList( folder1 );

    List<String> result = launchStrategy.getAllJars( additionalJarFolderPaths, null );

    assertNotNull( result );
    assertEquals( 1, result.size() );

    fs.close();
  }

  @Test
  public void testGetAllJars_WithEmptyFolders() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path folder1 = fs.getPath( "/lib1" );
    Files.createDirectories( folder1 );

    List<Path> additionalJarFolderPaths = Arrays.asList( folder1 );

    List<String> result = launchStrategy.getAllJars( additionalJarFolderPaths, null );

    assertNotNull( result );
    assertTrue( result.isEmpty() );

    fs.close();
  }

  @Test
  public void testGetUniqueJarStrings_WithUniqueJars() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path folder1 = fs.getPath( "/lib1" );
    Files.createDirectories( folder1 );
    Files.createFile( folder1.resolve( "jar1.jar" ) );
    Files.createFile( folder1.resolve( "jar2.jar" ) );

    List<Path> jarFolderPaths = Arrays.asList( folder1 );

    List<String> result = launchStrategy.getUniqueJarStrings( jarFolderPaths );

    assertNotNull( result );
    assertEquals( 2, result.size() );
    assertTrue( result.get( 0 ).endsWith( "jar1.jar" ) );
    assertTrue( result.get( 1 ).endsWith( "jar2.jar" ) );

    fs.close();
  }

  @Test
  public void testGetUniqueJarStrings_WithDuplicateNames() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path folder1 = fs.getPath( "/lib1" );
    Path folder2 = fs.getPath( "/lib2" );
    Files.createDirectories( folder1 );
    Files.createDirectories( folder2 );

    // Create jars with same name in different folders
    Files.createFile( folder1.resolve( "common.jar" ) );
    Files.createFile( folder2.resolve( "common.jar" ) );
    Files.createFile( folder1.resolve( "unique1.jar" ) );
    Files.createFile( folder2.resolve( "unique2.jar" ) );

    List<Path> jarFolderPaths = Arrays.asList( folder1, folder2 );

    List<String> result = launchStrategy.getUniqueJarStrings( jarFolderPaths );

    assertNotNull( result );
    // Should only have 3 jars: common.jar (once), unique1.jar, unique2.jar
    assertEquals( 3, result.size() );

    fs.close();
  }

  @Test
  public void testGetUniqueJarPaths_WithUniqueJars() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path folder1 = fs.getPath( "/lib1" );
    Files.createDirectories( folder1 );
    Files.createFile( folder1.resolve( "jar1.jar" ) );
    Files.createFile( folder1.resolve( "jar2.jar" ) );

    List<Path> jarFolderPaths = Arrays.asList( folder1 );

    List<Path> result = launchStrategy.getUniqueJarPaths( jarFolderPaths );

    assertNotNull( result );
    assertEquals( 2, result.size() );

    fs.close();
  }

  @Test
  public void testGetUniqueJarPaths_WithDuplicateNames() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path folder1 = fs.getPath( "/lib1" );
    Path folder2 = fs.getPath( "/lib2" );
    Files.createDirectories( folder1 );
    Files.createDirectories( folder2 );

    // Create jars with same name in different folders
    Files.createFile( folder1.resolve( "duplicate.jar" ) );
    Files.createFile( folder2.resolve( "duplicate.jar" ) );
    Files.createFile( folder1.resolve( "unique.jar" ) );

    List<Path> jarFolderPaths = Arrays.asList( folder1, folder2 );

    List<Path> result = launchStrategy.getUniqueJarPaths( jarFolderPaths );

    assertNotNull( result );
    // Should only have 2 jars: duplicate.jar (once), unique.jar
    assertEquals( 2, result.size() );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithValidDirectory() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path jarFolder = fs.getPath( "/lib" );
    Files.createDirectories( jarFolder );
    Files.createFile( jarFolder.resolve( "jar1.jar" ) );
    Files.createFile( jarFolder.resolve( "jar2.jar" ) );
    Files.createFile( jarFolder.resolve( "not-a-jar.txt" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( jarFolder, jars, seenJarNames );

    assertEquals( 2, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/jar1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/jar2.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "jar1.jar" ) );
    assertTrue( seenJarNames.contains( "jar2.jar" ) );
    assertFalse( seenJarNames.contains( "not-a-jar.txt" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithDuplicates() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path jarFolder = fs.getPath( "/lib" );
    Files.createDirectories( jarFolder );
    Files.createFile( jarFolder.resolve( "jar1.jar" ) );
    Files.createFile( jarFolder.resolve( "jar2.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    // Add jar1.jar first time
    launchStrategy.addAdditionalUniqueJars( jarFolder, jars, seenJarNames );
    assertEquals( 2, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/jar1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/jar2.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "jar1.jar" ) );
    assertTrue( seenJarNames.contains( "jar2.jar" ) );

    // Try to add again with same seen set - should not add duplicates
    List<Path> jars2 = new ArrayList<>();
    launchStrategy.addAdditionalUniqueJars( jarFolder, jars2, seenJarNames );
    assertEquals( 0, jars2.size() );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "jar1.jar" ) );
    assertTrue( seenJarNames.contains( "jar2.jar" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_SameFilenamesDifferentPaths_AlreadyInSeenJarNames() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path firstFolder = fs.getPath( "/lib/folder1" );
    Path secondFolder = fs.getPath( "/lib/folder2" );
    Files.createDirectories( firstFolder );
    Files.createDirectories( secondFolder );

    // Create JARs with same filename in different paths
    Files.createFile( firstFolder.resolve( "common.jar" ) );
    Files.createFile( secondFolder.resolve( "common.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    // Add from first folder - should add common.jar
    launchStrategy.addAdditionalUniqueJars( firstFolder, jars, seenJarNames );
    assertEquals( 1, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/folder1/common.jar" ) ) );
    assertEquals( 1, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "common.jar" ) );

    // Try to add from second folder - should NOT add common.jar because it's already in seenJarNames
    launchStrategy.addAdditionalUniqueJars( secondFolder, jars, seenJarNames );
    assertEquals( 1, jars.size() ); // Still only 1 JAR
    assertTrue( jars.contains( fs.getPath( "/lib/folder1/common.jar" ) ) );
    assertEquals( 1, seenJarNames.size() ); // Still only 1 name
    assertTrue( seenJarNames.contains( "common.jar" ) );
    // Verify only the first path was kept
    assertFalse( jars.stream().anyMatch( p -> p.toString().contains( "folder2" ) ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_PrePopulatedSeenJarNames_SkipsMatchingFiles() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path jarFolder = fs.getPath( "/lib" );
    Files.createDirectories( jarFolder );
    Files.createFile( jarFolder.resolve( "already-added.jar" ) );
    Files.createFile( jarFolder.resolve( "new-jar.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    // Pre-populate seenJarNames as if already-added.jar was added from a different location
    seenJarNames.add( "already-added.jar" );

    // Add from jarFolder
    launchStrategy.addAdditionalUniqueJars( jarFolder, jars, seenJarNames );

    // Only new-jar.jar should be added, already-added.jar should be skipped
    assertEquals( 1, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/new-jar.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "already-added.jar" ) );
    assertTrue( seenJarNames.contains( "new-jar.jar" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_MultipleCallsDifferentPaths_SameFilenames() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path path1 = fs.getPath( "/opt/lib1" );
    Path path2 = fs.getPath( "/opt/lib2" );
    Path path3 = fs.getPath( "/usr/local/jars" );

    Files.createDirectories( path1 );
    Files.createDirectories( path2 );
    Files.createDirectories( path3 );

    // Create same JAR filename in three completely different paths
    Files.createFile( path1.resolve( "duplicate.jar" ) );
    Files.createFile( path2.resolve( "duplicate.jar" ) );
    Files.createFile( path3.resolve( "duplicate.jar" ) );

    // Also create unique JARs in each path
    Files.createFile( path1.resolve( "unique1.jar" ) );
    Files.createFile( path2.resolve( "unique2.jar" ) );
    Files.createFile( path3.resolve( "unique3.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    // Add from path1
    launchStrategy.addAdditionalUniqueJars( path1, jars, seenJarNames );
    assertEquals( 2, jars.size() ); // duplicate.jar and unique1.jar
    assertTrue( jars.contains( fs.getPath( "/opt/lib1/duplicate.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/opt/lib1/unique1.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "duplicate.jar" ) );
    assertTrue( seenJarNames.contains( "unique1.jar" ) );

    // Add from path2 - should only add unique2.jar
    launchStrategy.addAdditionalUniqueJars( path2, jars, seenJarNames );
    assertEquals( 3, jars.size() ); // duplicate.jar, unique1.jar, unique2.jar
    // duplicate.jar should be from path1 (first one added)
    assertTrue( jars.contains( fs.getPath( "/opt/lib1/duplicate.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/opt/lib1/unique1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/opt/lib2/unique2.jar" ) ) );
    assertEquals( 3, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "duplicate.jar" ) );
    assertTrue( seenJarNames.contains( "unique1.jar" ) );
    assertTrue( seenJarNames.contains( "unique2.jar" ) );

    // Add from path3 - should only add unique3.jar
    launchStrategy.addAdditionalUniqueJars( path3, jars, seenJarNames );
    assertEquals( 4, jars.size() ); // duplicate.jar, unique1.jar, unique2.jar, unique3.jar
    // duplicate.jar should still be from path1 (first one added)
    assertTrue( jars.contains( fs.getPath( "/opt/lib1/duplicate.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/opt/lib1/unique1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/opt/lib2/unique2.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/usr/local/jars/unique3.jar" ) ) );
    assertEquals( 4, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "duplicate.jar" ) );
    assertTrue( seenJarNames.contains( "unique1.jar" ) );
    assertTrue( seenJarNames.contains( "unique2.jar" ) );
    assertTrue( seenJarNames.contains( "unique3.jar" ) );

    // Verify duplicate.jar only appears once
    long duplicateCount = jars.stream().filter( p -> p.getFileName().toString().equals( "duplicate.jar" ) ).count();
    assertEquals( 1, duplicateCount );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_NestedDuplicates_DifferentBranches() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path branchA = fs.getPath( "/lib/branchA" );
    Path branchB = fs.getPath( "/lib/branchB" );
    Path branchANested = branchA.resolve( "nested" );
    Path branchBNested = branchB.resolve( "nested" );

    Files.createDirectories( branchANested );
    Files.createDirectories( branchBNested );

    // Create same JAR in different nested locations
    Files.createFile( branchA.resolve( "shared.jar" ) );
    Files.createFile( branchANested.resolve( "nested-shared.jar" ) );
    Files.createFile( branchB.resolve( "shared.jar" ) ); // Same as branchA
    Files.createFile( branchBNested.resolve( "nested-shared.jar" ) ); // Same as branchA nested

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    // Process branchA (including its nested folder)
    launchStrategy.addAdditionalUniqueJars( branchA, jars, seenJarNames );
    assertEquals( 2, jars.size() ); // shared.jar and nested-shared.jar
    assertTrue( jars.contains( fs.getPath( "/lib/branchA/shared.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/branchA/nested/nested-shared.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "shared.jar" ) );
    assertTrue( seenJarNames.contains( "nested-shared.jar" ) );

    // Process branchB - should not add any JARs as filenames already exist
    launchStrategy.addAdditionalUniqueJars( branchB, jars, seenJarNames );
    assertEquals( 2, jars.size() ); // Still only 2 JARs
    assertTrue( jars.contains( fs.getPath( "/lib/branchA/shared.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/branchA/nested/nested-shared.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "shared.jar" ) );
    assertTrue( seenJarNames.contains( "nested-shared.jar" ) );

    // Verify only branchA paths are in the list
    assertFalse( jars.stream().anyMatch( p -> p.toString().contains( "branchB" ) ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithNestedDirectories() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path jarFolder = fs.getPath( "/lib" );
    Path subFolder = jarFolder.resolve( "subfolder" );
    Files.createDirectories( subFolder );
    Files.createFile( jarFolder.resolve( "jar1.jar" ) );
    Files.createFile( subFolder.resolve( "jar2.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( jarFolder, jars, seenJarNames );

    // Should find both jars including the one in subfolder
    assertEquals( 2, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/jar1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/subfolder/jar2.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "jar1.jar" ) );
    assertTrue( seenJarNames.contains( "jar2.jar" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithDepth1Jars() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path rootFolder = fs.getPath( "/lib" );
    Files.createDirectories( rootFolder );

    // Create JARs at depth 1 (directly in root folder)
    Files.createFile( rootFolder.resolve( "depth1-jar1.jar" ) );
    Files.createFile( rootFolder.resolve( "depth1-jar2.jar" ) );
    Files.createFile( rootFolder.resolve( "depth1-jar3.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( rootFolder, jars, seenJarNames );

    assertEquals( 3, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/depth1-jar1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/depth1-jar2.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/depth1-jar3.jar" ) ) );
    assertEquals( 3, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "depth1-jar1.jar" ) );
    assertTrue( seenJarNames.contains( "depth1-jar2.jar" ) );
    assertTrue( seenJarNames.contains( "depth1-jar3.jar" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithDepth2Jars() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path rootFolder = fs.getPath( "/lib" );
    Path level1Folder = rootFolder.resolve( "level1" );
    Files.createDirectories( level1Folder );

    // Create JARs at depth 2 (one level deep)
    Files.createFile( level1Folder.resolve( "depth2-jar1.jar" ) );
    Files.createFile( level1Folder.resolve( "depth2-jar2.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( rootFolder, jars, seenJarNames );

    assertEquals( 2, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/level1/depth2-jar1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/level1/depth2-jar2.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "depth2-jar1.jar" ) );
    assertTrue( seenJarNames.contains( "depth2-jar2.jar" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithDepth3Jars() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path rootFolder = fs.getPath( "/lib" );
    Path level1Folder = rootFolder.resolve( "level1" );
    Path level2Folder = level1Folder.resolve( "level2" );
    Files.createDirectories( level2Folder );

    // Create JARs at depth 3 (two levels deep)
    Files.createFile( level2Folder.resolve( "depth3-jar1.jar" ) );
    Files.createFile( level2Folder.resolve( "depth3-jar2.jar" ) );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( rootFolder, jars, seenJarNames );

    assertEquals( 2, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/level1/level2/depth3-jar1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/level1/level2/depth3-jar2.jar" ) ) );
    assertEquals( 2, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "depth3-jar1.jar" ) );
    assertTrue( seenJarNames.contains( "depth3-jar2.jar" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithMixedDepthJars() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path rootFolder = fs.getPath( "/lib" );
    Path level1Folder = rootFolder.resolve( "level1" );
    Path level2Folder = level1Folder.resolve( "level2" );
    Files.createDirectories( level2Folder );

    // Create JARs at different depths
    Files.createFile( rootFolder.resolve( "depth1.jar" ) );      // Depth 1
    Files.createFile( level1Folder.resolve( "depth2.jar" ) );   // Depth 2
    Files.createFile( level2Folder.resolve( "depth3.jar" ) );   // Depth 3

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( rootFolder, jars, seenJarNames );

    // All JARs from all depths should be found
    assertEquals( 3, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/depth1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/level1/depth2.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/level1/level2/depth3.jar" ) ) );
    assertEquals( 3, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "depth1.jar" ) );
    assertTrue( seenJarNames.contains( "depth2.jar" ) );
    assertTrue( seenJarNames.contains( "depth3.jar" ) );


    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithMultipleBranchesAndDepths() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path rootFolder = fs.getPath( "/lib" );
    Path branch1 = rootFolder.resolve( "branch1" );
    Path branch2 = rootFolder.resolve( "branch2" );
    Path branch1Sub = branch1.resolve( "sub" );
    Path branch2Sub = branch2.resolve( "sub" );

    Files.createDirectories( branch1Sub );
    Files.createDirectories( branch2Sub );

    // Create JARs in different branches and depths
    Files.createFile( rootFolder.resolve( "root.jar" ) );           // Root level
    Files.createFile( branch1.resolve( "branch1-d1.jar" ) );        // Branch 1, depth 1
    Files.createFile( branch1Sub.resolve( "branch1-d2.jar" ) );     // Branch 1, depth 2
    Files.createFile( branch2.resolve( "branch2-d1.jar" ) );        // Branch 2, depth 1
    Files.createFile( branch2Sub.resolve( "branch2-d2.jar" ) );     // Branch 2, depth 2

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( rootFolder, jars, seenJarNames );

    // All JARs from all branches and depths should be found
    assertEquals( 5, jars.size() );
    assertTrue( jars.contains( fs.getPath( "/lib/root.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/branch1/branch1-d1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/branch1/sub/branch1-d2.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/branch2/branch2-d1.jar" ) ) );
    assertTrue( jars.contains( fs.getPath( "/lib/branch2/sub/branch2-d2.jar" ) ) );
    assertEquals( 5, seenJarNames.size() );
    assertTrue( seenJarNames.contains( "root.jar" ) );
    assertTrue( seenJarNames.contains( "branch1-d1.jar" ) );
    assertTrue( seenJarNames.contains( "branch1-d2.jar" ) );
    assertTrue( seenJarNames.contains( "branch2-d1.jar" ) );
    assertTrue( seenJarNames.contains( "branch2-d2.jar" ) );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithNonExistentDirectory() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path nonExistent = fs.getPath( "/does-not-exist" );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    assertThrows( IOException.class, () -> {
      launchStrategy.addAdditionalUniqueJars( nonExistent, jars, seenJarNames );
    } );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithFileInsteadOfDirectory() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path file = fs.getPath( "/file.txt" );
    Files.createFile( file );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    assertThrows( IOException.class, () -> {
      launchStrategy.addAdditionalUniqueJars( file, jars, seenJarNames );
    } );

    fs.close();
  }

  @Test
  public void testAddAdditionalUniqueJars_WithEmptyDirectory() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path emptyFolder = fs.getPath( "/empty" );
    Files.createDirectories( emptyFolder );

    List<Path> jars = new ArrayList<>();
    Set<String> seenJarNames = new LinkedHashSet<>();

    launchStrategy.addAdditionalUniqueJars( emptyFolder, jars, seenJarNames );

    assertEquals( 0, jars.size() );
    assertEquals( 0, seenJarNames.size() );

    fs.close();
  }

  @Test
  public void testBuildSparkLauncher_BasicConfiguration() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    // Setup paths
    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );  // Create confDir too
    Files.createFile( pluginDir.resolve( "pdi-spark-driver-1.0.jar" ) );

    // Setup execution request
    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    // Setup application properties
    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.isSparkAppVerbose() ).willReturn( true );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( "/path/to/keytab" );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "10m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "5m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    // Added to match usage of driver session monitor time interval across tests
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    SparkLauncher result = launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      new ArrayList<>(),
      null
    );

    // Verify SparkLauncher calls
    verify( sparkLauncher ).setDeployMode( "client" );
    verify( sparkLauncher ).setMaster( "local[*]" );
    verify( sparkLauncher ).directory( new File( dataIntegrationHome.toAbsolutePath().toString() ) );
    verify( sparkLauncher ).setAppName( "TestTransformation" );
    verify( sparkLauncher ).setMainClass( "org.pentaho.di.spark.SparkApp" );
    verify( sparkLauncher ).setVerbose( true );

    assertNotNull( result );

    fs.close();
  }

  @Test
  public void testBuildSparkLauncher_WithAdditionalJars() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Path jarFolder1 = fs.getPath( "/lib1" );
    Path jarFolder2 = fs.getPath( "/lib2" );

    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );
    Files.createDirectories( jarFolder1 );
    Files.createDirectories( jarFolder2 );
    Files.createFile( pluginDir.resolve( "pdi-spark-driver-1.0.jar" ) );
    Files.createFile( jarFolder1.resolve( "lib1.jar" ) );
    Files.createFile( jarFolder2.resolve( "lib2.jar" ) );

    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.isSparkAppVerbose() ).willReturn( true );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( "/path/to/keytab" );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "10m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "5m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    List<Path> additionalJarFolderPaths = Arrays.asList( jarFolder1, jarFolder2 );

    launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      additionalJarFolderPaths,
      null
    );

    // Verify sparkConfigGenerator was called with the JAR list
    verify( sparkConfigGenerator ).createSparkDefaults(
      Mockito.eq( executionRequest.getRequestId() ),
      Mockito.eq( confDir ),
      Mockito.argThat( jars -> jars.size() == 2 && jars.stream().anyMatch( j -> j.contains( "lib1.jar" ) ) && jars.stream().anyMatch( j -> j.contains( "lib2.jar" ) ) ),
      Mockito.eq( executionRequest.getParameters() ),
      Mockito.eq( executionRequest.getEnvironment() )
    );

    verify( sparkLauncher ).setVerbose( true );

    fs.close();
  }

  @Test
  public void testBuildSparkLauncher_WithExtraLibPath() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Path extraLibPath = fs.getPath( "/extralib" );

    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );
    Files.createDirectories( extraLibPath );
    Files.createFile( pluginDir.resolve( "pdi-spark-driver-1.0.jar" ) );
    Files.createFile( extraLibPath.resolve( "extra1.jar" ) );
    Files.createFile( extraLibPath.resolve( "extra2.jar" ) );

    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.isSparkAppVerbose() ).willReturn( true );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( "/path/to/keytab" );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "10m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "5m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      new ArrayList<>(),
      extraLibPath
    );

    // Verify sparkConfigGenerator was called with extra lib JARs
    verify( sparkConfigGenerator ).createSparkDefaults(
      Mockito.eq( executionRequest.getRequestId() ),
      Mockito.eq( confDir ),
      Mockito.argThat( jars -> jars.size() == 2 && jars.stream().anyMatch( j -> j.contains( "extra1.jar" ) ) && jars.stream().anyMatch( j -> j.contains( "extra2.jar" ) ) ),
      Mockito.eq( executionRequest.getParameters() ),
      Mockito.eq( executionRequest.getEnvironment() )
    );

    fs.close();
  }

  @Test
  public void testBuildSparkLauncher_VerifiesAppArgs() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );
    Files.createFile( pluginDir.resolve( "pdi-spark-driver-1.0.jar" ) );

    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    String requestId = executionRequest.getRequestId();

    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.isSparkAppVerbose() ).willReturn( true );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( "/path/to/keytab" );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "11m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "4m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      new ArrayList<>(),
      null
    );

    // Verify all app args are added
    verify( sparkLauncher ).addAppArgs( requestId );
    verify( sparkLauncher ).addAppArgs( "ws://localhost:8080/execution" );
    verify( sparkLauncher ).addAppArgs( "keytabLocation=/path/to/keytab" );
    verify( sparkLauncher ).addAppArgs( "kerberosPrincipal=principal@REALM" );
    verify( sparkLauncher ).addAppArgs( "driver.security.keytabLocation=/driver/keytab" );
    verify( sparkLauncher ).addAppArgs( "driver.security.principal=driver@REALM" );
    verify( sparkLauncher ).addAppArgs( "disableProxyUser=false" );
    verify( sparkLauncher ).addAppArgs( "driverWebsocketMaxMessageBufferSize=1024000" );
    verify( sparkLauncher ).addAppArgs( "driverMaxLivingTimeout=660000" );
    verify( sparkLauncher ).addAppArgs( "driverMaxIdleTimeout=240000" );
    verify( sparkLauncher ).addAppArgs( "driver.firstRequest.timeout=180000" );
    verify( sparkLauncher ).addAppArgs( "driver.session.monitor.time.interval=2000" );
    verify( sparkLauncher ).addAppArgs( "maxRequestThreads=10" );

    fs.close();
  }

  @Test
  public void testBuildSparkLauncher_SetsAppResource() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );
    Path engineJar = pluginDir.resolve( "pdi-spark-driver-1.0.jar" );
    Files.createFile( engineJar );

    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppJar() ).willReturn( engineJar.toAbsolutePath().toString()  );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( "/path/to/keytab" );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "10m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "5m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      new ArrayList<>(),
      null
    );

    verify( sparkLauncher ).setAppResource( engineJar.toAbsolutePath().toString() );

    fs.close();
  }

  @Test
  public void testBuildSparkLauncher_CallsAddSparkSecurityArgs() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );
    Files.createFile( pluginDir.resolve( "pdi-spark-driver-1.0.jar" ) );

    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.isSparkAppVerbose() ).willReturn( true );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( dummyKeytab );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "10m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "5m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      new ArrayList<>(),
      null
    );

    // Verify security args were added (proxy-user in this case)
    verify( sparkLauncher ).addSparkArg( "--proxy-user", principal.getName() );

    fs.close();
  }

  @org.springframework.context.annotation.Configuration
  @Import( { SparkConfigGenerator.class, MessageLoader.class, SessionTracker.class, ExecutionRequestUtil.class } )
  static class Config {

    @Bean
    public SparkLauncherStrategy launchStrategy( ApplicationProperties applicationProperties,
                                     SparkConfigGenerator sparkConfigGenerator,
                                     SessionTracker sessionTracker,
                                    ExecutionRequestUtil executionRequestUtil ) {
      // Use a lambda that converts Jimfs paths using toString() instead of toFile()
      // same logic that Path::toFile but works with Jimfs
      return new SparkLauncherStrategy( applicationProperties, sparkConfigGenerator, sessionTracker, executionRequestUtil,
                              path -> new java.io.File( path.toAbsolutePath().toString() ) );
    }
  }

  @Test
  public void testBuildSparkLauncher_SparkAppVerbose_True() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );
    Files.createFile( pluginDir.resolve( "pdi-spark-driver-1.0.jar" ) );

    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    // Mock all required properties including sparkAppVerbose = true
    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.isSparkAppVerbose() ).willReturn( true );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( "/path/to/keytab" );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "10m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "5m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      new ArrayList<>(),
      null
    );

    verify( sparkLauncher ).setVerbose( true );

    fs.close();
  }

  @Test
  public void testBuildSparkLauncher_SparkAppVerbose_False() throws IOException {
    FileSystem fs = Jimfs.newFileSystem( Configuration.unix() );

    Path dataIntegrationHome = fs.getPath( "/data-integration" );
    Path confDir = fs.getPath( "/data-integration/spark-execution-daemon/sparkConf" );
    Path pluginDir = dataIntegrationHome.resolve( "plugins/spark-execution-plugin" );
    Files.createDirectories( pluginDir );
    Files.createDirectories( confDir );
    Files.createFile( pluginDir.resolve( "pdi-spark-driver-1.0.jar" ) );

    ExecutionRequest executionRequest = new ExecutionRequest(
      new HashMap<>(),
      new HashMap<String, Object>() {{
        put( "Internal.Transformation.Name", "TestTransformation" );
      }},
      null,
      null,
      null,
      principal
    );

    // Mock all required properties including sparkAppVerbose = false
    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "org.pentaho.di.spark.SparkApp" );
    given( applicationProperties.isSparkAppVerbose() ).willReturn( false );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:8080" );
    given( applicationProperties.getKeytab() ).willReturn( "/path/to/keytab" );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal@REALM" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/driver/keytab" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "driver@REALM" );
    given( applicationProperties.isDisableProxyUser() ).willReturn( false );
    given( applicationProperties.getDriverWebsocketMaxMessageBufferSize() ).willReturn( 1024000 );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "10m" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "5m" );
    given( applicationProperties.getMaxRequestThreads() ).willReturn( 10 );
    given( applicationProperties.getDriverFirstRequestTimeout() ).willReturn( "3m" );
    given( applicationProperties.getDriverSessionMonitorTimeInterval() ).willReturn( "2s" );

    launchStrategy.buildSparkLauncher(
      sparkLauncher,
      executionRequest,
      dataIntegrationHome,
      confDir,
      new ArrayList<>(),
      null
    );

    verify( sparkLauncher ).setVerbose( false );

    fs.close();
  }

}
