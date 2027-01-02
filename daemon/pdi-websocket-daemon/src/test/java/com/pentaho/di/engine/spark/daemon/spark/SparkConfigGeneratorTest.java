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
import com.pentaho.di.engine.spark.daemon.resourcemanager.service.SparkResourceManagerService;
import com.pentaho.di.engine.spark.daemon.session.RequestData;
import com.pentaho.di.engine.spark.daemon.session.SessionHelper;
import com.pentaho.di.engine.spark.daemon.session.SessionTracker;
import com.pentaho.di.engine.spark.daemon.validation.ValidatorHelper;
import jakarta.websocket.Session;
import org.apache.http.auth.BasicUserPrincipal;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.pentaho.di.engine.api.remote.ExecutionRequest;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.engine.model.Transformation;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.context.junit4.SpringRunner;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static com.pentaho.di.engine.spark.daemon.spark.SparkConfigGenerator.DEBUG_TEMPLATE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

/**
 * Created by ccaspanello on 9/19/17.
 */

@RunWith( SpringRunner.class )
@ContextConfiguration( classes = SparkConfigGeneratorTest.Config.class )
public class SparkConfigGeneratorTest {

  @MockitoSpyBean
  @Autowired
  private SparkConfigGenerator sparkConfigGenerator;
  // Mock out properties bean so we can control the properties set for each test
  @MockitoBean
  private ApplicationProperties applicationProperties;
  @MockitoBean
  private SparkResourceManagerService sparkResourceManagerService;
  @MockitoSpyBean
  @Autowired
  private SessionTracker sessionTracker;
  private FileSystem fileSystem;
  private Path kettleConf;
  private List<String> dummyJars = Arrays.asList( "sample1.jar", "sample2.jar" );
  private Map<String, Object> pdiParametersProperties;
  private Map<String, Object> pdiEnvironmentProperties;
  private String requestId;

  @Before
  public void before() throws Exception {
    Map<String, Object> environment = new HashMap<>();
    environment.put( org.pentaho.di.core.Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, "testTransformation" );

    ExecutionRequest executionRequest =
      new ExecutionRequest( new HashMap<>(), environment, new Transformation( "fakeId" ), new HashMap<>(),
        LogLevel.BASIC, new BasicUserPrincipal( "fakeUser" ) );
    requestId = executionRequest.getRequestId();
    Session session = mock( Session.class );

    given( applicationProperties.getSparkApp() ).willReturn( "/home/devuser/sparkApp" );
    given( applicationProperties.getSparkMaster() ).willReturn( "local" );

    given( applicationProperties.getDriverDebugPort() ).willReturn( 5006 );

    given( applicationProperties.getExecutorDebugPort() ).willReturn( 5007 );

    given( applicationProperties.getSuspendDebug() ).willReturn( true );
    given( applicationProperties.isOverwriteConfig() ).willReturn( true );

    // Configure native spark.* properties via userDefinedSparkProperties mock
    Map<String, String> userSparkProps = new HashMap<>();
    userSparkProps.put( "spark.driver.memory", "2g" );
    userSparkProps.put( "spark.executor.memory", "1g" );
    given( applicationProperties.userDefinedSparkProperties() ).willReturn( userSparkProps );

    sessionTracker.addRequest( applicationProperties, session, executionRequest );

    setupFileSystem( Configuration.unix() );
  }

  private void setupFileSystem( Configuration configuration ) throws IOException {
    setupFileSystem( configuration, "/temp-kettle-conf" );
  }

  private void setupFileSystem( Configuration configuration, String strKettleConfDir ) throws IOException {
    fileSystem = Jimfs.newFileSystem( configuration );
    kettleConf = fileSystem.getPath( strKettleConfDir );
    Files.createDirectories( kettleConf );
  }

  @Test
  public void testCreateSparkDefaultsUnix() throws Exception {
    setupFileSystem( Configuration.unix() );
    testCreateSparkDefaults();
  }

  @Test
  public void testCreateSparkDefaults() throws Exception {

    Path configFile = kettleConf.resolve( "spark-defaults.conf" );

    assertFalse( Files.exists( configFile ) );

    // Write file first time
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars,
      pdiParametersProperties,
      pdiEnvironmentProperties );
    assertOriginalProperties( configFile );

    // Modify file property
    modifySparkConfig( configFile );

    // Set property to NOT override config
    given( applicationProperties.isOverwriteConfig() ).willReturn( false );

    // Rerun method
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars,
      pdiParametersProperties,
      pdiEnvironmentProperties );

    // Make sure property isn't overridden
    assertModifiedProperties( configFile );
  }

  /**
   * This scenario tests that spark properties added to all data sources will show up in the final default config file.
   * <p>
   * NOTE:  this scenario tests that all property names are unique.
   */
  @Test
  public void testCreateSparkdefaultWithSparkPropsPositiveCombinedProps() throws Exception {
    pdiParametersProperties = new HashMap<>();
    pdiEnvironmentProperties = new HashMap<>();

    Map<String, String> sparkProps = new HashMap<>();

    sparkProps.put( "spark.driver.memory", "2g" );
    sparkProps.put( "spark.executor.memory", "1g" );
    sparkProps.put( "spark.userdefined.prop1", "userdefinedValue1" );
    sparkProps.put( "spark.userdefined.prop2", "userdefinedValue2" );

    given( applicationProperties.userDefinedSparkProperties() ).willReturn( sparkProps );

    pdiParametersProperties.put( "spark.param.prop1", "paramValue1" );
    pdiParametersProperties.put( "spark.param.prop2", "paramValue2" );

    pdiEnvironmentProperties.put( "spark.env.prop1", "envValue1" );
    pdiEnvironmentProperties.put( "spark.env.prop2", "envValue2" );

    Path configFile = kettleConf.resolve( "spark-defaults.conf" );

    assertFalse( Files.exists( configFile ) );

    // Write file
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars,
      pdiParametersProperties,
      pdiEnvironmentProperties );

    // Start Assertions
    assertTrue( Files.exists( configFile ) );

    Properties properties = new Properties();
    try ( InputStream inputStream = Files.newInputStream( configFile ) ) {
      properties.load( inputStream );
    }

    assertEquals( "userdefinedValue1", properties.getProperty( "spark.userdefined.prop1" ) );
    assertEquals( "userdefinedValue2", properties.getProperty( "spark.userdefined.prop2" ) );

    assertEquals( "paramValue1", properties.getProperty( "spark.param.prop1" ) );
    assertEquals( "paramValue2", properties.getProperty( "spark.param.prop2" ) );

    assertEquals( "envValue1", properties.getProperty( "spark.env.prop1" ) );
    assertEquals( "envValue2", properties.getProperty( "spark.env.prop2" ) );
  }

  /**
   * This scenario tests blacklisted spark properties. i.e. if you set a spark property name that has been blacklisted,
   * it should NOT show up in the final config file.
   */
  @Test
  public void testCreateSparkdefaultWithSparkPropsPositiveOverrideProps() throws Exception {
    pdiParametersProperties = new HashMap<>();
    pdiEnvironmentProperties = new HashMap<>();

    Map<String, String> sparkProps = new HashMap<>();

    sparkProps.put( "spark.userdefined.prop1", "userdefinedValue1" );
    sparkProps.put( "spark.override.prop", "userdefinedOverrideValue" );
    sparkProps.put( "spark.driver.memory", "16g-userdefined" );
    sparkProps.put( "spark.executor.memory", "1g" );

    given( applicationProperties.userDefinedSparkProperties() ).willReturn( sparkProps );

    pdiParametersProperties.put( "spark.param.prop1", "paramValue1" );
    pdiParametersProperties.put( "spark.override.prop", "paramOverrideValue" );
    pdiParametersProperties.put( "spark.driver.memory", "8g-param" );

    pdiEnvironmentProperties.put( "spark.env.prop1", "envValue1" );
    pdiEnvironmentProperties.put( "spark.override.prop", "envOverrideValue" );
    pdiEnvironmentProperties.put( "spark.driver.memory", "4g-env" );

    Path configFile = kettleConf.resolve( "spark-defaults.conf" );

    assertFalse( Files.exists( configFile ) );

    // Write file
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars,
      pdiParametersProperties,
      pdiEnvironmentProperties );

    // Start Assertions
    assertTrue( Files.exists( configFile ) );

    Properties properties = new Properties();
    try ( InputStream inputStream = Files.newInputStream( configFile ) ) {
      properties.load( inputStream );
    }

    assertEquals( "userdefinedValue1", properties.getProperty( "spark.userdefined.prop1" ) );

    assertEquals( "paramValue1", properties.getProperty( "spark.param.prop1" ) );

    assertEquals( "envValue1", properties.getProperty( "spark.env.prop1" ) );

    // now assert that the override prop has the correct value based on the order of precedence.

    // In this case PDI parameters have the highest precedence of all the datasources where the prop is set
    assertEquals( "paramOverrideValue", properties.getProperty( "spark.override.prop" ) );
    // In this case PDI-parameters property has the highest precedence of all the datasources where the prop is set
    assertEquals( "8g-param", properties.getProperty( "spark.driver.memory" ) );
  }

  /**
   * This scenario tests the order of precedence for setting spark properties.
   * <p>
   * NOTE:  this scenario tests setting the same spark property name in multiple data sources.  The data source with
   * the highest precedence should win.
   */
  @Test
  public void testCreateSparkdefaultWithSparkPropsPositiveBlacklistedProp() throws Exception {
    pdiParametersProperties = new HashMap<>();
    pdiEnvironmentProperties = new HashMap<>();

    pdiParametersProperties.put( "spark.master", "paramValue1" );

    Path configFile = kettleConf.resolve( "spark-defaults.conf" );

    assertFalse( Files.exists( configFile ) );

    // Write file
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars,
      pdiParametersProperties,
      pdiEnvironmentProperties );

    // Start Assertions
    assertTrue( Files.exists( configFile ) );

    Properties properties = new Properties();
    try ( InputStream inputStream = Files.newInputStream( configFile ) ) {
      properties.load( inputStream );
    }

    assertNull( properties.getProperty( "spark.master" ) );
  }


  /**
   * Tests that config setter map populates
   */
  @Test
  public void testConfigSetterMap() {
    pdiParametersProperties = new HashMap<>();
    pdiEnvironmentProperties = new HashMap<>();

    pdiParametersProperties.put( "spark.prop2", "value3" );

    pdiEnvironmentProperties.put( "spark.prop1", "value1" );
    pdiEnvironmentProperties.put( "spark.prop2", "value2" );

    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars,
      pdiParametersProperties,
      pdiEnvironmentProperties );

    RequestData requestData = sessionTracker.getRequestData( requestId );
    Map<String, SparkConfigGenerator.ConfigSetter> configSetterMap = requestData.getConfigSetterMap();
    assertNotNull( configSetterMap );
    assertEquals( "value3", configSetterMap.get( "spark.prop2" ).getValue() );
    assertNotEquals( configSetterMap.get( "spark.prop2" ).getSetter(),
      configSetterMap.get( "spark.prop1" ).getSetter() );
  }

  /**
   * Tests conditionallyAddDebugOptions method with valid debug port and suspend debug true
   */
  @Test
  public void testConditionallyAddDebugOptionsWithValidPort() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getSuspendDebug() ).willReturn( true );
    sparkConfigGenerator.conditionallyAddDebugOptions( sb, () -> 5005 );

    String expected =
      "-Xdebug -Djava.net.preferIPv4Stack=true -agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=*:5005 ";
    assertEquals( expected, sb.toString() );
  }

  /**
   * Tests conditionallyAddDebugOptions method with valid debug port and suspend debug false
   */
  @Test
  public void testConditionallyAddDebugOptionsWithValidPortSuspendFalse() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getSuspendDebug() ).willReturn( false );
    sparkConfigGenerator.conditionallyAddDebugOptions( sb, () -> 5006 );

    String expected =
      "-Xdebug -Djava.net.preferIPv4Stack=true -agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5006 ";
    assertEquals( expected, sb.toString() );
  }

  /**
   * Tests conditionallyAddDebugOptions method with negative debug port (should not add debug options)
   */
  @Test
  public void testConditionallyAddDebugOptionsWithNegativePort() {
    StringBuilder sb = new StringBuilder();

    sparkConfigGenerator.conditionallyAddDebugOptions( sb, () -> -1 );

    assertEquals( "", sb.toString() );
  }

  /**
   * Tests conditionallyAddDebugOptions method with existing content in StringBuilder
   */
  @Test
  public void testConditionallyAddDebugOptionsWithExistingContent() {
    StringBuilder sb = new StringBuilder( "existing content " );

    given( applicationProperties.getSuspendDebug() ).willReturn( true );
    sparkConfigGenerator.conditionallyAddDebugOptions( sb, () -> 8080 );

    String expected =
      "existing content -Xdebug -Djava.net.preferIPv4Stack=true -agentlib:jdwp=transport=dt_socket,server=y,"
        + "suspend=y,address=*:8080 ";
    assertEquals( expected, sb.toString() );
  }

  /**
   * Tests conditionallyAddDebugOptions method with high port number
   */
  @Test
  public void testConditionallyAddDebugOptionsWithHighPort() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getSuspendDebug() ).willReturn( false );
    sparkConfigGenerator.conditionallyAddDebugOptions( sb, () -> 65535 );

    String expected =
      "-Xdebug -Djava.net.preferIPv4Stack=true -agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:65535 ";
    assertEquals( expected, sb.toString() );
  }

  /**
   * Tests conditionallyAddDebugOptions method returns the same StringBuilder instance
   */
  @Test
  public void testConditionallyAddDebugOptionsReturnsSameStringBuilder() {
    StringBuilder sb = new StringBuilder();

    StringBuilder result = sparkConfigGenerator.conditionallyAddDebugOptions( sb, () -> 5000 );

    // Should return the same StringBuilder instance
    assertEquals( sb.toString(), result.toString() );
  }

  /**
   * Tests conditionallyAddDebugOptions method with minimum valid port (1)
   */
  @Test
  public void testConditionallyAddDebugOptionsWithMinimumValidPort() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getSuspendDebug() ).willReturn( true );
    sparkConfigGenerator.conditionallyAddDebugOptions( sb, () -> 1 );

    String expected =
      "-Xdebug -Djava.net.preferIPv4Stack=true -agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=*:1 ";
    assertEquals( expected, sb.toString() );
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with both metastore and executor archive directory names set and
   * archives supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithBothSetAndArchivesSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "metastore-archive" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "executor-archive" );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    String expected = "-DarchiveDirNameMetastore=metastore-archive -DarchiveDirNameExecutor=executor-archive ";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with both metastore and executor archive directory names set but
   * archives not supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithBothSetButArchivesNotSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "metastore-archive" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "executor-archive" );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, false );

    String expected = "";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with only metastore archive directory name set and archives supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithOnlyMetastoreSetAndArchivesSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "metastore-only" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( null );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    String expected = "-DarchiveDirNameMetastore=metastore-only ";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with only executor archive directory name set and archives supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithOnlyExecutorSetAndArchivesSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( null );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "executor-only" );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    String expected = "-DarchiveDirNameExecutor=executor-only ";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with neither archive directory name set (both null) and archives
   * supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithNeitherSetAndArchivesSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( null );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( null );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    assertEquals( "", sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with empty string values and archives supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithEmptyStringsAndArchivesSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "" );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    assertEquals( "", sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with whitespace-only values and archives supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithWhitespaceOnlyAndArchivesSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "   " );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "\t\n  " );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    assertEquals( "", sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with existing content in StringBuilder and archives supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithExistingContentAndArchivesSupported() {
    StringBuilder sb = new StringBuilder( "existing content " );

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "test-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "test-executor" );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    String expected =
      "existing content -DarchiveDirNameMetastore=test-metastore -DarchiveDirNameExecutor=test-executor ";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with mixed blank and non-blank values and archives supported
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithMixedBlankValuesAndArchivesSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "valid-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "  " ); // whitespace only

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, true );

    String expected = "-DarchiveDirNameMetastore=valid-metastore ";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with metastore set but archives not supported (cluster mode scenario)
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithMetastoreSetButArchivesNotSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "metastore-archive" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( null );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, false );

    assertEquals( "", sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with executor set but archives not supported (cluster mode scenario)
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithExecutorSetButArchivesNotSupported() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( null );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "executor-archive" );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, false );

    assertEquals( "", sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests conditionallyAddArchiveDirNames method with archives not supported but existing content in StringBuilder
   */
  @Test
  public void testConditionallyAddArchiveDirNamesWithExistingContentButArchivesNotSupported() {
    StringBuilder sb = new StringBuilder( "existing content " );

    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "test-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "test-executor" );

    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, false );

    String expected = "existing content ";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result ); // Should return the same StringBuilder instance
  }

  /**
   * Tests isClientMode method returns true when deploy mode is client
   */
  @Test
  public void testIsClientModeReturnsTrueForClientMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );

    boolean result = sparkConfigGenerator.isClientMode();

    assertTrue( result );
  }

  /**
   * Tests isClientMode method returns false when deploy mode is cluster
   */
  @Test
  public void testIsClientModeReturnsFalseForClusterMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );

    boolean result = sparkConfigGenerator.isClientMode();

    assertFalse( result );
  }

  /**
   * Tests isClientMode method returns false when deploy mode is null
   */
  @Test
  public void testIsClientModeReturnsFalseForNullMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( null );

    boolean result = sparkConfigGenerator.isClientMode();

    assertFalse( result );
  }

  /**
   * Tests isClientMode method handles case insensitive comparison
   */
  @Test
  public void testIsClientModeHandlesCaseInsensitive() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT.toUpperCase() );

    boolean result = sparkConfigGenerator.isClientMode();

    assertTrue( result );
  }

  /**
   * Tests conditionallyAddArchiveDirNames in the context of client mode (archives supported) with integration test
   */
  @Test
  public void testConditionallyAddArchiveDirNamesClientModeIntegration() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "client-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "client-executor" );

    // In client mode, archives should be supported for driver
    boolean isClientMode = sparkConfigGenerator.isClientMode();
    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, isClientMode );

    String expected = "-DarchiveDirNameMetastore=client-metastore -DarchiveDirNameExecutor=client-executor ";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result );
  }

  /**
   * Tests conditionallyAddArchiveDirNames in the context of cluster mode (archives not supported) with integration test
   */
  @Test
  public void testConditionallyAddArchiveDirNamesClusterModeIntegration() {
    StringBuilder sb = new StringBuilder();

    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "cluster-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "cluster-executor" );

    // In cluster mode, archives should not be supported for driver
    boolean isClientMode = sparkConfigGenerator.isClientMode();
    StringBuilder result = sparkConfigGenerator.conditionallyAddArchiveDirNames( sb, isClientMode );

    String expected = "";
    assertEquals( expected, sb.toString() );
    assertEquals( sb, result );
  }

  /**
   * Tests driverExtraJavaOptions method in client mode (archives should NOT be added for driver)
   */
  @Test
  public void testDriverExtraJavaOptionsClientMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "metastore-archive" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "executor-archive" );

    String result = sparkConfigGenerator.driverExtraJavaOptions( "" );

    // Should contain locale and system-managed options but NO archive directory names in client mode
    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-driver" ) );
    assertFalse( result.contains( "-DarchiveDirNameMetastore=metastore-archive" ) );
    assertFalse( result.contains( "-DarchiveDirNameExecutor=executor-archive" ) );
  }

  /**
   * Tests driverExtraJavaOptions method in cluster mode (archives should be added for driver)
   */
  @Test
  public void testDriverExtraJavaOptionsClusterMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "cluster-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "cluster-executor" );

    String result = sparkConfigGenerator.driverExtraJavaOptions( "" );

    // Should contain locale, system-managed options AND archive directory names in cluster mode
    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-driver" ) );
    assertTrue( result.contains( "-DarchiveDirNameMetastore=cluster-metastore" ) );
    assertTrue( result.contains( "-DarchiveDirNameExecutor=cluster-executor" ) );
  }

  /**
   * Tests driverExtraJavaOptions method with debug enabled
   */
  @Test
  public void testDriverExtraJavaOptionsWithDebug() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getDriverDebugPort() ).willReturn( 5005 );
    given( applicationProperties.getSuspendDebug() ).willReturn( false );

    String result = sparkConfigGenerator.driverExtraJavaOptions( "" );

    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-driver" ) );
    assertTrue( result.contains( "-Xdebug" ) );
    assertTrue( result.contains( "suspend=n" ) );
    assertTrue( result.contains( "address=*:5005" ) );
  }

  /**
   * Tests driverExtraJavaOptions method with empty custom options
   */
  @Test
  public void testDriverExtraJavaOptionsSystemFlagsOnly() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );

    String result = sparkConfigGenerator.driverExtraJavaOptions( "" );

    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-driver" ) );
    // Should not contain any empty values or malformed options
    assertFalse( result.contains( "null" ) );
    assertFalse( result.contains( "  " ) ); // No double spaces from empty values
  }

  /**
   * Tests executorExtraJavaOptions method (archives should ALWAYS be added for executors regardless of mode)
   */
  @Test
  public void testExecutorExtraJavaOptionsClientMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "client-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "client-executor" );

    String result = sparkConfigGenerator.executorExtraJavaOptions( "" );

    // Should contain locale, system-managed options AND archive directory names
    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-executor" ) );
    assertTrue( result.contains( "-DarchiveDirNameMetastore=client-metastore" ) );
    assertTrue( result.contains( "-DarchiveDirNameExecutor=client-executor" ) );
  }

  /**
   * Tests executorExtraJavaOptions method in cluster mode (archives should ALWAYS be added)
   */
  @Test
  public void testExecutorExtraJavaOptionsClusterMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "cluster-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "cluster-executor" );

    String result = sparkConfigGenerator.executorExtraJavaOptions( "" );

    // Should contain locale, system-managed options AND archive directory names
    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-executor" ) );
    assertTrue( result.contains( "-DarchiveDirNameMetastore=cluster-metastore" ) );
    assertTrue( result.contains( "-DarchiveDirNameExecutor=cluster-executor" ) );
  }

  /**
   * Tests executorExtraJavaOptions method with debug enabled
   */
  @Test
  public void testExecutorExtraJavaOptionsWithDebug() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( 5007 );
    given( applicationProperties.getSuspendDebug() ).willReturn( true );

    String result = sparkConfigGenerator.executorExtraJavaOptions( "" );

    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-executor" ) );
    assertTrue( result.contains( "-Xdebug" ) );
    assertTrue( result.contains( "suspend=y" ) );
    assertTrue( result.contains( "address=*:5007" ) );
  }

  /**
   * Tests executorExtraJavaOptions method with empty archive directory names
   */
  @Test
  public void testExecutorExtraJavaOptionsWithEmptyArchives() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( null );

    String result = sparkConfigGenerator.executorExtraJavaOptions( "" );

    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DclientId=spark-executor" ) );
    // Should not contain archive dir arguments since they're empty/null
    assertFalse( result.contains( "-DarchiveDirNameMetastore=" ) );
    assertFalse( result.contains( "-DarchiveDirNameExecutor=" ) );
  }

  /**
   * Tests executorExtraJavaOptions method with empty custom options
   */
  @Test
  public void testExecutorExtraJavaOptionsSystemFlagsWithArchives() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "test-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "test-executor" );

    String result = sparkConfigGenerator.executorExtraJavaOptions( "" );

    assertTrue( result.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( result.contains( "-DarchiveDirNameMetastore=test-metastore" ) );
    assertTrue( result.contains( "-DarchiveDirNameExecutor=test-executor" ) );
    // Should not contain any malformed empty values
    assertFalse( result.contains( "null" ) );
  }

  /**
   * Tests getSystemSparkProperties method with basic configuration
   */
  @Test
  public void testGetSystemSparkPropertiesBasic() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );

    List<String> jars = Arrays.asList( "test1.jar", "test2.jar", "test3.jar" );

    Map<String, String> resolvedUserProps = new HashMap<>();
    Map<String, String> result = sparkConfigGenerator.getSystemSparkProperties( jars, resolvedUserProps );

    assertNotNull( result );
    // No memory properties - those are now set via native spark.* properties
    assertNull( result.get( "spark.driver.memory" ) );
    assertNull( result.get( "spark.executor.memory" ) );
    assertEquals( "test1.jar,test2.jar,test3.jar", result.get( "spark.jars" ) );

    // Driver and executor options should contain system-managed flags only
    String driverOptions = result.get( "spark.driver.extraJavaOptions" );
    assertNotNull( driverOptions );
    assertTrue( driverOptions.contains( "-DclientId=spark-driver" ) );
    assertTrue( driverOptions.contains( "-Djava.locale.providers=COMPAT,SPI" ) );

    String executorOptions = result.get( "spark.executor.extraJavaOptions" );
    assertNotNull( executorOptions );
    assertTrue( executorOptions.contains( "-DclientId=spark-executor" ) );
    assertTrue( executorOptions.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
  }

  /**
   * Tests getSystemSparkProperties method with empty jars list
   */
  @Test
  public void testGetSystemSparkPropertiesEmptyJars() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );

    List<String> emptyJars = new ArrayList<>();

    Map<String, String> resolvedUserProps = new HashMap<>();
    Map<String, String> result = sparkConfigGenerator.getSystemSparkProperties( emptyJars, resolvedUserProps );

    assertNotNull( result );
    assertNull( result.get( "spark.driver.memory" ) );
    assertNull( result.get( "spark.executor.memory" ) );
    assertEquals( "", result.get( "spark.jars" ) );
  }

  /**
   * Tests getSystemSparkProperties method client vs cluster mode differences
   */
  @Test
  public void testGetSystemSparkPropertiesClientVsClusterMode() {
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "test-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "test-executor" );

    List<String> jars = Arrays.asList( "lib.jar" );
    Map<String, String> resolvedUserProps = new HashMap<>();

    // Test CLIENT mode
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    Map<String, String> clientResult = sparkConfigGenerator.getSystemSparkProperties( jars, resolvedUserProps );

    // Test CLUSTER mode
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    Map<String, String> clusterResult = sparkConfigGenerator.getSystemSparkProperties( jars, resolvedUserProps );

    // Jars should be the same
    assertEquals( clientResult.get( "spark.jars" ), clusterResult.get( "spark.jars" ) );

    // Driver options should differ - client mode should NOT have archive directories, cluster mode should
    String clientDriverOptions = clientResult.get( "spark.driver.extraJavaOptions" );
    String clusterDriverOptions = clusterResult.get( "spark.driver.extraJavaOptions" );

    assertFalse( "Client mode driver should not have archive directories",
                 clientDriverOptions.contains( "-DarchiveDirNameMetastore=" ) );
    assertTrue( "Cluster mode driver should have archive directories",
                clusterDriverOptions.contains( "-DarchiveDirNameMetastore=test-metastore" ) );

    // Executor options should be the same (archives always added for executors)
    String clientExecutorOptions = clientResult.get( "spark.executor.extraJavaOptions" );
    String clusterExecutorOptions = clusterResult.get( "spark.executor.extraJavaOptions" );

    assertTrue( "Both modes should have archive directories for executors",
                clientExecutorOptions.contains( "-DarchiveDirNameMetastore=test-metastore" ) );
    assertTrue( "Both modes should have archive directories for executors",
                clusterExecutorOptions.contains( "-DarchiveDirNameMetastore=test-metastore" ) );
  }

  /**
   * Tests getSystemSparkProperties method ensures all required properties are present
   */
  @Test
  public void testGetSystemSparkPropertiesAllPropertiesPresent() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );

    List<String> jars = Arrays.asList( "single.jar" );

    Map<String, String> resolvedUserProps = new HashMap<>();
    Map<String, String> result = sparkConfigGenerator.getSystemSparkProperties( jars, resolvedUserProps );

    // Verify all 4 expected system properties are present (no memory properties)
    assertEquals( 4, result.size() );
    assertTrue( result.containsKey( "spark.redaction.regex" ) );
    assertTrue( result.containsKey( "spark.driver.extraJavaOptions" ) );
    assertTrue( result.containsKey( "spark.executor.extraJavaOptions" ) );
    assertTrue( result.containsKey( "spark.jars" ) );
  }


  /**
   * Tests getSystemSparkProperties merges user-supplied extraJavaOptions with system-managed flags
   */
  @Test
  public void testGetSystemSparkPropertiesMergesUserExtraJavaOptions() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( -1 );

    List<String> jars = Arrays.asList( "test.jar" );

    // Simulate user-supplied extraJavaOptions already resolved from precedence chain
    Map<String, String> resolvedUserProps = new HashMap<>();
    resolvedUserProps.put( "spark.driver.extraJavaOptions", "-DuserDriverProp=value1 -DanotherProp=abc" );
    resolvedUserProps.put( "spark.executor.extraJavaOptions", "-DuserExecProp=value2" );

    Map<String, String> result = sparkConfigGenerator.getSystemSparkProperties( jars, resolvedUserProps );

    String driverOptions = result.get( "spark.driver.extraJavaOptions" );
    // Should contain BOTH system flags and user-supplied options
    assertTrue( "Should contain system clientId flag", driverOptions.contains( "-DclientId=spark-driver" ) );
    assertTrue( "Should contain system locale flag", driverOptions.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( "Should contain user-supplied driver option", driverOptions.contains( "-DuserDriverProp=value1" ) );
    assertTrue( "Should contain user-supplied driver option", driverOptions.contains( "-DanotherProp=abc" ) );

    String executorOptions = result.get( "spark.executor.extraJavaOptions" );
    assertTrue( "Should contain system clientId flag", executorOptions.contains( "-DclientId=spark-executor" ) );
    assertTrue( "Should contain system locale flag", executorOptions.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( "Should contain user-supplied executor option", executorOptions.contains( "-DuserExecProp=value2" ) );
  }


  private void modifySparkConfig( Path configFile ) throws IOException {
    Properties properties = new Properties();
    try ( InputStream inputStream = Files.newInputStream( configFile ) ) {
      properties.load( inputStream );
    }


    properties.setProperty( "spark.driver.memory", "modified" );


    try ( OutputStream outputStream = Files.newOutputStream( configFile ) ) {
      properties.store( outputStream, "Modified Spark Configuration" );
    }
  }

  private void assertOriginalProperties( Path configFile ) throws IOException {
    assertTrue( Files.exists( configFile ) );

    Properties properties = new Properties();
    try ( InputStream inputStream = Files.newInputStream( configFile ) ) {
      properties.load( inputStream );
    }

    assertCommonProperties( properties );
  }

  private void assertModifiedProperties( Path configFile ) throws IOException {
    assertTrue( Files.exists( configFile ) );

    Properties properties = new Properties();
    try ( InputStream inputStream = Files.newInputStream( configFile ) ) {
      properties.load( inputStream );
    }

    assertEquals( "modified", properties.getProperty( "spark.driver.memory" ) );
  }

  private void assertCommonProperties( Properties properties ) {
    assertEquals( "2g", properties.getProperty( "spark.driver.memory" ) );
    assertEquals( "1g", properties.getProperty( "spark.executor.memory" ) );
    assertEquals( "sample1.jar,sample2.jar", properties.getProperty( "spark.jars" ) );

    String driverOptions = properties.getProperty( "spark.driver.extraJavaOptions" );

    // System-managed flags should be present
    assertTrue( driverOptions.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( driverOptions.contains( "-DclientId=spark-driver" ) );
    assertTrue( driverOptions.contains( String.format( DEBUG_TEMPLATE, "y", "5006" ) ) );

    String executorOptions = properties.getProperty( "spark.executor.extraJavaOptions" );

    // System-managed flags should be present
    assertTrue( executorOptions.contains( "-Djava.locale.providers=COMPAT,SPI" ) );
    assertTrue( executorOptions.contains( "-DclientId=spark-executor" ) );
    assertTrue( executorOptions.contains( String.format( DEBUG_TEMPLATE, "y", "5007" ) ) );
  }

  // ---- CWDI-346: class path order and Kubernetes image paths ----

  @Test
  public void classPathFirstJarsFindsPdisCommonsLang3InClientMode() throws Exception {
    java.io.File home = java.nio.file.Files.createTempDirectory( "sparkApp" ).toFile();
    java.io.File lib = new java.io.File( home, "lib" );
    assertTrue( lib.mkdirs() );
    java.io.File lang3 = new java.io.File( lib, "commons-lang3-3.18.0.jar" );
    assertTrue( lang3.createNewFile() );
    assertTrue( new java.io.File( lib, "commons-io-2.18.0.jar" ).createNewFile() );
    given( applicationProperties.getSparkApp() ).willReturn( home.getAbsolutePath() );
    given( applicationProperties.getClassPathFirstJars() ).willReturn( "commons-lang3-" );
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );

    assertEquals( lang3.getAbsolutePath(), sparkConfigGenerator.classPathFirstJars() );

    Map<String, String> user = new HashMap<>();
    user.put( "spark.driver.extraClassPath", "/opt/extra.jar" );
    Map<String, String> result = sparkConfigGenerator.getSystemSparkProperties( dummyJars, user );
    assertEquals( lang3.getAbsolutePath() + java.io.File.pathSeparator + "/opt/extra.jar",
      result.get( "spark.driver.extraClassPath" ) );

    given( applicationProperties.getClassPathFirstJars() ).willReturn( "" );
    assertEquals( "", sparkConfigGenerator.classPathFirstJars() );
    assertFalse( sparkConfigGenerator.getSystemSparkProperties( dummyJars, new HashMap<>() )
      .containsKey( "spark.driver.extraClassPath" ) );
  }

  @Test
  public void classPathFirstJarsIsNotAddedInClusterMode() {
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    given( applicationProperties.getClassPathFirstJars() ).willReturn( "commons-lang3-" );
    assertFalse( sparkConfigGenerator.getSystemSparkProperties( dummyJars, new HashMap<>() )
      .containsKey( "spark.driver.extraClassPath" ) );
  }

  @Test
  public void kubernetesClusterModeMapsSparkAppPathsToTheImage() {
    given( applicationProperties.getSparkMaster() ).willReturn( "k8s://https://127.0.0.1:6443" );
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    given( applicationProperties.getSparkApp() ).willReturn( "/home/u/pdi/data-integration" );
    given( applicationProperties.getKubernetesImageSparkApp() ).willReturn( "/opt/pdi/data-integration/" );

    assertEquals( "local:///opt/pdi/data-integration/lib/kettle-core.jar",
      sparkConfigGenerator.toImagePath( "/home/u/pdi/data-integration/lib/kettle-core.jar" ) );
    assertEquals( "/other/x.jar", sparkConfigGenerator.toImagePath( "/other/x.jar" ) );
    assertEquals( "s3a://b/x.jar", sparkConfigGenerator.toImagePath( "s3a://b/x.jar" ) );

    Map<String, String> user = new HashMap<>();
    user.put( "spark.files", "/home/u/pdi/data-integration/spark-execution-daemon/config/log4j2-spark-app.properties" );
    Map<String, String> result = sparkConfigGenerator.getSystemSparkProperties(
      Arrays.asList( "/home/u/pdi/data-integration/lib/a.jar", "/other/b.jar" ), user );
    assertEquals( "local:///opt/pdi/data-integration/lib/a.jar,/other/b.jar", result.get( "spark.jars" ) );
    assertEquals( "local:///opt/pdi/data-integration/spark-execution-daemon/config/log4j2-spark-app.properties",
      result.get( "spark.files" ) );
  }

  @Test
  public void pathsAreNotMappedOutsideKubernetesClusterMode() {
    given( applicationProperties.getSparkApp() ).willReturn( "/home/u/pdi/data-integration" );
    given( applicationProperties.getKubernetesImageSparkApp() ).willReturn( "/opt/pdi/data-integration" );
    String jar = "/home/u/pdi/data-integration/lib/a.jar";

    given( applicationProperties.getSparkMaster() ).willReturn( "k8s://https://127.0.0.1:6443" );
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLIENT );
    assertEquals( jar, sparkConfigGenerator.toImagePath( jar ) );

    given( applicationProperties.getSparkMaster() ).willReturn( "yarn" );
    given( applicationProperties.getSparkDeployMode() ).willReturn( ValidatorHelper.DEPLOY_MODE_CLUSTER );
    assertEquals( jar, sparkConfigGenerator.toImagePath( jar ) );

    given( applicationProperties.getSparkMaster() ).willReturn( "k8s://https://127.0.0.1:6443" );
    given( applicationProperties.getKubernetesImageSparkApp() ).willReturn( null );
    assertEquals( jar, sparkConfigGenerator.toImagePath( jar ) );
  }

  // ---- CWDI-271: license roles, redaction and delivery of the activation ----

  private Properties readDefaults() throws IOException {
    Properties properties = new Properties();
    try ( java.io.InputStream in = Files.newInputStream( kettleConf.resolve( "spark-defaults.conf" ) ) ) {
      properties.load( in );
    }
    return properties;
  }

  @Test
  public void driverAndExecutorGetTheirLicenseRole() throws Exception {
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars, pdiParametersProperties,
      pdiEnvironmentProperties );
    Properties properties = readDefaults();
    assertTrue( properties.getProperty( "spark.driver.extraJavaOptions" ).contains( "-Dhelix.license.role=SPARK_DRIVER" ) );
    assertTrue( properties.getProperty( "spark.executor.extraJavaOptions" )
      .contains( "-Dhelix.license.role=SPARK_EXECUTOR" ) );
  }

  @Test
  public void redactionRegexKeepsSparkDefaultAndHidesTheActivationNames() {
    String regex = SparkConfigGenerator.redactionRegex( null );
    assertEquals( "(?i)secret|password|token|access[.]?key|(?i:helix)", regex );
    java.util.regex.Pattern pattern = java.util.regex.Pattern.compile( regex );
    for ( String name : new String[] { "spark.executorEnv.HELIX_LICENSE", "spark.kubernetes.driverEnv.HELIX_LICENSE",
      "helix.license.key", "spark.my.password", "fs.s3a.accesskey", "fs.s3a.access.key" } ) {
      assertTrue( name, pattern.matcher( name ).find() );
    }
    assertFalse( pattern.matcher( "spark.driver.memory" ).find() );
  }

  @Test
  public void redactionRegexKeepsAUserPatternAndIsNotAddedTwice() {
    assertEquals( "(?i)mine|(?i:helix)", SparkConfigGenerator.redactionRegex( " (?i)mine " ) );
    String once = SparkConfigGenerator.redactionRegex( "(?i)mine" );
    assertEquals( once, SparkConfigGenerator.redactionRegex( once ) );
  }

  @Test
  public void redactionRegexIsWrittenToTheSparkDefaults() throws Exception {
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars, pdiParametersProperties,
      pdiEnvironmentProperties );
    assertTrue( readDefaults().getProperty( "spark.redaction.regex" ).endsWith( "|(?i:helix)" ) );
  }

  @Test
  public void withoutAnActivationNothingLicenseRelatedIsDelivered() throws Exception {
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars, pdiParametersProperties,
      pdiEnvironmentProperties );
    Properties properties = readDefaults();
    for ( String name : SparkConfigGenerator.LICENSE_ENV_PROPERTIES ) {
      assertNull( name, properties.getProperty( name ) );
    }
  }

  @Test
  public void theActivationReachesDriverAndExecutorsButNotTheConfigSetterMap() throws Exception {
    given( applicationProperties.getLicenseActivation() ).willReturn( " ACTIVATION-VALUE " );
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars, pdiParametersProperties,
      pdiEnvironmentProperties );
    Properties properties = readDefaults();
    for ( String name : SparkConfigGenerator.LICENSE_ENV_PROPERTIES ) {
      assertEquals( name, "ACTIVATION-VALUE", properties.getProperty( name ) );
    }
    // the setter map is shown to users
    sessionTracker.getRequestData( requestId ).getConfigSetterMap().values()
      .forEach( setter -> assertFalse( setter.getValue().contains( "ACTIVATION-VALUE" ) ) );
    // the activation is not in any other property
    properties.stringPropertyNames().stream()
      .filter( n -> !SparkConfigGenerator.LICENSE_ENV_PROPERTIES.contains( n ) )
      .forEach( n -> assertFalse( n, properties.getProperty( n ).contains( "ACTIVATION-VALUE" ) ) );
  }

  @Test
  public void theCallbackTokenReachesClusterDriversButNotTheConfigSetterMap() throws Exception {
    java.io.File token = java.io.File.createTempFile( "driver-token", ".txt" );
    token.deleteOnExit();
    java.nio.file.Files.writeString( token.toPath(), "TOKEN-VALUE" );
    given( applicationProperties.getDriverTokenSecretRef() ).willReturn( "file:" + token );
    given( applicationProperties.getDriverCa() ).willReturn( "/etc/pdi/daemon-ca.pem" );
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars, pdiParametersProperties,
      pdiEnvironmentProperties );
    Properties properties = readDefaults();
    for ( String prefix : new String[] { "spark.yarn.appMasterEnv.", "spark.kubernetes.driverEnv." } ) {
      assertEquals( "TOKEN-VALUE", properties.getProperty( prefix + "PDI_DAEMON_TOKEN" ) );
      assertEquals( "/etc/pdi/daemon-ca.pem", properties.getProperty( prefix + "PDI_DAEMON_CA" ) );
    }
    assertNull( "executors don't connect back", properties.getProperty( "spark.executorEnv.PDI_DAEMON_TOKEN" ) );
    sessionTracker.getRequestData( requestId ).getConfigSetterMap().values()
      .forEach( setter -> assertFalse( setter.getValue().contains( "TOKEN-VALUE" ) ) );
  }

  @Test
  public void theConfigFileIsOwnerOnlyWhenTheFileSystemSupportsIt() throws Exception {
    given( applicationProperties.getLicenseActivation() ).willReturn( "ACTIVATION-VALUE" );
    sparkConfigGenerator.createSparkDefaults( requestId, kettleConf, dummyJars, pdiParametersProperties,
      pdiEnvironmentProperties );
    Path conf = kettleConf.resolve( "spark-defaults.conf" );
    if ( conf.getFileSystem().supportedFileAttributeViews().contains( "posix" ) ) {
      assertEquals( java.nio.file.attribute.PosixFilePermissions.fromString( "rw-------" ),
        Files.getPosixFilePermissions( conf ) );
    }
  }

  @org.springframework.context.annotation.Configuration
  @Import( { SparkConfigGenerator.class, SessionTracker.class,
             ExecutionRequestUtil.class, SessionHelper.class } )
  static class Config {
  }
}
