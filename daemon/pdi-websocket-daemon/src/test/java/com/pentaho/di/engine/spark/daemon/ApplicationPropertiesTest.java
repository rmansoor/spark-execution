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

package com.pentaho.di.engine.spark.daemon;

import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import com.pentaho.di.engine.spark.daemon.validation.ApplicationPropertyValidator;
import com.pentaho.di.engine.spark.daemon.validation.ByteUnit;
import com.pentaho.di.engine.spark.daemon.validation.ValidatorHelper;
import jakarta.validation.ConstraintViolation;
import org.hibernate.validator.HibernateValidator;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.junit4.SpringRunner;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;

import java.io.File;
import java.util.ArrayList;
import java.util.Set;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.BDDMockito.given;

@RunWith( SpringRunner.class )
public class ApplicationPropertiesTest {
  private static final MessageLoader messages = new MessageLoader( ApplicationPropertyValidator.class );
  private static final String EXCEPTION_MSG =
    "Conversion of %s exceeds Long.MAX_VALUE in %s. Try a larger unit (e.g. MiB instead of KiB)";
  private static final String[] EMPTY_TEMPLATES = new String[ 0 ];
  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();
  // Mock out properties bean so we can control the properties set for each test
  @MockitoBean
  private ApplicationProperties applicationProperties;
  private LocalValidatorFactoryBean localValidatorFactory;
  private File tempFileDir;

  @Before
  public void beforeClass() throws Exception {
    tempFileDir = tempFolder.newFolder();

    localValidatorFactory = new LocalValidatorFactoryBean();
    localValidatorFactory.setProviderClass( HibernateValidator.class );
    localValidatorFactory.afterPropertiesSet();
  }

  @Test
  public void testFailAllMandatoryFields() throws Exception {
    String[] mandatoryTemplates = new String[] { "websocketURL.error.mandatory", // "hadoopConfDir.error.mandatory",
      "hadoopUser.error.mandatory", "sparkHome.error.mandatory", "sparkMaster.error.mandatory",
      "sparkDeployMode.error.mandatory", "sparkApp.error.mandatory", "sparkAppJar.error.mandatory",
      "sparkAppClass.error.mandatory", "sparkDriverMemory.error.mandatory", "sparkExecutorMemory.error.mandatory"
    };

    validateConstraintViolations( mandatoryTemplates, false );
  }

  @Test
  public void testPositiveMandatory() throws Exception {
    fillAllMandatoryFields();
    validateNoConstraintViolations();
  }

  @Test
  public void testFailAllValuesFields() throws Exception {
    String[] lValuesTemplates =
      new String[] { "sparkMaster.error.incorrectValue", "sparkDeployMode.error.incorrectValue" };
    fillAllMandatoryFields();
    fillWrongValues();

    validateConstraintViolations( lValuesTemplates, true );
  }

  @Test
  public void testPositiveValuesFields() throws Exception {
    fillAllMandatoryFields();
    fillOtherValidValues();

    validateNoConstraintViolations();
  }

  @Test
  public void testFailAllMemFields() throws Exception {
    String[] memTemplates =
      new String[] { "sparkDriverMemory.error.invalidValue", "sparkExecutorMemory.error.invalidValue" };
    fillAllMandatoryFields();
    fillWrongMemValues();

    validateConstraintViolations( memTemplates, true );
  }

  @Test
  public void testPositiveMemFields() throws Exception {
    fillAllMandatoryFields();
    fillOtherValidMemValues();

    validateNoConstraintViolations();
  }

  @Test
  public void testPositiveLocalStar() throws Exception {
    fillAllMandatoryFields();
    given( applicationProperties.getSparkMaster() ).willReturn( "local[*]" );

    validateNoConstraintViolations();
  }

  @Test
  public void testFailAllPathFields() throws Exception {
    String[] memTemplates =
      new String[] { "hadoopConfDir.error.incorrectPath", "sparkHome.error.incorrectPath",
        "sparkApp.error.incorrectPath" };
    fillAllMandatoryFields();
    fillWrongPaths();

    validateConstraintViolations( memTemplates, true );
  }

  @Test
  public void testFailAllPortFields() throws Exception {
    String[] portTemplates =
      new String[] { "ael.unencrypted.port.error.invalidPort", "driverDebugPort.error.invalidPort",
        "executorDebugPort.error.invalidPort" };
    fillAllMandatoryFields();
    fillWrongPortValues();

    validateConstraintViolations( portTemplates, true );
  }

  @Test
  public void testPositivePortFields() throws Exception {
    fillAllMandatoryFields();
    fillPortValues();

    validateNoConstraintViolations();
  }

  @Test
  public void testFailAllTimeFields() throws Exception {
    String[] timeTemplates =
      new String[] { "driver.session.timeout.error.invalidValue", "driver.session.maxLiving.timeout.error.invalidValue",
        "driver.session.maxIdle.timeout.error.invalidValue" };
    fillAllMandatoryFields();
    given( applicationProperties.getDriverSessionTimeout() ).willReturn( "400pb" );
    given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( "error" );
    given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( "pb400" );

    validateConstraintViolations( timeTemplates, true );
  }

  @Test
  public void testPositiveTimeValues() throws Exception {
    String[] values = new String[] { "400d", "400h", "400m", "400s", "400ms", "400ns", "400" };
    fillAllMandatoryFields();

    for ( String value : values ) {
      given( applicationProperties.getDriverSessionTimeout() ).willReturn( value );
      given( applicationProperties.getDriverSessionMaxLiving() ).willReturn( value );
      given( applicationProperties.getDriverSessionMaxIdle() ).willReturn( value );
      validateNoConstraintViolations();
    }
  }

  @Test
  public void testFailInvalidSSLFields() throws Exception {
    String[] sslTemplates =
      new String[] { "ael.ssl.port.error.invalidPort", "ael.ssl.key-store.error.incorrectPath" };
    fillAllMandatoryFields();
    fillSSLInvalidValues();

    validateConstraintViolations( sslTemplates, true );
  }

  @Test
  public void testFailMandatorySSLFields() throws Exception {
    String[] sslTemplates =
      new String[] { "ael.ssl.port.error.mandatory", "ael.ssl.key-store-type.error.mandatory",
        "ael.ssl.key-store.error.mandatory", "ael.ssl.cert-type.error.mandatory" };
    fillAllMandatoryFields();
    fillNoMandatorySSLFields();

    validateConstraintViolations( sslTemplates, true );
  }

  @Test
  public void testWarningSSLFields() throws Exception {
    fillAllMandatoryFields();
    fillOnlyWarningSSLFields();

    validateNoConstraintViolations();
  }

  @Test
  public void testTimeToMs() {
    assertTrue( ValidatorHelper.getTimeAsMs( "400" ) == 400 );
    assertTrue( ValidatorHelper.getTimeAsMs( "400ms" ) == 400 );
    assertTrue( ValidatorHelper.getTimeAsMs( "4s" ) == 4000 );
    assertTrue( ValidatorHelper.getTimeAsMs( "4m" ) == 4 * 60 * 1000 );
    assertTrue( ValidatorHelper.getTimeAsMs( "4h" ) == 4 * 60 * 60 * 1000 );
    assertTrue( ValidatorHelper.getTimeAsMs( "4d" ) == 4 * 24 * 60 * 60 * 1000 );
  }

  @Test
  public void testFailPrincipalMandatoryInvalidKeytab() throws Exception {
    String[] secureTemplates =
      new String[] { "kerberosPrincipal.error.mandatory", "http.security.Principal.error.mandatory",
        "driver.security.Principal.error.mandatory", "keytabLocation.error.incorrectPath",
        "http.security.keytabLocation.error.incorrectPath", "driver.security.keytabLocation.error.incorrectPath" };
    fillAllMandatoryFields();
    fillFailPrincipalAndKeytabInvalidValues();

    validateConstraintViolations( secureTemplates, true );
  }

  @Test
  public void testFailKeytabMandatory() throws Exception {
    String[] secureTemplates =
      new String[] { "keytabLocation.error.mandatory", "http.security.keytabLocation.error.mandatory",
        "driver.security.keytabLocation.error.mandatory" };
    fillAllMandatoryFields();
    fillFailKeytabMandatoryValues();

    validateConstraintViolations( secureTemplates, true );
  }

  @Test
  public void testSecureSuccessFields() throws Exception {
    fillAllMandatoryFields();
    fillSecurityValidValues();

    validateNoConstraintViolations();
  }

  @Test
  public void testWebSocketSuccessFields() throws Exception {
    String[] validValues = new String[] { "ws://localhost:53000", "wss://localhost:53000" };
    fillAllMandatoryFields();

    for ( String value : validValues ) {
      given( applicationProperties.getWebsocketURL() ).willReturn( value );
      validateNoConstraintViolations();
    }
  }

  @Test
  public void testWebSocketInvalidCases() throws Exception {
    String[] secureTemplates = new String[] { "websocketURL.error.invalidURL" };
    fillAllMandatoryFields();
    fillWrongWebsocketURL();

    validateConstraintViolations( secureTemplates, true );
  }

  @Test
  public void testURLValidation() {
    //poisitive tests
    assertTrue( ValidatorHelper.isValidWebsocketURL( "wss://test:9000" ) );
    assertTrue( ValidatorHelper.isValidWebsocketURL( "ws://test:9000" ) );
    assertTrue( ValidatorHelper.isValidWebsocketURL( "wss://test.domain.net" ) );
    assertTrue( ValidatorHelper.isValidWebsocketURL( "ws://test.domain.net" ) );
    //negative tests
    assertFalse( ValidatorHelper.isValidWebsocketURL( "http://test:9000" ) );
    assertFalse( ValidatorHelper.isValidWebsocketURL( "https://test:9000" ) );
    assertFalse( ValidatorHelper.isValidWebsocketURL( "wsss://testport" ) );
  }

  @Test
  public void testByteUnit() {
    assertThrows( IllegalArgumentException.class, () -> ByteUnit.BYTE.convertFrom( Long.MAX_VALUE, ByteUnit.KIB ) );
  }

  @Test
  public void testDirectoryNameProperties() throws Exception {
    fillAllMandatoryFields();

    // Test setting custom values for the new directory name properties
    given( applicationProperties.getArchivePdiMetastore() ).willReturn( "custom-metastore" );
    given( applicationProperties.getArchivePdiExecutor() ).willReturn( "custom-executor" );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "archive-metastore" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "archive-executor" );

    validateNoConstraintViolations();
  }

  private void validateNoConstraintViolations() {
    validateConstraintViolations( EMPTY_TEMPLATES, true );
  }

  private void validateConstraintViolations( String[] messageTemplates, boolean validateSize ) {
    Set<ConstraintViolation<ApplicationProperties>> constraintViolations =
      localValidatorFactory.validate( applicationProperties );
    ArrayList<String> violationsMsg = getMessages( constraintViolations );
    for ( String messageTemplate : messageTemplates ) {
      assertTrue( "Not found in constraint violation:" + messageTemplate,
        violationsMsg.contains( messages.get( messageTemplate ) ) );
    }
    if ( validateSize ) {
      assertTrue( violationsMsg.size() == messageTemplates.length );
    }
  }

  private ArrayList<String> getMessages( Set<ConstraintViolation<ApplicationProperties>> constraintViolations ) {
    if ( constraintViolations == null ) {
      return new ArrayList<>( 0 );
    }
    ArrayList<String> toRet = new ArrayList<>( constraintViolations.size() );
    for ( ConstraintViolation<ApplicationProperties> constraintViolation : constraintViolations ) {
      toRet.add( constraintViolation.getMessage() );
    }
    return toRet;
  }

  private void fillAllMandatoryFields() throws Exception {
    given( applicationProperties.getWebsocketURL() ).willReturn( "wss://localhost:53000/execute" );
    given( applicationProperties.getHadoopConfDir() ).willReturn( tempFileDir.getAbsolutePath() );
    given( applicationProperties.getHadoopUser() ).willReturn( "user" );
    given( applicationProperties.getSparkHome() ).willReturn( tempFileDir.getAbsolutePath() );
    given( applicationProperties.getSparkMaster() ).willReturn( "local[2]" );
    given( applicationProperties.getSparkDeployMode() ).willReturn( "client" );
    given( applicationProperties.getSparkApp() ).willReturn( tempFileDir.getAbsolutePath() );
    given( applicationProperties.getSparkAppJar() ).willReturn( tempFileDir.getAbsolutePath() + "/pdi-spark-driver.jar" );
    given( applicationProperties.getSparkAppClass() ).willReturn( "spark.app.Class" );
    given( applicationProperties.getArchivePdiMetastore() ).willReturn( "" );
    given( applicationProperties.getArchivePdiExecutor() ).willReturn( "" );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "" );
    given( applicationProperties.getSparkDriverMemory() ).willReturn( "4g" );
    given( applicationProperties.getSparkExecutorMemory() ).willReturn( "4g" );
  }

  private void fillWrongPaths() throws Exception {
    given( applicationProperties.getHadoopConfDir() ).willReturn( "/wrong/path" );
    given( applicationProperties.getSparkHome() ).willReturn( "/wrong/path" );
    given( applicationProperties.getSparkApp() ).willReturn( "/wrong/path" );
  }

  private void fillWrongValues() throws Exception {
    given( applicationProperties.getSparkMaster() ).willReturn( "invalidValue" );
    given( applicationProperties.getSparkDeployMode() ).willReturn( "invalidValue" );
  }

  private void fillOtherValidValues() throws Exception {
    given( applicationProperties.getSparkMaster() ).willReturn( "yarn" );
    given( applicationProperties.getSparkDeployMode() ).willReturn( "cluster" );
    given( applicationProperties.getArchivePdiExecutor() ).willReturn( "http://some/path/executor.zip" );
    given( applicationProperties.getArchiveDirNameExecutor() ).willReturn( "archive-executor" );
    given( applicationProperties.getArchivePdiMetastore() ).willReturn( "http://another/path/metastore.zip" );
    given( applicationProperties.getArchiveDirNameMetastore() ).willReturn( "archive-metastore" );
    given( applicationProperties.getSparkArchives() ).willReturn(
      "http://some/path/executor.zip#archive-executor,"
        + "http://another/path/metastore.zip#archive-metastore" );
  }

  private void fillWrongMemValues() throws Exception {
    given( applicationProperties.getSparkDriverMemory() ).willReturn( "4gg" );
    given( applicationProperties.getSparkExecutorMemory() ).willReturn( "2s" );
  }

  private void fillOtherValidMemValues() throws Exception {
    given( applicationProperties.getSparkDriverMemory() ).willReturn( "400pb" );
    given( applicationProperties.getSparkExecutorMemory() ).willReturn( "50t" );
  }

  private void fillWrongPortValues() throws Exception {
    given( applicationProperties.getDriverDebugPort() ).willReturn( -2 );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( 65536 );
    given( applicationProperties.getHttpPort() ).willReturn( 65537 );
  }

  private void fillPortValues() throws Exception {
    given( applicationProperties.getDriverDebugPort() ).willReturn( -1 );
    given( applicationProperties.getExecutorDebugPort() ).willReturn( 65535 );
    given( applicationProperties.getHttpPort() ).willReturn( 53000 );
  }

  private void fillSSLInvalidValues() throws Exception {
    given( applicationProperties.isSslEnabled() ).willReturn( true );
    given( applicationProperties.getSslServerPort() ).willReturn( 65536 );
    given( applicationProperties.getSslKeyStorePath() ).willReturn( "/invalid/path" );
    given( applicationProperties.getKeyStoreType() ).willReturn( "invalid" );
    given( applicationProperties.getCertType() ).willReturn( "invalid" );
  }

  private void fillNoMandatorySSLFields() throws Exception {
    given( applicationProperties.isSslEnabled() ).willReturn( true );
    given( applicationProperties.getSslServerPort() ).willReturn( -1 );
  }

  private void fillOnlyWarningSSLFields() throws Exception {
    given( applicationProperties.isSslEnabled() ).willReturn( true );
    given( applicationProperties.getSslServerPort() ).willReturn( 53001 );
    given( applicationProperties.getHttpPort() ).willReturn( 53000 );
    given( applicationProperties.getWebsocketURL() ).willReturn( "ws://localhost:53000" );
    given( applicationProperties.getSslKeyStorePath() ).willReturn( tempFileDir.getAbsolutePath() );
    given( applicationProperties.getKeyStoreType() ).willReturn( "PKCS12" );
    given( applicationProperties.getCertType() ).willReturn( "RSA" );
  }

  private void fillFailPrincipalAndKeytabInvalidValues() {
    given( applicationProperties.getKeytab() ).willReturn( "/invalid/path" );
    given( applicationProperties.getHttpSecurityKeytabLocation() ).willReturn( "/invalid/path" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( "/invalid/path" );
  }

  private void fillFailKeytabMandatoryValues() {
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal" );
    given( applicationProperties.getHttpSecurityPrincipal() ).willReturn( "principal" );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "principal" );
  }

  private void fillSecurityValidValues() {
    given( applicationProperties.getKeytab() ).willReturn( tempFileDir.getAbsolutePath() );
    given( applicationProperties.getKerberosPrincipal() ).willReturn( "principal" );
    given( applicationProperties.getHttpSecurityKeytabLocation() ).willReturn( tempFileDir.getAbsolutePath() );
    given( applicationProperties.getHttpSecurityPrincipal() ).willReturn( "principal" );
    given( applicationProperties.getDriverSecurityKeytabLocation() ).willReturn( tempFileDir.getAbsolutePath() );
    given( applicationProperties.getDriverSecurityPrincipal() ).willReturn( "principal" );
  }

  private void fillWrongWebsocketURL() {
    given( applicationProperties.getWebsocketURL() ).willReturn( "http://localhost:53000/execute" );
  }
}
