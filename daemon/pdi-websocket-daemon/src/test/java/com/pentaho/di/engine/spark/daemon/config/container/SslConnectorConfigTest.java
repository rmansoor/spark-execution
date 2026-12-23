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

package com.pentaho.di.engine.spark.daemon.config.container;

import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import org.apache.catalina.connector.Connector;
import org.apache.coyote.http11.Http11NioProtocol;
import org.apache.tomcat.util.net.SSLHostConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.encryption.TwoWayPasswordEncoderInterface;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.util.DefaultPropertiesPersister;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentCaptor.forClass;


@RunWith( MockitoJUnitRunner.class )
public class SslConnectorConfigTest {

  @Mock ApplicationProperties props;
  @Mock Connector connector;
  @Mock TomcatServletWebServerFactory container;
  @Mock Http11NioProtocol protocol;
  @Mock DefaultPropertiesPersister persister;
  @Mock TwoWayPasswordEncoderInterface encoder;
  @Mock BufferedReader promptIn;

  SslConnectorConfig sslConnectorConfig;

  File temp;

  @Before
  public void before() throws IOException {
    temp = File.createTempFile( "prefix", "suffix" );
    when( props.getEncFileName() ).thenReturn( temp.getAbsolutePath() );
    when( connector.getProtocolHandler() ).thenReturn( protocol );

    // Mock SSL configuration methods to prevent NullPointerException
    // Use lenient() to avoid UnnecessaryStubbingException when the mock isn't used in all tests
    lenient().when( protocol.findSslHostConfigs() ).thenReturn( new SSLHostConfig[ 0 ] );

    sslConnectorConfig = new SslConnectorConfig( props, persister, encoder, promptIn );

  }

  @After
  public void after() {
    temp.deleteOnExit();
  }

  @Test
  public void shouldApplyWhenSslEnabled() throws Exception {
    when( props.isSslEnabled() ).thenReturn( true );
    assertThat( sslConnectorConfig.shouldApply(), is( equalTo( true ) ) );
  }

  @Test
  public void shouldNotApplyWhenSslDisabled() throws Exception {
    when( props.isSslEnabled() ).thenReturn( false );
    assertThat( sslConnectorConfig.shouldApply(), is( equalTo( false ) ) );
    sslConnectorConfig.apply( container, connector );
    verifyNoMoreInteractions( connector );
    verifyNoMoreInteractions( container );
  }

  @Test
  public void portComesFromProperties() throws Exception {

    when( props.getSslServerPort() ).thenReturn( 666 );
    assertThat( sslConnectorConfig.port(), is( equalTo( 666 ) ) );
  }

  @Test
  public void applyUsesUnencryptedPropsIfAval() throws Exception {
    when( props.getKeyPassword() ).thenReturn( "pass" );
    when( props.getKeyStorePassword() ).thenReturn( "pass" );
    when( props.getSslKeyStorePath() ).thenReturn( "/path/to/keystore" );
    when( props.getKeyStoreType() ).thenReturn( "JKS" );
    when( props.getSslServerPort() ).thenReturn( 8443 );
    when( props.isSslEnabled() ).thenReturn( true );

    sslConnectorConfig = new SslConnectorConfig( props, persister, encoder, promptIn );
    sslConnectorConfig.apply( container, connector );

    verify( protocol ).setSSLEnabled( true );
    verify( connector ).setSecure( true );
    verify( connector ).setScheme( "wss" );
    verify( connector ).setPort( 8443 );
  }

  @Test
  public void applyAttemptsToLoadFromEncFile() {
    when( encoder.decode( null ) ).thenReturn( "decoded" );
    when( props.isSslEnabled() ).thenReturn( true );
    when( props.getSslKeyStorePath() ).thenReturn( "/path/to/keystore" );
    when( props.getKeyStoreType() ).thenReturn( "JKS" );
    when( props.getSslServerPort() ).thenReturn( 8443 );

    sslConnectorConfig.apply( container, connector );

    verify( protocol ).setSSLEnabled( true );
    verify( connector ).setSecure( true );
    verify( connector ).setScheme( "wss" );
    verify( connector ).setPort( 8443 );
  }

  @Test
  public void applyPromptsForPasswordIfNotFoundInProps() {
    when( props.isSslEnabled() ).thenReturn( true );
    when( props.getSslKeyStorePath() ).thenReturn( "/path/to/keystore" );
    when( props.getKeyStoreType() ).thenReturn( "JKS" );
    when( props.getSslServerPort() ).thenReturn( 8443 );

    sslConnectorConfig = new SslConnectorConfig( props, persister, encoder, promptIn );
    sslConnectorConfig.apply( container, connector );

    verify( protocol ).setSSLEnabled( true );
    verify( connector ).setSecure( true );
    verify( connector ).setScheme( "wss" );
    verify( connector ).setPort( 8443 );
  }

  @Test
  public void testGetCertType(){
    Assert.assertEquals( sslConnectorConfig.getCertType(), sslConnectorConfig.DEFAULT_CERT_TYPE );
  }

  @Test
  public void testSetupSslProviderVerifiesCertificateConfiguration() throws Exception {
    // Setup mock properties with specific test values
    when( props.isSslEnabled() ).thenReturn( true );
    when( props.getKeyPassword() ).thenReturn( "specificKeyPassword" );
    when( props.getKeyStorePassword() ).thenReturn( "specificKeystorePassword" );
    when( props.getSslKeyStorePath() ).thenReturn( "/specific/path/keystore.jks" );
    when( props.getKeyStoreType() ).thenReturn( "JKS" );
    when( props.getSslServerPort() ).thenReturn( 8443 );
    when( props.getCertType() ).thenReturn( "RSA" );

    // Create a fresh instance with the passwords set
    sslConnectorConfig = new SslConnectorConfig( props, persister, encoder, promptIn );

    // Create ArgumentCaptor to capture the SSLHostConfig passed to addSslHostConfig
    ArgumentCaptor<SSLHostConfig> sslHostConfigCaptor = forClass( SSLHostConfig.class );

    // Apply SSL configuration
    sslConnectorConfig.apply( container, connector );

    // Capture the SSLHostConfig argument
    verify( protocol ).addSslHostConfig( sslHostConfigCaptor.capture() );

    // Get the captured SSLHostConfig
    SSLHostConfig capturedSslHostConfig = sslHostConfigCaptor.getValue();

    // Verify that certificates were added to the SSL host config
    assertThat( capturedSslHostConfig.getCertificates().size(), is( 1 ) );

    // Get the certificate from the SSL host config
    org.apache.tomcat.util.net.SSLHostConfigCertificate certificate = 
        capturedSslHostConfig.getCertificates().iterator().next();

    // Verify all certificate properties are set correctly
    assertThat( certificate.getCertificateKeystoreType(), is( "JKS" ) );
    assertThat( certificate.getCertificateKeystoreFile(), is( "/specific/path/keystore.jks" ) );
    assertThat( certificate.getCertificateKeyPassword(), is( "specificKeyPassword" ) );
    assertThat( certificate.getCertificateKeystorePassword(), is( "specificKeystorePassword" ) );
    assertThat( certificate.getType().name(), is( "RSA" ) );

    // Verify connector properties
    verify( connector ).setSecure( true );
    verify( connector ).setScheme( "wss" );
    verify( connector ).setPort( 8443 );
    verify( protocol ).setSSLEnabled( true );
  }
}
