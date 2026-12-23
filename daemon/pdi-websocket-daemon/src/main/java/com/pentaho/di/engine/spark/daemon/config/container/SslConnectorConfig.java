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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.pentaho.di.engine.spark.daemon.ApplicationProperties;
import com.pentaho.di.engine.spark.daemon.config.MessageLoader;
import org.apache.catalina.connector.Connector;
import org.apache.coyote.http11.Http11NioProtocol;
import org.apache.tomcat.util.net.SSLHostConfig;
import org.apache.tomcat.util.net.SSLHostConfigCertificate;
import org.pentaho.di.core.encryption.TwoWayPasswordEncoderInterface;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.support.ClassPathXmlApplicationContext;
import org.springframework.context.support.FileSystemXmlApplicationContext;
import org.springframework.stereotype.Service;
import org.springframework.util.DefaultPropertiesPersister;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.Properties;

@Service class SslConnectorConfig implements ConnectorConfigService {

  private static final MessageLoader MESSAGES_LOADER = new MessageLoader( SslConnectorConfig.class );

  private static final String SPRING_CONFIG_PATH = "config/spring.xml";
  private static final String SPRING_CONFIG_FILENAME = "spring.xml";
  private static final String PW_ENCODER = "passwordEncoder";
  private static final String WSS = "wss";

  //messages
  private static final String SSL_CONF_LOAD_FROM_ENC_PROP = "SslConfig.LoadFromEncProperties";
  private static final String SSL_CNFG_FAILED_TO_LOAD_ENC_PROPERTIES = "SslConfig.FailedToLoadEncProperties";
  private static final String SSL_CNFG_PRPT_SSL_CRED = "SslConfig.PromptForSSLPasswords";
  private static final String SSL_CNFG_KEY_STORE_PASS_PROMPT = "SslConfig.KeyStorePassPrompt";
  private static final String SSL_CNFG_KEY_PASS_PROMPT = "SslConfig.KeyPassPrompt";
  private static final String SSL_CNFG_CERT_TYPE_ERROR = "SslConfig.CertTypeConfigError";
  private static final String SSL_CNFG_ENC_FILE_HEADER = "SslConfig.EncFileHeader";
  private static final String SSL_CNFG_FILE_WRT_ERROR = "SslConfig.FileWriteError";
  private static final String SSL_CNFG_ERROR = "SslConfig.Error";

  private static final String AEL_SSL_KEY_CRED = "ael.ssl.key-password";
  private static final String AEL_SSL_KEY_STR_CRED = "ael.ssl.key-store-password";
  private static final PrintStream OUT = System.out;
  protected static final SSLHostConfigCertificate.Type DEFAULT_CERT_TYPE = SSLHostConfigCertificate.Type.RSA;
  private final TwoWayPasswordEncoderInterface encoder;
  private final ApplicationProperties props;
  private final Supplier<ApplicationContext> contextSupplier =
    Suppliers.memoize( this::getAppContext );
  private final DefaultPropertiesPersister defaultPropertiesPersister;
  private final BufferedReader promptInput; // input stream for password entry,
  private String keyStorePassword;
  private String keyPassword;
  // only used if System.console() is unavailable

  @Autowired public SslConnectorConfig( ApplicationProperties props ) {
    this.props = props;
    this.keyStorePassword = props.getKeyStorePassword();
    this.keyPassword = props.getKeyPassword();
    encoder = getPasswordEncoder();
    defaultPropertiesPersister = new DefaultPropertiesPersister();
    promptInput = null;  // only used for tests
  }

  @VisibleForTesting SslConnectorConfig(
    ApplicationProperties props,
    DefaultPropertiesPersister persister,
    TwoWayPasswordEncoderInterface encoder,
    BufferedReader promptReader ) {
    this.encoder = encoder;
    this.defaultPropertiesPersister = persister;
    this.props = props;
    this.keyStorePassword = props.getKeyStorePassword();
    this.keyPassword = props.getKeyPassword();
    this.promptInput = promptReader;

  }

  private File getEncFile() {
    return new File( props.getEncFileName() );
  }

  @Override public void apply( TomcatServletWebServerFactory container, Connector connector ) {
    if ( !shouldApply() ) {
      return;
    }
    if ( !unencodedValuesPresent() ) {
      // unencoded values were not found in application.properties.
      // use encoded props.
      handleEncodedProps();
    }
    setupSslProvider( connector );
  }

  @Override public boolean shouldApply() {
    return props.isSslEnabled();
  }

  @Override public int port() {
    return props.getSslServerPort();
  }

  private void handleEncodedProps() {
    loadUnencodedValues();

    if ( !unencodedValuesPresent() ) {
      prompt();
      store();
    }
  }

  private void loadUnencodedValues() {
    final File encFile = getEncFile();
    if ( !encFile.exists() ) {
      return;
    }
    try ( InputStream in = new FileInputStream( encFile ) ) {
      OUT.println( MESSAGES_LOADER.get( SSL_CONF_LOAD_FROM_ENC_PROP,
        props.getEncFileName() ) );

      Properties valueProps = new Properties();
      defaultPropertiesPersister.load( valueProps, in );

      keyPassword =
        encoder.decode( valueProps.getProperty( AEL_SSL_KEY_CRED, null ) );
      keyStorePassword =
        encoder.decode( valueProps.getProperty( AEL_SSL_KEY_STR_CRED, null ) );

    } catch ( IOException e ) {
      OUT.println( MESSAGES_LOADER.get( SSL_CNFG_FAILED_TO_LOAD_ENC_PROPERTIES, props.getEncFileName() ) );
    }
  }


  private boolean unencodedValuesPresent() {
    return keyPassword != null && keyStorePassword != null;
  }

  private void setupSslProvider( Connector connector ) {
    Http11NioProtocol protocol = (Http11NioProtocol) connector.getProtocolHandler();
    connector.setSecure( true );
    connector.setScheme( WSS );
    connector.setPort( props.getSslServerPort() );

    protocol.setSSLEnabled( true );

    // Tomcat 10+ SSL configuration using SSLHostConfig and SSLHostConfigCertificate
    SSLHostConfig sslHostConfig = new SSLHostConfig();
    SSLHostConfigCertificate certificate =
      new SSLHostConfigCertificate( sslHostConfig, getCertType() );

    certificate.setCertificateKeystoreType( props.getKeyStoreType() );
    certificate.setCertificateKeystoreFile( props.getSslKeyStorePath() );
    certificate.setCertificateKeyPassword( keyPassword );
    certificate.setCertificateKeystorePassword( keyStorePassword );

    sslHostConfig.addCertificate( certificate );
    protocol.addSslHostConfig( sslHostConfig );
  }

  protected SSLHostConfigCertificate.Type getCertType() {
    try {
      String typeName = props.getCertType();
      return SSLHostConfigCertificate.Type.valueOf( typeName != null ? typeName : DEFAULT_CERT_TYPE.name() );
    } catch ( IllegalArgumentException e ) {
      OUT.println( MESSAGES_LOADER.get( SSL_CNFG_CERT_TYPE_ERROR, props.getCertType(), DEFAULT_CERT_TYPE ) );
      return DEFAULT_CERT_TYPE;
    }
  }

  private void prompt() {
    OUT.println( MESSAGES_LOADER.get( SSL_CNFG_PRPT_SSL_CRED ) );

    OUT.print( MESSAGES_LOADER.get( SSL_CNFG_KEY_STORE_PASS_PROMPT ) );
    keyStorePassword = readLine();
    OUT.print( MESSAGES_LOADER.get( SSL_CNFG_KEY_PASS_PROMPT ) );
    keyPassword = readLine();
  }

  private void store() {
    Properties encProps = new Properties();
    TwoWayPasswordEncoderInterface passwordEncoder = getPasswordEncoder();
    encProps.setProperty( AEL_SSL_KEY_STR_CRED, passwordEncoder.encode( keyStorePassword ) );
    encProps.setProperty( AEL_SSL_KEY_CRED, passwordEncoder.encode( keyPassword ) );

    try ( OutputStream out = new FileOutputStream( getEncFile() ) ) {
      defaultPropertiesPersister.store( encProps, out, MESSAGES_LOADER.get( SSL_CNFG_ENC_FILE_HEADER ) );
    } catch ( IOException e ) {
      OUT.println( MESSAGES_LOADER.get( SSL_CNFG_FILE_WRT_ERROR, props.getEncFileName() ) );
    }
  }

  private String readLine() {
    if ( System.console() == null ) {
      try {
        return promptInput.readLine();
      } catch ( IOException e ) {
        OUT.println( MESSAGES_LOADER.get( SSL_CNFG_ERROR ) );
      }
    } else {
      return new String( System.console().readPassword() );
    }
    return null;
  }

  private TwoWayPasswordEncoderInterface getPasswordEncoder() {
    return contextSupplier.get()
      .getBean( PW_ENCODER, TwoWayPasswordEncoderInterface.class );
  }

  /**
   * loads app context from the config/spring.xml file, if present,
   * otherwise the one from the classpath.
   * <p>
   * Using spring.xml here to allow custom implementations of the
   * TwoWayPasswordEncoderInterface to be used.
   */
  private ApplicationContext getAppContext() {
    if ( new File( SPRING_CONFIG_PATH ).exists() ) {
      return new FileSystemXmlApplicationContext( SPRING_CONFIG_PATH );
    }
    return new ClassPathXmlApplicationContext( SPRING_CONFIG_FILENAME );
  }

}
