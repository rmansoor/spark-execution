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
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyZeroInteractions;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class UnencryptedConnectorConfigTest {
  @Mock ApplicationProperties props;
  @Mock Connector connector;
  @Mock TomcatServletWebServerFactory container;

  @InjectMocks UnencryptedConnectorConfig connectorConfig;

  @Test
  public void testEnabled() {
    when( props.getHttpPort() ).thenReturn( 80 );
    assertThat( connectorConfig.port(), is( equalTo( 80 ) ) );
    assertThat( connectorConfig.shouldApply(), is( equalTo( true ) ) );
    connectorConfig.apply( container, connector );
    verify( connector ).setPort( 80 );
  }

  @Test
  public void testDisabled() {
    when( props.getHttpPort() ).thenReturn( -1 );
    assertThat( connectorConfig.port(), is( equalTo( -1 ) ) );
    assertThat( connectorConfig.shouldApply(), is( equalTo( false ) ) );
    connectorConfig.apply( container, connector );
    verifyZeroInteractions( connector );
    verifyZeroInteractions( container );
  }

}
