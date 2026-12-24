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

package com.pentaho.di.engine.spark.driver;

import com.pentaho.di.engine.spark.remote.MessageDecoder;
import com.pentaho.di.engine.spark.remote.MessageEncoder;

import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.Decoder;
import jakarta.websocket.Encoder;
import jakarta.websocket.Extension;

// Note: javax.net.ssl.SSLContext import is core Java JAAS API, not Jakarta EE
import javax.net.ssl.SSLContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Created by ccaspanello on 8/3/17.
 */
public class SparkClientConfig implements ClientEndpointConfig {
  @Override
  public List<String> getPreferredSubprotocols() {
    return new ArrayList<>();
  }

  @Override
  public List<Extension> getExtensions() {
    return new ArrayList<>();
  }

  @Override
  public Configurator getConfigurator() {
    return new Configurator();
  }

  @Override
  public List<Class<? extends Encoder>> getEncoders() {
    return Arrays.asList( MessageEncoder.class );
  }

  @Override
  public List<Class<? extends Decoder>> getDecoders() {
    return Arrays.asList( MessageDecoder.class );
  }

  @Override
  public Map<String, Object> getUserProperties() {
    return new HashMap<>();
  }

  @Override
  public SSLContext getSSLContext() {
    return null; // Default SSL context
  }
}
