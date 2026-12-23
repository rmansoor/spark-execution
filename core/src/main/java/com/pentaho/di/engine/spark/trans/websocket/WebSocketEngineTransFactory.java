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

package com.pentaho.di.engine.spark.trans.websocket;

import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LoggingObjectInterface;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransFactory;
import org.pentaho.di.trans.TransMeta;

import java.net.URI;

public class WebSocketEngineTransFactory implements TransFactory {

  /**
   * Creates a {@link Trans} Object for the WebSocketEngineTransFactory type
   *
   * @param parent
   * @param rep
   * @param name
   * @param dirname
   * @param filename
   * @param parentTransMeta
   * @return Trans
   * @return Trans
   */
  @Override
  public Trans create( TransMeta parent, Repository rep, String name, String dirname, String filename,
                       TransMeta parentTransMeta ) throws KettleException {
    return createTransWebSocketEngineAdapter( parent );
  }

  /**
   * Creates a {@link Trans} Object for the WebSocketEngineTransFactory type
   *
   * @param transMeta
   * @param loggingObjectInterface
   * @return Trans
   */
  @Override
  public Trans create( TransMeta transMeta, LoggingObjectInterface loggingObjectInterface ) throws KettleException {
    return createTransWebSocketEngineAdapter( transMeta );
  }

  private Trans createTransWebSocketEngineAdapter( TransMeta transMeta ) {
    String protocol = transMeta.environmentSubstitute( transMeta.getVariable( "engine.scheme" ) );
    String url = transMeta.environmentSubstitute( transMeta.getVariable( "engine.url" ) );

    URI uri = URI.create( protocol + url );

    //default value for ssl for now false
    boolean ssl = "https".equalsIgnoreCase( uri.getScheme() ) || "wss".equalsIgnoreCase( uri.getScheme() );
    return new TransWebSocketEngineAdapter( transMeta, uri.getHost(), uri.getPort(), ssl );
  }
}
