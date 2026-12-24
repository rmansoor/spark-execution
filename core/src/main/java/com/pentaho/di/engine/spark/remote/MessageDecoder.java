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

package com.pentaho.di.engine.spark.remote;

import jakarta.websocket.DecodeException;
import jakarta.websocket.Decoder;
import jakarta.websocket.EndpointConfig;
import org.pentaho.di.engine.api.remote.EncodeUtil;
import org.pentaho.di.engine.api.remote.Message;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;

/** Reads what {@link MessageEncoder} (or pdi-engine-api's javax.websocket MessageEncoder) wrote. */
public class MessageDecoder implements Decoder.Text<Message> {

  @Override
  public Message decode( String text ) throws DecodeException {
    try ( ObjectInputStream in = new ObjectInputStream(
      new ByteArrayInputStream( EncodeUtil.decodeBase64Zipped( text ) ) ) ) {
      return (Message) in.readObject();
    } catch ( IOException | ClassNotFoundException | ClassCastException e ) {
      throw new DecodeException( text, "Unable to decode a message", e );
    }
  }

  @Override
  public boolean willDecode( String text ) {
    return text != null && !text.isEmpty();
  }

  @Override
  public void init( EndpointConfig config ) {
    // nothing to set up
  }

  @Override
  public void destroy() {
    // nothing to release
  }
}
