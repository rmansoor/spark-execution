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

import jakarta.websocket.EncodeException;
import jakarta.websocket.Encoder;
import jakarta.websocket.EndpointConfig;
import org.pentaho.di.engine.api.remote.EncodeUtil;
import org.pentaho.di.engine.api.remote.Message;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;

/**
 * Writes a {@link Message} for the jakarta.websocket endpoints of the PDI client, the daemon and the Spark driver:
 * Java serialization, zipped and Base64 encoded. That is the same text as the javax.websocket MessageEncoder of
 * pdi-engine-api writes in PDI 10.1, so both ends of a connection may use either.
 */
public class MessageEncoder implements Encoder.Text<Message> {

  @Override
  public String encode( Message message ) throws EncodeException {
    try ( ByteArrayOutputStream bytes = new ByteArrayOutputStream();
          ObjectOutputStream out = new ObjectOutputStream( bytes ) ) {
      out.writeObject( message );
      out.flush();
      return EncodeUtil.encodeBase64Zipped( bytes.toByteArray() );
    } catch ( IOException e ) {
      throw new EncodeException( message, "Unable to encode " + message.getClass().getName(), e );
    }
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
