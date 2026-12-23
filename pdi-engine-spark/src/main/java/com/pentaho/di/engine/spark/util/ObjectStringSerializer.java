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

package com.pentaho.di.engine.spark.util;

import com.pentaho.di.engine.spark.api.SparkEngineException;
import org.apache.commons.io.input.ClassLoaderObjectInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Base64;

/**
 * Serializes / deserializes objects as strings.
 * Needed in cases where the receiver of the serialized object
 * may not yet have the appropriate classes loaded.
 */
public class ObjectStringSerializer {

  private static final Logger log = LoggerFactory.getLogger( ObjectStringSerializer.class );

  private ObjectStringSerializer() {
    // Private constructor prevents instantiation of utility classes
  }

  @SuppressWarnings( "unchecked" )
  public static <T extends Serializable> T deser( String s, ClassLoader cl ) {
    try ( ByteArrayInputStream inputStream = new ByteArrayInputStream(
      Base64.getDecoder().decode( s ) ) ) {
      return (T) new ClassLoaderObjectInputStream( cl, inputStream ).readObject();
      //return (T) new ObjectInputStream( inputStream ).readObject();
    } catch ( IOException | ClassNotFoundException e ) {
      log.error( "Failed to deserialize.", e );
      throw new SparkEngineException( "Failed to deserialize.", e );
    }
  }

  public static <T extends Serializable> T deser( String s ) {
    return deser( s, Thread.currentThread().getContextClassLoader() );
  }


  public static <T extends Serializable> String ser( T object ) {
    try ( ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
          ObjectOutputStream objectOutputStream =
            new ObjectOutputStream( outputStream ) ) {
      objectOutputStream.writeObject( object );
      return Base64.getEncoder().encodeToString( outputStream.toByteArray() );
    } catch ( IOException e ) {
      final String canonicalName = object == null ? "(null)" : object.getClass().getCanonicalName();
      throw new SparkEngineException( "Failed to serialize: " + canonicalName, e );
    }
  }
}
