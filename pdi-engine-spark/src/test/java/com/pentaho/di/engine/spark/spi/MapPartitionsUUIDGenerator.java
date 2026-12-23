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

package com.pentaho.di.engine.spark.spi;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterators;
import org.pentaho.di.core.logging.LogChannelInterface;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

public class MapPartitionsUUIDGenerator extends ConfigurableFunction<Iterator<Integer>, Iterator<UUID>> {
  private static final long serialVersionUID = 4147630235682997730L;
  /**
   * Randomly generated transient id to verify that configuration is transferred when serialized
   */
  private transient UUID instance = UUID.randomUUID();
  private LogChannelInterface logChannel;

  public MapPartitionsUUIDGenerator() {
    super( null );
  }

  @Override
  public LogChannelInterface getLogChannel() {
    return logChannel;
  }

  public void setLogChannel( LogChannelInterface logChannel ) {
    this.logChannel = logChannel;
  }

  @Override
  protected Iterator<UUID> callFunction( Iterator<Integer> integers ) throws Exception {
    int size = Iterators.size( integers );
    return Stream.generate( UUID::randomUUID ).limit( size ).iterator();
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    return ImmutableMap.of( "instance", instance );
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    this.instance = (UUID) value;
  }

  @Override public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }
    MapPartitionsUUIDGenerator that = (MapPartitionsUUIDGenerator) o;
    return Objects.equals( instance, that.instance );
  }

  @Override public int hashCode() {
    return Objects.hash( instance );
  }
}
