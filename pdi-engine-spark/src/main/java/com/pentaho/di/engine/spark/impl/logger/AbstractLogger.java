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

package com.pentaho.di.engine.spark.impl.logger;

import org.pentaho.di.engine.api.reporting.LogLevel;

import java.io.Serializable;
import java.util.Optional;

/**
 * Created by ccaspanello on 6/1/17.
 */
public abstract class AbstractLogger implements Serializable {

  public void basic( String message ) {
    create( LogLevel.BASIC, message, Optional.empty() );
  }

  public void basic( String message, Throwable throwable ) {
    create( LogLevel.BASIC, message, Optional.of( throwable ) );
  }

  public void error( String message ) {
    create( LogLevel.ERROR, message, Optional.empty() );
  }

  public void error( String message, Throwable throwable ) {
    create( LogLevel.ERROR, message, Optional.of( throwable ) );
  }

  public void minimal( String message ) {
    create( LogLevel.MINIMAL, message, Optional.empty() );
  }

  public void minimal( String message, Throwable throwable ) {
    create( LogLevel.MINIMAL, message, Optional.of( throwable ) );
  }

  public void detailed( String message ) {
    create( LogLevel.DETAILED, message, Optional.empty() );
  }

  public void detailed( String message, Throwable throwable ) {
    create( LogLevel.DETAILED, message, Optional.of( throwable ) );
  }

  public void debug( String message ) {
    create( LogLevel.DEBUG, message, Optional.empty() );
  }

  public void debug( String message, Throwable throwable ) {
    create( LogLevel.DEBUG, message, Optional.of( throwable ) );
  }

  public void trace( String message ) {
    create( LogLevel.TRACE, message, Optional.empty() );
  }

  public void trace( String message, Throwable throwable ) {
    create( LogLevel.TRACE, message, Optional.of( throwable ) );
  }

  abstract void create( LogLevel level, String message, Optional<Throwable> throwableOptional );
}
