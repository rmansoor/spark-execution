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

package com.pentaho.di.engine.spark.trans.websocket.exception;

import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettleException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Created by fcamara on 8/17/17.
 */
public class MessageEventFireEventException extends KettleException {

  private static final long serialVersionUID = 1107793379573661562L;

  private List<Exception> handlerExceptions;

  public MessageEventFireEventException( final String message ) {
    super( message );
  }

  public void addHandlerException( final Exception e ) {
    if ( handlerExceptions == null ) {
      handlerExceptions = new ArrayList<>();
    }
    handlerExceptions.add( e );
  }

  private List<Exception> getHandlerExceptions() {
    if ( handlerExceptions != null ) {
      return handlerExceptions;
    }
    return Collections.emptyList();
  }

  @Override
  public String getMessage() {
    StringBuilder retval = new StringBuilder();
    retval.append( Const.CR ).append( super.getMessage() ).append( Const.CR );

    List<Exception> exceptions = getHandlerExceptions();
    for ( Exception e : exceptions ) {
      String message = e.getMessage();
      if ( message != null ) {
        retval.append( message ).append( Const.CR );
      } else {
        // Add with stack trace elements of cause...
        StackTraceElement[] ste = e.getStackTrace();
        for ( int i = ste.length - 1; i >= 0; i-- ) {
          retval.append( " at " ).append( ste[ i ].getClassName() )
            .append( "." )
            .append( ste[ i ].getMethodName() )
            .append( " (" )
            .append( ste[ i ].getFileName() )
            .append( ":" )
            .append( ste[ i ].getLineNumber() )
            .append( ")" )
            .append( Const.CR );
        }
      }
    }
    return retval.toString();
  }
}
