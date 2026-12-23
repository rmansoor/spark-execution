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

package com.pentaho.di.engine.spark.impl.events;

import org.junit.Test;

import static org.pentaho.di.core.util.Assert.assertNull;
import static org.pentaho.di.core.util.Assert.assertTrue;

/**
 * Created by fcamara on 6/15/2017.
 */
public class OperationErrorEventTest {

  @Test
  public void testThrowableOperationErrorEvent() {
    RuntimeException exception = new RuntimeException( "Exception" );
    OperationErrorEvent operationErrorEvent =
      new OperationErrorEvent( "OperationId", new RuntimeException( "testOperationErrorEvent exception" ) );

    assertTrue( "OperationId".equals( operationErrorEvent.getOperation() ) );
    assertTrue( "testOperationErrorEvent exception".equals( operationErrorEvent.getThrowable().getMessage() ) );
    assertNull( operationErrorEvent.getMessage() );
  }

  @Test
  public void testErrorMsgOperationErrorEvent() {
    RuntimeException exception = new RuntimeException( "Exception" );
    OperationErrorEvent operationErrorEvent =
      new OperationErrorEvent( "OperationId", "testOperationErrorEvent exception" );

    assertTrue( "OperationId".equals( operationErrorEvent.getOperation() ) );
    assertTrue( "testOperationErrorEvent exception".equals( operationErrorEvent.getMessage() ) );
    assertNull( operationErrorEvent.getThrowable() );
  }

  @Test
  public void testErrorMsgAndThrowableOperationErrorEvent() {
    RuntimeException exception = new RuntimeException( "Exception" );
    OperationErrorEvent operationErrorEvent =
      new OperationErrorEvent( "OperationId", "testOperationErrorEvent exception",
        new RuntimeException( "testOperationErrorEvent exception" ) );

    assertTrue( "OperationId".equals( operationErrorEvent.getOperation() ) );
    assertTrue( "testOperationErrorEvent exception".equals( operationErrorEvent.getThrowable().getMessage() ) );
    assertTrue( "testOperationErrorEvent exception".equals( operationErrorEvent.getMessage() ) );
  }
}
