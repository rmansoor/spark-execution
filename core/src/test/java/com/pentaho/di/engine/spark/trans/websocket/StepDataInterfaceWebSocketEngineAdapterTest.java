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

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.engine.api.model.Operation;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_INIT;

@RunWith( MockitoJUnitRunner.class )
public class StepDataInterfaceWebSocketEngineAdapterTest {
  @Mock private Operation op;
  private MessageEventService messageEventService;
  private StepDataInterfaceWebSocketEngineAdapter stepDataInterfaceWebSocketEngineAdapter;

  @Before
  public void before() throws KettleException {
    when( op.getId() ).thenReturn( "Operation ID" );
    messageEventService = new MessageEventService();

    stepDataInterfaceWebSocketEngineAdapter =
      new StepDataInterfaceWebSocketEngineAdapter( op, messageEventService );
  }

  @Test
  public void testHandlerCreation() throws KettleException {
    assertTrue( messageEventService.hasHandlers( Util.getOperationStatusEvent( op.getId() ) ) );
    assertTrue( messageEventService.getHandlersFor( Util.getOperationStatusEvent( op.getId() ) ).size() == 1 );
  }

  @Test
  public void testInitValues() throws KettleException {
    //init values only
    assertTrue( stepDataInterfaceWebSocketEngineAdapter.getStatus() == STATUS_INIT );
    assertTrue( stepDataInterfaceWebSocketEngineAdapter.isInitialising() );
    assertFalse( stepDataInterfaceWebSocketEngineAdapter.isEmpty() );
    assertFalse( stepDataInterfaceWebSocketEngineAdapter.isRunning() );
    assertFalse( stepDataInterfaceWebSocketEngineAdapter.isIdle() );
    assertFalse( stepDataInterfaceWebSocketEngineAdapter.isDisposed() );
    assertFalse( stepDataInterfaceWebSocketEngineAdapter.isFinished() );
  }
}
