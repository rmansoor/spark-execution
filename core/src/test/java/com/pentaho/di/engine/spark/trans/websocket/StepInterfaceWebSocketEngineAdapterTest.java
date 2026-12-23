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
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Collections;

import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class StepInterfaceWebSocketEngineAdapterTest {
  @Mock private Operation op;
  private MessageEventService messageEventService;
  @Mock private StepMeta stepMeta;
  @Mock private TransMeta transMeta;
  @Mock private StepDataInterface dataInterface;
  @Mock private Trans tran;

  @Before
  public void before() throws KettleException {
    when( stepMeta.getName() ).thenReturn( "foo" );
    when( op.getId() ).thenReturn( "Operation ID" );

    messageEventService = new MessageEventService();
  }

  @Test
  public void testHandlerCreation() throws KettleException {
    new StepInterfaceWebSocketEngineAdapter( op, messageEventService, stepMeta, transMeta, dataInterface, tran,
      Collections.emptyList() );

    assertTrue( messageEventService.hasHandlers( Util.getOperationRowEvent( op.getId() ) ) );
    assertTrue( messageEventService.hasHandlers( Util.getOperationStatusEvent( op.getId() ) ) );
    assertTrue( messageEventService.hasHandlers( Util.getMetricEvents( op.getId() ) ) );

    assertTrue( messageEventService.getHandlersFor( Util.getOperationRowEvent( op.getId() ) ).size() == 1 );
    assertTrue( messageEventService.getHandlersFor( Util.getOperationStatusEvent( op.getId() ) ).size() == 1 );
    assertTrue( messageEventService.getHandlersFor( Util.getMetricEvents( op.getId() ) ).size() == 1 );

  }
}
