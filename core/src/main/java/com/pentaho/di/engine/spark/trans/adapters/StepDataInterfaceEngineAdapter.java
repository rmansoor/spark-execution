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

package com.pentaho.di.engine.spark.trans.adapters;

import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.events.PDIEvent;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.trans.step.BaseStepData;
import org.pentaho.di.trans.step.StepDataInterface;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import java.util.concurrent.atomic.AtomicReference;

import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_DISPOSED;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_EMPTY;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_FINISHED;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_IDLE;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_INIT;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_PAUSED;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_RUNNING;
import static org.pentaho.di.trans.step.BaseStepData.StepExecutionStatus.STATUS_STOPPED;

/**
 * Maps AEL Status events to corresponding step state.
 */
public class StepDataInterfaceEngineAdapter implements StepDataInterface {

  private AtomicReference<BaseStepData.StepExecutionStatus> stepExecutionStatus =
    new AtomicReference<>( STATUS_INIT );

  StepDataInterfaceEngineAdapter( Operation op, ExecutionContext executionContext ) {
    executionContext.subscribe( op, Status.class, new Subscriber<PDIEvent<Operation, Status>>() {
      @Override public void onSubscribe( Subscription s ) {
        s.request( Long.MAX_VALUE );
      }

      @Override public void onNext( PDIEvent<Operation, Status> status ) {
        switch ( status.getData() ) {
          case FINISHED:
            stepExecutionStatus.set( STATUS_FINISHED );
            break;
          case FAILED:
          case STOPPED:
            stepExecutionStatus.set( STATUS_STOPPED );
            break;
          case PAUSED:
            stepExecutionStatus.set( STATUS_PAUSED );
            break;
          case RUNNING:
            stepExecutionStatus.set( STATUS_RUNNING );
            break;
        }
      }

      @Override public void onError( Throwable t ) {

      }

      @Override public void onComplete() {
        stepExecutionStatus.set( STATUS_FINISHED );

      }
    } );
  }

  @Override public BaseStepData.StepExecutionStatus getStatus() {
    return stepExecutionStatus.get();
  }

  @Override public void setStatus( BaseStepData.StepExecutionStatus stepExecutionStatus ) {
    this.stepExecutionStatus.set( stepExecutionStatus );
  }

  @Override public boolean isEmpty() {
    return stepExecutionStatus.get() == STATUS_EMPTY;
  }

  @Override public boolean isInitialising() {
    return stepExecutionStatus.get() == STATUS_INIT;
  }

  @Override public boolean isRunning() {
    return stepExecutionStatus.get() == STATUS_RUNNING;
  }

  @Override public boolean isIdle() {
    return stepExecutionStatus.get() == STATUS_IDLE;
  }

  @Override public boolean isFinished() {
    return stepExecutionStatus.get() == STATUS_FINISHED;
  }

  @Override public boolean isDisposed() {
    return stepExecutionStatus.get() == STATUS_DISPOSED;
  }
}
