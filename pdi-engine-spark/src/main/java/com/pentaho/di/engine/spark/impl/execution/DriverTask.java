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

package com.pentaho.di.engine.spark.impl.execution;

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import io.reactivex.CompletableObserver;
import io.reactivex.CompletableSource;
import io.reactivex.subjects.AsyncSubject;

import java.util.concurrent.FutureTask;

/**
 * Task to execute on the driver, provided by a {@link SparkOperation}.
 * Create by calling {@link Subscriber#registerDriverAction(Runnable)}
 * <p>
 * Created by hudak on 3/7/17.
 */
public class DriverTask extends FutureTask<Void> implements CompletableSource {
  private final SparkOperation sparkOperation;
  private final AsyncSubject<Void> subject = AsyncSubject.create();

  private DriverTask( Runnable runnable, SparkOperation sparkOperation ) {
    super( runnable, null );
    this.sparkOperation = sparkOperation;
  }

  public static DriverTask create( Runnable runnable, SparkOperation sparkOperation ) {
    return new DriverTask( runnable, sparkOperation );
  }

  public SparkOperation getSparkOperation() {
    return sparkOperation;
  }

  @Override protected void set( Void nothing ) {
    super.set( nothing );
    subject.onComplete();
  }

  @Override protected void setException( Throwable t ) {
    super.setException( t );
    subject.onError( t );
  }

  @Override public void subscribe( CompletableObserver cs ) {
    subject.ignoreElements().subscribe( cs );
  }

  public AsyncSubject<Void> getSubject() {
    return subject;
  }
}
