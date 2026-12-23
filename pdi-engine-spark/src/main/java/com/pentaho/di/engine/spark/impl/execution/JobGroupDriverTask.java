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
import io.reactivex.CompletableObserver;
import io.reactivex.CompletableSource;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.concurrent.FutureTask;

/**
 * Wrap DriverTask to set the Spark JobGroup settings before running spark jobs.
 * <p>
 *
 * @author fcamara
 */
public class JobGroupDriverTask extends FutureTask<Void> implements CompletableSource {
  private DriverTask driverTask;

  private JobGroupDriverTask( JavaSparkContext sparkContext, String jobGroupID, String jobGroupDescription,
                              boolean interruptOnCancel, DriverTask driverTask ) {
    super( () -> {
      sparkContext.setJobGroup( jobGroupID, jobGroupDescription, interruptOnCancel );
      driverTask.run();
    }, null );
    this.driverTask = driverTask;
  }

  public static JobGroupDriverTask create( JavaSparkContext sparkContext, String jobGroupID, String jobGroupDescription,
                                           boolean interruptOnCancel, DriverTask driverTask ) {
    return new JobGroupDriverTask( sparkContext, jobGroupID, jobGroupDescription, interruptOnCancel, driverTask );
  }

  public SparkOperation getSparkOperation() {
    return driverTask.getSparkOperation();
  }

  @Override protected void set( Void nothing ) {
    super.set( nothing );
    driverTask.getSubject().onComplete();
  }

  @Override protected void setException( Throwable t ) {
    super.setException( t );
    driverTask.getSubject().onError( t );
  }

  @Override public void subscribe( CompletableObserver cs ) {
    driverTask.getSubject().ignoreElements().subscribe( cs );
  }
}
