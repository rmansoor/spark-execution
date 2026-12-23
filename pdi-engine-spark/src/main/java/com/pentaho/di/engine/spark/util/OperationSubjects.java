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

import com.pentaho.di.engine.spark.impl.execution.DriverTask;
import io.reactivex.subjects.BehaviorSubject;
import io.reactivex.subjects.ReplaySubject;
import io.reactivex.subjects.Subject;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.engine.api.reporting.SubTransCreation;

/**
 * This class holds all RxJava Subjects
 * required for reporting, logging and metrics
 */
public class OperationSubjects {
  public BehaviorSubject<Status> statusSubject;
  public BehaviorSubject<Metrics> metricSubject;
  public ReplaySubject<LogEntry> loggingSubject;
  public ReplaySubject<SubTransCreation> subTransSubject;
  public Subject<DriverTask> driverTasks;

  public OperationSubjects( BehaviorSubject<Status> statusSubject,
                            BehaviorSubject<Metrics> metricSubject,
                            ReplaySubject<LogEntry> loggingSubject,
                            ReplaySubject<SubTransCreation> subTransSubject,
                            Subject<DriverTask> driverTasks ) {
    this.statusSubject = statusSubject;
    this.metricSubject = metricSubject;
    this.loggingSubject = loggingSubject;
    this.subTransSubject = subTransSubject;
    this.driverTasks = driverTasks;
  }
}
