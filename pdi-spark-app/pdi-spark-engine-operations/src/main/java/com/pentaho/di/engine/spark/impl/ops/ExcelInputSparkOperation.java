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

package com.pentaho.di.engine.spark.impl.ops;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.impl.functions.FilePerTaskStepFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.core.Const;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

/**
 * "Microsoft Excel input" reading its files in parallel, one file per task (see
 * {@link FilePerTaskInputSparkOperation}). Runs as a generic step when file names come from a previous step, when a
 * row limit or row number spans files, or when bad lines are written to error files.
 */
@SparkOperationMapping( stepIds = { "ExcelInput" } )
public class ExcelInputSparkOperation extends FilePerTaskInputSparkOperation {
  static final String STEP_ID = "ExcelInput";

  public ExcelInputSparkOperation( Operation operation, @SuppressWarnings( "unused" ) Transformation transformation,
                                   StepMeta stepMeta, JavaSparkContext sparkContext,
                                   @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation, stepMeta, sparkContext );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( ExcelInputSparkOperation::new, FilePerTaskStepFunction::new )
      .supporting( ExcelInputSparkOperation::isSupported );
  }

  static boolean isSupported( StepMeta stepMeta ) {
    if ( !STEP_ID.equals( stepMeta.getStepID() ) ) {
      return false;
    }
    return !"Y".equalsIgnoreCase( StepFileList.tag( stepMeta, "accept_filenames" ) )
      && !"Y".equalsIgnoreCase( StepFileList.tag( stepMeta, "error_ignored" ) )
      && StringUtils.isBlank( StepFileList.tag( stepMeta, "rownumfield" ) )
      && Const.toLong( StepFileList.tag( stepMeta, "limit" ), 0 ) <= 0
      && !StepFileList.entries( stepMeta ).isEmpty();
  }

  @Override protected String stepId() {
    return STEP_ID;
  }

  @Override protected boolean failsWithoutFiles() {
    return StepFileList.entries( stepMeta ).stream().anyMatch( e -> e.required );
  }
}
