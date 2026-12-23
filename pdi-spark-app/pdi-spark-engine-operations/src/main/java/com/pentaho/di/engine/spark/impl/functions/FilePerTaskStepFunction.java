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

package com.pentaho.di.engine.spark.impl.functions;

import com.pentaho.di.engine.spark.impl.ops.StepFileList;
import com.pentaho.di.engine.spark.spi.KettleStepFunction;
import org.apache.spark.sql.Row;
import org.pentaho.di.trans.step.StepMeta;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

/**
 * Runs a file input step on the files named in its input partition: the input rows hold one file name each, and the
 * Kettle step reads just those files. Used to read many files in parallel with the unchanged Kettle step (JSON input,
 * Excel input).
 */
public class FilePerTaskStepFunction extends KettleStepFunction {
  private static final long serialVersionUID = 1L;

  public FilePerTaskStepFunction() {
    super();
  }

  public FilePerTaskStepFunction( String operationUuid, StepMeta stepMeta ) {
    super( operationUuid, stepMeta );
  }

  @Override
  protected Iterator<Row> callFunction( Iterator<Row> input ) throws Exception {
    List<String> files = new ArrayList<>();
    input.forEachRemaining( row -> files.add( row.getString( 0 ) ) );
    if ( files.isEmpty() ) {
      return Collections.emptyIterator();
    }
    StepMeta original = getStepMeta();
    setStepMeta( StepFileList.withFiles( original, files ) );
    try {
      return super.callFunction( Collections.emptyIterator() );
    } finally {
      // the per-file copy is only for this partition; the function may be reused for the next one
      setStepMeta( original );
    }
  }
}
