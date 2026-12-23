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

import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.events.FinalOperationEvent;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.DummyRowFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.trans.step.StepMeta;

import java.util.Optional;

/**
 * Base of the lakehouse output operations: the next steps get the input rows unchanged, and the subclass writes the
 * rows in a driver action. Only the written rows are counted. A failed write is sent as the step's error.
 */
public abstract class LakehouseOutputSparkOperation extends BaseSparkOperation {
  private static final LogChannelInterface LOG = new LogChannel( LakehouseOutputSparkOperation.class );

  protected final transient StepMeta stepMeta;
  protected final transient JavaSparkContext sparkContext;
  private final boolean isFinalOperation;

  protected LakehouseOutputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.sparkContext = sparkContext;
    this.isFinalOperation = operation.getHopsOut() == null || operation.getHopsOut().isEmpty();
  }

  /** @return the step id the row function is registered under */
  protected abstract String stepId();

  /** Writes the rows; runs on the driver as the step's action. */
  abstract void write( Dataset<Row> rows );

  @Override
  public void apply( Subscriber subscriber ) {
    Dataset<Row> input = subscriber.getDatasetInput().orElseGet( this::emptyDataset );
    subscriber.getExpectedOutputs().forEach( output -> subscriber.addDatasetOutput( output, input ) );
    Dataset<Row> counted = input.mapPartitions(
      new DummyRowFunction( operationUUID, subscriber.getMetricsAccumulator() )
        .asRegisteredFunction( stepId() ).toMapPartitionsFunction(),
      Encoders.row( new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) ).schema() ) );
    subscriber.registerDriverAction( () -> {
      try {
        write( counted );
        if ( isFinalOperation ) {
          FinalOperationEvent.sendEvent( sparkContext, getUUID() );
        }
      } catch ( RuntimeException e ) {
        LOG.logError( stepMeta.getName() + " failed: " + e.getMessage(), e );
        OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      }
    } );
  }

  protected String uri( String path ) {
    try {
      return FileUtil.translateUri( path, stepMeta.getParentTransMeta() );
    } catch ( FileSystemException e ) {
      throw new SparkEngineException( "Unable to translate " + path, e );
    }
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
