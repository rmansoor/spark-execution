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

import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.functions.StreamLookupFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.streamlookup.StreamLookupMeta;

import java.util.List;
import java.util.Map;
import java.util.Optional;

@DatasetTunable
@SparkOperationMapping( stepIds = { "StreamLookup" } )
public class StreamLookupSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = StreamLookupSparkOperation.class;
  private static final LogChannelInterface LOG = new LogChannel( StreamLookupSparkOperation.class );

  // Message keys
  private static final String NO_LKP_STEP_SPECIFIED = "StreamLookupSparkOperation.NoLookupStepSpecified";
  private static final String INITIALIZING_OPERATION = "StreamLookupSparkOperation.InitializingOperation";
  private static final String STEP_NAME = "StreamLookupSparkOperation.StepName";
  private static final String META_RETRIEVED = "StreamLookupSparkOperation.MetaRetrieved";
  private static final String NO_LOOKUP_STEP_ERROR = "StreamLookupSparkOperation.NoLookupStepError";
  private static final String INFO_STREAM_NAME = "StreamLookupSparkOperation.InfoStreamName";
  private static final String INITIALIZATION_COMPLETED = "StreamLookupSparkOperation.InitializationCompleted";
  private static final String APPLYING_OPERATION = "StreamLookupSparkOperation.ApplyingOperation";
  private static final String TOTAL_INPUT_DATASETS = "StreamLookupSparkOperation.TotalInputDatasets";
  private static final String INFO_STREAM_OPERATION = "StreamLookupSparkOperation.InfoStreamOperation";
  private static final String DATA_STREAM_OPERATION = "StreamLookupSparkOperation.DataStreamOperation";
  private static final String BROADCASTING_INFO_STREAM = "StreamLookupSparkOperation.BroadcastingInfoStream";
  private static final String USING_EMPTY_DATASET = "StreamLookupSparkOperation.UsingEmptyDataset";
  private static final String RETRIEVING_ROW_METADATA = "StreamLookupSparkOperation.RetrievingRowMetadata";
  private static final String CREATING_STRUCT_TYPE = "StreamLookupSparkOperation.CreatingStructType";
  private static final String APPLYING_TRANSFORMATION = "StreamLookupSparkOperation.ApplyingTransformation";
  private static final String APPLY_COMPLETED = "StreamLookupSparkOperation.ApplyCompleted";
  private static final String INFO_STREAM_NOT_FOUND = "StreamLookupSparkOperation.InfoStreamNotFound";
  private static final String COLLECTING_LOOKUP_DATA = "StreamLookupSparkOperation.CollectingLookupData";
  private static final String COLLECTED_ROWS = "StreamLookupSparkOperation.CollectedRows";
  private static final String BROADCAST_CREATED = "StreamLookupSparkOperation.BroadcastCreated";

  private final JavaSparkContext sparkContext;
  private final String infoStreamName;
  private final StepMeta stepMeta;
  private StreamLookupMeta streamLookupMeta;

  public StreamLookupSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                                     JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_OPERATION, operation.getId() ) );

    this.sparkContext = sparkContext;
    this.stepMeta = stepMeta;
    LOG.logRowlevel( BaseMessages.getString( PKG, STEP_NAME, stepMeta.getName() ) );

    this.streamLookupMeta = MetaHelper.getTypedStepMeta( stepMeta, StreamLookupMeta.class );
    LOG.logRowlevel( BaseMessages.getString( PKG, META_RETRIEVED ) );

    //get the name of info stream step name
    if ( streamLookupMeta.getStepIOMeta().getInfoStreams().get( 0 ) == null
      || streamLookupMeta.getStepIOMeta().getInfoStreams().get( 0 ).getStepMeta() == null ) {
      LOG.logError( BaseMessages.getString( PKG, NO_LOOKUP_STEP_ERROR ) );
      throw new SparkEngineException( BaseMessages.getString( PKG, NO_LKP_STEP_SPECIFIED ) );
    }
    infoStreamName = streamLookupMeta.getStepIOMeta().getInfoStreams().get( 0 ).getStepMeta().getName();
    LOG.logRowlevel( BaseMessages.getString( PKG, INFO_STREAM_NAME, infoStreamName ) );
    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( StreamLookupSparkOperation::new, StreamLookupFunction::new );
  }

  @Override public void apply( Subscriber subscriber ) {
    LOG.logDebug( BaseMessages.getString( PKG, APPLYING_OPERATION, getId() ) );

    Map<SparkOperation, Dataset<Row>> inputs = subscriber.getDatasetInputs();
    LOG.logRowlevel( BaseMessages.getString( PKG, TOTAL_INPUT_DATASETS, inputs.size() ) );

    SparkOperation infoStreamOp = inputs.keySet().stream()
      .filter( sparkOp -> infoStreamName.equals( sparkOp.getId() ) ).findFirst()
      .orElse( null );
    SparkOperation dataStreamOp = inputs.keySet().stream()
      .filter( sparkOp -> !infoStreamName.equals( sparkOp.getId() ) ).findFirst()
      .orElse( null );
    String dataStreamName = dataStreamOp != null ? dataStreamOp.getId() : null;

    LOG.logRowlevel( BaseMessages.getString( PKG, INFO_STREAM_OPERATION,
      ( infoStreamOp != null ? infoStreamOp.getId() : "null" ) ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, DATA_STREAM_OPERATION,
      ( dataStreamOp != null ? dataStreamOp.getId() : "null" ) ) );

    if ( infoStreamOp != null ) {
      LOG.logDebug( BaseMessages.getString( PKG, BROADCASTING_INFO_STREAM ) );
      Broadcast<List<Row>> infoStream = broadcastInfoStream( inputs.get( infoStreamOp ) );

      Dataset<Row> data = dataStreamOp != null ? inputs.get( dataStreamOp ) : this.emptyDataset();
      if ( dataStreamOp == null ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, USING_EMPTY_DATASET ) );
      }

      LOG.logRowlevel( BaseMessages.getString( PKG, RETRIEVING_ROW_METADATA ) );
      RowMetaInterface rowMeta = MetaHelper.getRowMeta( streamLookupMeta.getParentStepMeta() );

      LOG.logRowlevel( BaseMessages.getString( PKG, CREATING_STRUCT_TYPE ) );
      StructType structType = new StructTypeMapper( rowMeta ).schema();

      LOG.logDebug( BaseMessages.getString( PKG, APPLYING_TRANSFORMATION ) );
      Dataset<Row> result = data.mapPartitions(
        new StreamLookupFunction( operationUUID, stepMeta, infoStream, dataStreamName,
          subscriber.getMetricsAccumulator() )
          .asRegisteredFunction( stepMeta.getStepID() ).toMapPartitionsFunction(), Encoders.row( structType ) );

      subscriber.setDatasetOutput( result );
      LOG.logDebug( BaseMessages.getString( PKG, APPLY_COMPLETED, getId() ) );
    } else {
      LOG.logError( BaseMessages.getString( PKG, INFO_STREAM_NOT_FOUND, infoStreamName ) );
    }
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  private Broadcast<List<Row>> broadcastInfoStream( Dataset<Row> infoStreamRDD ) {
    LOG.logDebug( BaseMessages.getString( PKG, COLLECTING_LOOKUP_DATA ) );

    List<Row> lookupData = infoStreamRDD.collectAsList();
    LOG.logRowlevel( BaseMessages.getString( PKG, COLLECTED_ROWS, lookupData.size() ) );

    Broadcast<List<Row>> broadcast = sparkContext.broadcast( lookupData );
    LOG.logRowlevel( BaseMessages.getString( PKG, BROADCAST_CREATED ) );

    return broadcast;
  }
}
