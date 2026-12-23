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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.KettleStepFunction;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.RowSet;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.streamlookup.StreamLookupData;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class StreamLookupFunction extends KettleStepFunction {
  private static final LogChannelInterface LOG = new LogChannel( StreamLookupFunction.class );
  private static final Class<?> PKG = StreamLookupFunction.class;
  //messages
  private static final String UNABLE_TO_READ_DATA = "StreamLookupFunction.UnableReadData";
  private static final String MSG_INITIALIZING_FUNCTION = "StreamLookupFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "StreamLookupFunction.Configuration";
  private static final String MSG_STEP_NAME = "StreamLookupFunction.StepName";
  private static final String MSG_DATA_STREAM_STEP_NAME = "StreamLookupFunction.DataStreamStepName";
  private static final String MSG_INFO_STREAM_CONFIGURED = "StreamLookupFunction.InfoStreamConfigured";
  private static final String MSG_INFO_STREAM_SIZE = "StreamLookupFunction.InfoStreamSize";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "StreamLookupFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "StreamLookupFunction.InitializationCompleted";
  private static final String MSG_GETTING_INPUT_ROW_META = "StreamLookupFunction.GettingInputRowMeta";
  private static final String MSG_CREATING_BASE_STEP = "StreamLookupFunction.CreatingBaseStep";
  private static final String MSG_INITIALIZING_STEP = "StreamLookupFunction.InitializingStep";
  private static final String MSG_STEP_INITIALIZED = "StreamLookupFunction.StepInitialized";
  private static final String MSG_BASE_STEP_CREATED = "StreamLookupFunction.BaseStepCreated";
  private static final String MSG_PREPARING_INFO_STREAM = "StreamLookupFunction.PreparingInfoStream";
  private static final String MSG_INFO_STREAM_NAME = "StreamLookupFunction.InfoStreamName";
  private static final String MSG_ROWSET_NOT_FOUND = "StreamLookupFunction.RowSetNotFound";
  private static final String MSG_ROWSET_FOUND = "StreamLookupFunction.RowSetFound";
  private static final String MSG_ROW_META_LOADED = "StreamLookupFunction.RowMetaLoaded";
  private static final String MSG_PROCESSING_ROWS = "StreamLookupFunction.ProcessingRows";
  private static final String MSG_INFO_STREAM_COMPLETED = "StreamLookupFunction.InfoStreamCompleted";
  private static final String MSG_UNABLE_READ_LOOKUP_DATA = "StreamLookupFunction.UnableReadLookupData";
  private static final String MSG_INFO_STREAM_PREP_COMPLETED = "StreamLookupFunction.InfoStreamPrepCompleted";
  private static final String MSG_KETTLE_EXCEPTION = "StreamLookupFunction.KettleException";
  private static final String MSG_STACK_TRACE = "StreamLookupFunction.StackTrace";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "StreamLookupFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "StreamLookupFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "StreamLookupFunction.SettingFunctionConfig";
  private static final String MSG_INFO_STREAM_CONFIGURED_SET = "StreamLookupFunction.InfoStreamConfiguredSet";
  private static final String MSG_DATA_STREAM_STEP_NAME_CONFIGURED = "StreamLookupFunction.DataStreamStepNameConfigured";

  private static final String INFO_STREAM_KEY = "StreamLookupFunction-infoStream";
  private static final String DT_STREAM_STEPNAME_KEY = "StreamLookupFunction-dataStreamStepName";

  private String dataStreamStepname;
  private Broadcast<List<Row>> infoStream;

  public StreamLookupFunction() {
    super();
  }

  public StreamLookupFunction( String operationUuid, StepMeta stepMeta,
                               Broadcast<List<Row>> infoStream, String dataStreamStepname,
                               MetricsAccumulator metricsAccumulator ) {
    super( operationUuid, stepMeta );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.infoStream = infoStream;
    this.dataStreamStepname = Strings.isNullOrEmpty( dataStreamStepname ) ? StringUtils.EMPTY : dataStreamStepname;
    setMetricsAccumulator( metricsAccumulator );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DATA_STREAM_STEP_NAME, this.dataStreamStepname ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INFO_STREAM_CONFIGURED, infoStream != null ) );
    if ( infoStream != null ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_INFO_STREAM_SIZE, infoStream.value().size() ) );
    }
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @Override protected String getInputRowMetaFromStep() {
    String result = Strings.isNullOrEmpty( dataStreamStepname ) ? null : dataStreamStepname;
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_INPUT_ROW_META, result != null ? result : "null" ) );
    return result;
  }

  @Override protected BaseStep createStep() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_BASE_STEP ) );

    final BaseStep step = Util.getTypedStep( stepMeta, BaseStep.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_STEP, step.getStepname() ) );
    step.init( step.getStepMetaInterface(), step.getStepDataInterface() );
    step.getTrans().setRunning( true );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_INITIALIZED ) );

    prepInfoStream( step );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_BASE_STEP_CREATED ) );
    return step;
  }

  private void prepInfoStream( BaseStep step ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PREPARING_INFO_STREAM ) );

    String infoStreamName = step.getStepMetaInterface().getStepIOMeta()
      .getInfoStreams().get( 0 ).getStepMeta().getName();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INFO_STREAM_NAME, infoStreamName ) );

    Optional<RowSet> rowSetLookup = step.getTrans()
      .rowsets.stream()
      .filter( rowset -> infoStreamName.equals( rowset.getOriginStepName() ) )
      .findFirst();

    try {
      assert rowSetLookup.isPresent();

      if ( !rowSetLookup.isPresent() ) {
        LOG.logError( BaseMessages.getString( PKG, MSG_ROWSET_NOT_FOUND, infoStreamName ) );
        throw new SparkEngineException( "RowSet not found for info stream: " + infoStreamName );
      }

      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROWSET_FOUND ) );

      final RowMetaInterface rowMeta = MetaHelper.getRowMeta( step.getTransMeta(), infoStreamName );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROW_META_LOADED, rowMeta.size() ) );

      int infoStreamSize = infoStream.getValue().size();
      LOG.logDebug( BaseMessages.getString( PKG, MSG_PROCESSING_ROWS, infoStreamSize ) );

      infoStream.getValue().forEach( row -> {
        metricsAccumulator.addRowIn();
        rowSetLookup.get()
          .putRow( rowMeta, RowUtil.getObjects( row ) );
      } );

      rowSetLookup.get().setDone();
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INFO_STREAM_COMPLETED ) );

      if ( ( (StreamLookupData) ( step.getStepDataInterface() ) ).readLookupValues
        && !step.processRow( step.getStepMetaInterface(), step.getStepDataInterface() ) ) {
        String errorMsg = BaseMessages.getString( PKG, UNABLE_TO_READ_DATA );
        LOG.logError( BaseMessages.getString( PKG, MSG_UNABLE_READ_LOOKUP_DATA, errorMsg ) );
        throw new SparkEngineException( errorMsg );
      }

      LOG.logDebug( BaseMessages.getString( PKG, MSG_INFO_STREAM_PREP_COMPLETED ) );
    } catch ( KettleException e ) {
      LOG.logError( BaseMessages.getString( PKG, MSG_KETTLE_EXCEPTION, e.getMessage() ) );
      LOG.logError( BaseMessages.getString( PKG, MSG_STACK_TRACE ), e );
      throw new SparkEngineException( e );
    }
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.<String, Serializable>builder()
      .putAll( super.getFunctionConfig() )
      .put( INFO_STREAM_KEY, infoStream )
      .put( DT_STREAM_STEPNAME_KEY, dataStreamStepname )
      .build();

    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    if ( Objects.equals( key, INFO_STREAM_KEY ) ) {
      infoStream = (Broadcast<List<Row>>) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INFO_STREAM_CONFIGURED_SET ) );
    } else if ( Objects.equals( key, DT_STREAM_STEPNAME_KEY ) ) {
      dataStreamStepname = (String) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DATA_STREAM_STEP_NAME_CONFIGURED, dataStreamStepname ) );
    } else {
      super.setFunctionConfig( key, value );
    }
  }

}
