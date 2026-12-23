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

import com.google.common.collect.ImmutableMap;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.FunctionIterator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.exception.KettleValueException;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.logging.LogLevel;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.util.Utils;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.writetolog.WriteToLogData;
import org.pentaho.di.trans.steps.writetolog.WriteToLogMeta;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;

public class WriteToLogFunction extends ConfigurableFunction<Iterator<Row>, Iterator<Row>> implements
  FlatMapFunction<Iterator<Row>, Row> {
  private static final LogChannelInterface LOG = new LogChannel( WriteToLogFunction.class );
  private static final long serialVersionUID = -9061594566328255780L;
  private static final Class<?> PKG = WriteToLogFunction.class;
  //serialized properties
  private static final String STEP_META = "WriteToLogFunction-stepMeta";
  private static final String METRICS_ACCUM = "WriteToLogFunction-metricsAccumulator";
  private static final String OPREATION_LOGGER = "WriteToLogFunction-operationLogger";
  private static final String TMPL_START1 = "------------> ";
  private static final String TMPL_START2 = "------------------------------";
  private static final String TMPL_START3 = "====================";

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_FUNCTION = "WriteToLogFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "WriteToLogFunction.Configuration";
  private static final String MSG_STEP_NAME = "WriteToLogFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "WriteToLogFunction.MetricsAccumulatorConfigured";
  private static final String MSG_OPERATION_LOGGER_CONFIGURED = "WriteToLogFunction.OperationLoggerConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "WriteToLogFunction.InitializationCompleted";
  private static final String MSG_CREATING_ITERATOR = "WriteToLogFunction.CreatingIterator";
  private static final String MSG_INITIALIZING_METADATA = "WriteToLogFunction.InitializingMetadata";
  private static final String MSG_ROW_META_LOADED = "WriteToLogFunction.RowMetaLoaded";
  private static final String MSG_METADATA_INITIALIZATION_COMPLETED = "WriteToLogFunction.MetadataInitializationCompleted";
  private static final String MSG_PROCESSING_ROW = "WriteToLogFunction.ProcessingRow";
  private static final String MSG_ROW_LIMIT_REACHED = "WriteToLogFunction.RowLimitReached";
  private static final String MSG_SETTING_UP_FIELD_INFO = "WriteToLogFunction.SettingUpFieldInfo";
  private static final String MSG_MAPPING_FIELDS = "WriteToLogFunction.MappingFields";
  private static final String MSG_FIELD_NOT_FOUND = "WriteToLogFunction.FieldNotFound";
  private static final String MSG_MAPPED_FIELD = "WriteToLogFunction.MappedField";
  private static final String MSG_USING_ALL_FIELDS = "WriteToLogFunction.UsingAllFields";
  private static final String MSG_WRITETOLOG_CONFIGURATION = "WriteToLogFunction.WriteToLogConfiguration";
  private static final String MSG_FIELDS_TO_LOG = "WriteToLogFunction.FieldsToLog";
  private static final String MSG_LOG_LEVEL = "WriteToLogFunction.LogLevel";
  private static final String MSG_LOG_MESSAGE_LENGTH = "WriteToLogFunction.LogMessageLength";
  private static final String MSG_DISPLAY_HEADER = "WriteToLogFunction.DisplayHeader";
  private static final String MSG_LIMIT_ROWS = "WriteToLogFunction.LimitRows";
  private static final String MSG_LIMIT_ROWS_NUMBER = "WriteToLogFunction.LimitRowsNumber";
  private static final String MSG_WRITING_TO_LOG = "WriteToLogFunction.WritingToLog";
  private static final String MSG_GETTING_FIELD_VALUES = "WriteToLogFunction.GettingFieldValues";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "WriteToLogFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "WriteToLogFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "WriteToLogFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "WriteToLogFunction.StepMetaConfigured";
  private static final String MSG_OPERATION_LOGGER_CONFIGURED_SET = "WriteToLogFunction.OperationLoggerConfiguredSet";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED_SET = "WriteToLogFunction.MetricsAccumulatorConfiguredSet";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "WriteToLogFunction.IgnoringUnknownKey";
  protected transient FunctionLogger operationLogger = FunctionLogger.empty();
  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient WriteToLogMeta writeToLogMeta = null;
  private transient WriteToLogData writeToLogData = null;
  private transient RowMetaInterface rowMetaInterface = null;

  public WriteToLogFunction() {
    super( null );
  }

  public WriteToLogFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator,
                             FunctionLogger operationLogger ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
    this.operationLogger = operationLogger;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OPERATION_LOGGER_CONFIGURED, operationLogger != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @Override
  protected Iterator<Row> callFunction( Iterator<Row> input ) throws Exception {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_ITERATOR ) );

    return new FunctionIterator<Row>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return input.hasNext();
      }

      @Override
      protected Row nextObject() throws Exception {
        return call( input.next() );
      }
    };
  }

  public Row call( Row input ) throws KettleStepException, KettleValueException {
    if ( writeToLogMeta == null ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_METADATA ) );

      writeToLogMeta = MetaHelper.getTypedStepMeta( stepMeta, WriteToLogMeta.class );
      writeToLogData = (WriteToLogData) writeToLogMeta.getStepData();
      TransMeta transMeta = stepMeta.getParentTransMeta();
      rowMetaInterface = transMeta.getStepFields( stepMeta.getName() );

      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROW_META_LOADED, rowMetaInterface.size() ) );

      setInfo( transMeta, writeToLogMeta, writeToLogData, rowMetaInterface );

      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METADATA_INITIALIZATION_COMPLETED ) );
    }

    metricsAccumulator.addRowIn();
    long rowNr = metricsAccumulator.getRowIn();

    if (
      !writeToLogMeta.isLimitRows() || ( writeToLogMeta.isLimitRows() && rowNr <= writeToLogMeta
        .getLimitRowsNumber() ) ) {

      if ( LOG.isRowLevel() ) {
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_PROCESSING_ROW, rowNr ) );
      }

      StringBuilder out = new StringBuilder();
      out.append( Const.CR ).append( TMPL_START1 )
        .append( BaseMessages.getString( PKG, "WriteToLog.Log.NLigne" ) ).append( TMPL_START2 )
        .append( Const.CR )
        .append( writeToLogData.logmessage )
        .append( getFields( input, writeToLogMeta, writeToLogData, rowMetaInterface ) )
        .append( Const.CR )
        .append( TMPL_START3 );
      log( writeToLogData.loglevel, out.toString() );
    } else if ( rowNr == writeToLogMeta.getLimitRowsNumber() + 1 ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_ROW_LIMIT_REACHED,
                      writeToLogMeta.getLimitRowsNumber() ) );
    }

    metricsAccumulator.addRowOut();
    return input;
  }

  private void setInfo( TransMeta transMeta, WriteToLogMeta writeToLogMeta, WriteToLogData writeToLogData,
                        RowMetaInterface rowMetaInterface ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SETTING_UP_FIELD_INFO ) );

    if ( writeToLogMeta.getFieldName() != null && writeToLogMeta.getFieldName().length > 0 ) {
      writeToLogData.fieldnrs = new int[ writeToLogMeta.getFieldName().length ];

      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_FIELDS, writeToLogMeta.getFieldName().length ) );

      for ( int i = 0; i < writeToLogData.fieldnrs.length; i++ ) {
        writeToLogData.fieldnrs[ i ] = rowMetaInterface.indexOfValue( writeToLogMeta.getFieldName()[ i ] );
        if ( writeToLogData.fieldnrs[ i ] < 0 ) {
          String errorMsg = BaseMessages.getString( PKG, "WriteToLog.Log.CanNotFindField",
                                                   writeToLogMeta.getFieldName()[ i ] );
          LOG.logError( BaseMessages.getString( PKG, MSG_FIELD_NOT_FOUND, writeToLogMeta.getFieldName()[ i ], errorMsg ) );
          throw new SparkEngineException( errorMsg );
        }
        LOG.logDebug( BaseMessages.getString( PKG, MSG_MAPPED_FIELD, writeToLogMeta.getFieldName()[ i ],
                        writeToLogData.fieldnrs[ i ] ) );
      }
    } else {
      writeToLogData.fieldnrs = new int[ rowMetaInterface.size() ];
      for ( int i = 0; i < writeToLogData.fieldnrs.length; i++ ) {
        writeToLogData.fieldnrs[ i ] = i;
      }
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_USING_ALL_FIELDS, rowMetaInterface.size() ) );
    }

    writeToLogData.fieldnr = writeToLogData.fieldnrs.length;
    writeToLogData.loglevel = writeToLogMeta.getLogLevelByDesc();
    writeToLogData.logmessage = Const.NVL( transMeta.environmentSubstitute( writeToLogMeta.getLogMessage() ), "" );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_WRITETOLOG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FIELDS_TO_LOG, writeToLogData.fieldnr ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOG_LEVEL, writeToLogData.loglevel ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LOG_MESSAGE_LENGTH, writeToLogData.logmessage.length() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DISPLAY_HEADER, writeToLogMeta.isDisplayHeader() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LIMIT_ROWS, writeToLogMeta.isLimitRows() ) );
    if ( writeToLogMeta.isLimitRows() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_LIMIT_ROWS_NUMBER, writeToLogMeta.getLimitRowsNumber() ) );
    }

    if ( !Utils.isEmpty( writeToLogData.logmessage ) ) {
      writeToLogData.logmessage += Const.CR + Const.CR;
    }
  }

  private void log( LogLevel loglevel, String msg ) {
    if ( LOG.isRowLevel() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_WRITING_TO_LOG, loglevel ) );
    }

    switch ( loglevel ) {
      case ERROR:
        LOG.logRowlevel( msg );
        operationLogger.error( msg );
        break;
      case MINIMAL:
        LOG.logRowlevel( msg );
        operationLogger.minimal( msg );
        break;
      case BASIC:
        LOG.logRowlevel( msg );
        operationLogger.basic( msg );
        break;
      case DETAILED:
        LOG.logRowlevel( msg );
        operationLogger.detailed( msg );
        break;
      case DEBUG:
        LOG.logRowlevel( msg );
        operationLogger.debug( msg );
        break;
      case ROWLEVEL:
        LOG.logRowlevel( msg );
        operationLogger.trace( msg );
        break;
      case NOTHING:
      default:
        break;
    }
  }

  private String getFields( Row row, WriteToLogMeta writeToLogMeta, WriteToLogData writeToLogData,
                            RowMetaInterface rowMetaInterface ) throws KettleValueException {
    String fieldValue;
    StringBuilder out = new StringBuilder( "" );

    if ( LOG.isRowLevel() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FIELD_VALUES, writeToLogData.fieldnr ) );
    }

    for ( int i = 0; i < writeToLogData.fieldnr; i++ ) {
      fieldValue = rowMetaInterface.getString( RowUtil.getObjects( row ), writeToLogData.fieldnrs[ i ] );

      if ( writeToLogMeta.isDisplayHeader() ) {
        String fieldname = rowMetaInterface.getFieldNames()[ writeToLogData.fieldnrs[ i ] ];
        out.append( fieldname + " = " + fieldValue + Const.CR );
      } else {
        out.append( fieldValue + Const.CR );
      }
    }
    return out.toString();
  }


  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      STEP_META, new SerializableStepMeta( stepMeta ),
      OPREATION_LOGGER, operationLogger,
      METRICS_ACCUM, metricsAccumulator );


    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    switch ( key ) {
      case STEP_META:
        stepMeta = ( (SerializableStepMeta) value ).getStepMeta();
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_META_CONFIGURED, stepMeta.getName() ) );
        break;
      case OPREATION_LOGGER:
        operationLogger = (FunctionLogger) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OPERATION_LOGGER_CONFIGURED_SET ) );
        break;
      case METRICS_ACCUM:
        metricsAccumulator = (MetricsAccumulator) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED_SET ) );
        break;
      default:
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
        break;
    }
  }

}
