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
import com.google.common.primitives.Ints;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.FunctionIterator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.textfileoutput.TextFileField;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutput;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputData;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputMeta;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Converts Row objects to a String using Kettle's TextFileOutput logic to construct delimited text. Note that this same
 * logic is used for ConcatFields in Kettle.  Should be possible to enhance this function to support native
 * ConcatFields.
 */
public class FileOutputContentFunction extends ConfigurableFunction<Iterator<Row>, Iterator<String>>
  implements MapPartitionsFunction<Row, String> {
  private static final LogChannelInterface LOG = new LogChannel( FileOutputContentFunction.class );
  private static final Class<?> PKG = FileOutputContentFunction.class;

  //messages
  private static final String ERROR_COLUMN_VALIDATION = "FileOutputContentFunction.ColumnNameValidation";
  private static final String MSG_INITIALIZING_FUNCTION = "FileOutputContentFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "FileOutputContentFunction.Configuration";
  private static final String MSG_STEP_NAME = "FileOutputContentFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "FileOutputContentFunction.MetricsAccumulatorConfigured";
  private static final String MSG_TRANS_LOGGER_CONFIGURED = "FileOutputContentFunction.TransLoggerConfigured";
  private static final String MSG_OPERATION_LOGGER_CONFIGURED = "FileOutputContentFunction.OperationLoggerConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "FileOutputContentFunction.InitializationCompleted";
  private static final String MSG_INITIALIZING_PROCESSING = "FileOutputContentFunction.InitializingProcessing";
  private static final String MSG_METADATA_LOADED = "FileOutputContentFunction.MetadataLoaded";
  private static final String MSG_OUTPUT_ROW_META_FIELDS = "FileOutputContentFunction.OutputRowMetaFields";
  private static final String MSG_OUTPUT_FIELDS_COUNT = "FileOutputContentFunction.OutputFieldsCount";
  private static final String MSG_OUTPUT_FIELD_NAMES = "FileOutputContentFunction.OutputFieldNames";
  private static final String MSG_FIELD_INDEXES_CALCULATED = "FileOutputContentFunction.FieldIndexesCalculated";
  private static final String MSG_STEP_INITIALIZED = "FileOutputContentFunction.StepInitialized";
  private static final String MSG_CREATING_ITERATOR = "FileOutputContentFunction.CreatingIterator";
  private static final String MSG_VALIDATING_COLUMNS = "FileOutputContentFunction.ValidatingColumns";
  private static final String MSG_COLUMN_VALIDATION_SUCCESSFUL = "FileOutputContentFunction.ValidationSuccessful";
  private static final String MSG_VALIDATING_FIELDS = "FileOutputContentFunction.ValidatingFields";
  private static final String MSG_ALL_FIELDS_VALIDATED = "FileOutputContentFunction.AllFieldsValidated";
  private static final String MSG_COLUMN_VALIDATION_FAILED = "FileOutputContentFunction.ValidationFailed";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "FileOutputContentFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "FileOutputContentFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "FileOutputContentFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "FileOutputContentFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "FileOutputContentFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_TRANS_LOGGER_CONFIGURED2 = "FileOutputContentFunction.TransLoggerConfigured2";
  private static final String MSG_OPERATION_LOGGER_CONFIGURED2 = "FileOutputContentFunction.OperationLoggerConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "FileOutputContentFunction.IgnoringUnknownKey";

  //serialized properties
  private static final String STEP_META = "FileOutputContentFunction-stepMeta";
  private static final String METRICS_ACCUM = "FileOutputContentFunction-metricsAccumulator";
  private static final String TRANS_LOGGER = "FileOutputContentFunction-transLogger";
  private static final String OPERATION_LOGGER = "FileOutputContentFunction-operationLogger";

  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient FunctionLogger transLogger;
  private transient FunctionLogger operationLogger;
  private boolean isFirst;

  public FileOutputContentFunction() {
    super( null );
  }

  public FileOutputContentFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator,
                                    FunctionLogger transLogger, FunctionLogger operationLogger ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
    this.transLogger = transLogger;
    this.operationLogger = operationLogger;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TRANS_LOGGER_CONFIGURED, transLogger != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OPERATION_LOGGER_CONFIGURED, operationLogger != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @Override
  protected Iterator<String> callFunction( Iterator<Row> rowIterator ) throws Exception {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_PROCESSING ) );

    this.isFirst = true;

    TextFileOutput step = Util.getTypedStep( stepMeta, TextFileOutput.class );

    TextFileOutputMeta textFileOutputMeta = (TextFileOutputMeta) step.getStepMeta().getStepMetaInterface();
    textFileOutputMeta.setDoNotOpenNewFileInit( true );
    TextFileOutputData textFileOutputData = (TextFileOutputData) textFileOutputMeta.getStepData();
    textFileOutputData.outputRowMeta =
      MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), stepMeta.getName() ).clone();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METADATA_LOADED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_ROW_META_FIELDS, textFileOutputData.outputRowMeta.size() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_FIELDS_COUNT, textFileOutputMeta.getOutputFields() != null ? textFileOutputMeta.getOutputFields().length : 0 ) );
    if ( textFileOutputMeta.getOutputFields() != null ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_OUTPUT_FIELD_NAMES,
                       Arrays.stream( textFileOutputMeta.getOutputFields() )
                         .map( TextFileField::getName )
                         .collect( Collectors.joining( ", " ) ) ) );
    }

    // set fieldnrs- containing indexes from rowmeta of columns that will be projected in the output
    textFileOutputData.fieldnrs = Ints.toArray( Arrays.stream( textFileOutputMeta.getOutputFields() )
      .map( TextFileField::getName )
      .map( textFileOutputData.outputRowMeta::indexOfValue )
      .collect( Collectors.toList() ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FIELD_INDEXES_CALCULATED, textFileOutputData.fieldnrs.length ) );

    step.init( textFileOutputMeta, textFileOutputData );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_INITIALIZED ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_CREATING_ITERATOR ) );

    return new FunctionIterator<String>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return rowIterator.hasNext();
      }

      @Override
      protected String nextObject() throws Exception {

        Row row = rowIterator.next();
        try ( OutputStream writer = new ByteArrayOutputStream() ) {
          if ( isFirst ) {
            isFirst = false;
            LOG.logRowlevel( BaseMessages.getString( PKG, MSG_VALIDATING_COLUMNS ) );
            validateColumnNames( stepMeta, row );
            LOG.logRowlevel( BaseMessages.getString( PKG, MSG_COLUMN_VALIDATION_SUCCESSFUL ) );
          }
          metricsAccumulator.addRowIn();
          textFileOutputData.writer = writer;
          step.writeRow( textFileOutputData.outputRowMeta, RowUtil.getObjects( row ) );
          //metric - rowsIn and rowsOut
          metricsAccumulator.addRowOut();
          return writer.toString();
        } catch ( Exception e ) {
          throw new SparkEngineException( e.getMessage() );
        }
      }
    };
  }

  // Validation logic added since TextFile
  private void validateColumnNames( StepMeta stepMeta, Row row ) throws InvalidColumnException {
    TextFileOutputMeta textFileOutputMeta = (TextFileOutputMeta) stepMeta.getStepMetaInterface();
    TextFileField[] outputFields = textFileOutputMeta.getOutputFields();
    List<String> rowFields = RowUtil.getColumnNames( row );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_VALIDATING_FIELDS,
                  outputFields.length, rowFields.size() ) );

    for ( TextFileField outputField : outputFields ) {
      if ( !rowFields.contains( outputField.getName() ) ) {
        String errorMsg = BaseMessages.getString( PKG, ERROR_COLUMN_VALIDATION, outputField.getName() );
        LOG.logError( BaseMessages.getString( PKG, MSG_COLUMN_VALIDATION_FAILED, errorMsg ) );
        throw new InvalidColumnException( errorMsg );
      }
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ALL_FIELDS_VALIDATED ) );
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      STEP_META, new SerializableStepMeta( stepMeta ),
      METRICS_ACCUM, metricsAccumulator,
      TRANS_LOGGER, transLogger,
      OPERATION_LOGGER, operationLogger );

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
      case METRICS_ACCUM:
        metricsAccumulator = (MetricsAccumulator) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED2 ) );
        break;
      case TRANS_LOGGER:
        transLogger = (FunctionLogger) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TRANS_LOGGER_CONFIGURED2 ) );
        break;
      case OPERATION_LOGGER:
        operationLogger = (FunctionLogger) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OPERATION_LOGGER_CONFIGURED2 ) );
        break;
      default:
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
        break;
    }
  }

  class InvalidColumnException extends Exception {
    private static final long serialVersionUID = 3999916281891222715L;

    public InvalidColumnException( String message ) {
      super( message );
    }
  }

}
