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
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.FunctionIterator;
import com.pentaho.di.engine.spark.spi.KettleRow;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.file.BaseFileInputAdditionalField;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputMeta;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputUtils;
import org.pentaho.di.trans.steps.fileinput.text.TextFileLine;

import java.io.Serializable;
import java.util.Date;
import java.util.Iterator;
import java.util.Map;

public class FileInputContentFunction extends ConfigurableFunction<Iterator<Row>, Iterator<Row>>
  implements FlatMapFunction<Iterator<Row>, Row> {

  private static final Class<?> PKG = FileInputContentFunction.class;
  private static final LogChannelInterface LOG = new LogChannel( FileInputContentFunction.class );

  private static final String MSG_INITIALIZING_FUNCTION = "FileInputContentFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "FileInputContentFunction.Configuration";
  private static final String MSG_STEP_NAME = "FileInputContentFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "FileInputContentFunction.MetricsAccumulatorConfigured";
  private static final String MSG_INITIALIZATION_COMPLETED = "FileInputContentFunction.InitializationCompleted";
  private static final String MSG_INITIALIZING_PROCESSING = "FileInputContentFunction.InitializingProcessing";
  private static final String MSG_FILE_METADATA_LOADED = "FileInputContentFunction.FileMetadataLoaded";
  private static final String MSG_ROW_META_FIELDS = "FileInputContentFunction.RowMetaFields";
  private static final String MSG_FIELD_SEPARATOR = "FileInputContentFunction.FieldSeparator";
  private static final String MSG_FIELD_ENCLOSURE = "FileInputContentFunction.FieldEnclosure";
  private static final String MSG_ESCAPE_CHARACTER = "FileInputContentFunction.EscapeCharacter";
  private static final String MSG_FILENAME_FIELD = "FileInputContentFunction.FilenameField";
  private static final String MSG_FILE_NAMES_COUNT = "FileInputContentFunction.FileNamesCount";
  private static final String MSG_CREATING_ITERATOR = "FileInputContentFunction.CreatingIterator";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "FileInputContentFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "FileInputContentFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "FileInputContentFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "FileInputContentFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "FileInputContentFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "FileInputContentFunction.IgnoringUnknownKey";

  //serialized properties
  private static final String STEP_META = "FileInputContentFunction-stepMeta";
  private static final String METRICS_ACCUM = "FileInputContentFunction-metricsAccumulator";
  private static final Object[] emptyPassthroughFields = new Object[] {};
  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;

  public FileInputContentFunction() {
    super( null );
  }

  public FileInputContentFunction( String operationUuid, StepMeta step, MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  step.getName(), operationUuid ) );

    this.stepMeta = step;
    this.metricsAccumulator = metricsAccumulator;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, step.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, step.getName() ) );
  }

  @Override
  protected Iterator<Row> callFunction( Iterator<Row> rowIterator ) throws Exception {

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_PROCESSING ) );

    TextFileInputMeta fileMeta = MetaHelper.getTypedStepMeta( stepMeta, TextFileInputMeta.class );
    RowMetaInterface rowMetaInterface = stepMeta.getParentTransMeta().getStepFields( stepMeta );
    RowMetaInterface convertRowMeta = rowMetaInterface.cloneToType( ValueMetaInterface.TYPE_STRING );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FILE_METADATA_LOADED ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROW_META_FIELDS, rowMetaInterface.size() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FIELD_SEPARATOR, fileMeta.content.separator ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_FIELD_ENCLOSURE, fileMeta.content.enclosure ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ESCAPE_CHARACTER, fileMeta.content.escapeCharacter ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_FILENAME_FIELD, fileMeta.content.filenameField ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_FILE_NAMES_COUNT, fileMeta.getFileName() != null ? fileMeta.getFileName().length : 0 ) );

    LogChannelInterface logChannelInterface = KettleLogStore.getLogChannelInterfaceFactory().create( fileMeta );
    Date theDate = new Date();
    BaseFileInputAdditionalField additionalOutputFields =
      new BaseFileInputAdditionalField();

    LOG.logDebug( BaseMessages.getString( PKG, MSG_CREATING_ITERATOR ) );

    return new FunctionIterator<Row>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return rowIterator.hasNext();
      }

      @Override
      protected Row nextObject() throws Exception {

        metricsAccumulator.addRowOut();

        TextFileLine line = new TextFileLine( rowIterator.next().mkString(), 0, null );

        Object[] targetRow = TextFileInputUtils.convertLineToRow(
          logChannelInterface,
          line,
          fileMeta,
          emptyPassthroughFields,
          0,
          rowMetaInterface,  // target rowMeta
          convertRowMeta, // fields as type String
          fileMeta.getFileName()[ 0 ], 0,
          fileMeta.content.separator,
          fileMeta.content.enclosure,
          fileMeta.content.escapeCharacter,
          null,  // TODO errorHandler
          additionalOutputFields,
          fileMeta.content.filenameField,
          StringUtils.EMPTY,
          false,
          theDate,
          StringUtils.EMPTY,
          StringUtils.EMPTY,
          StringUtils.EMPTY,
          0L );
        return new KettleRow( rowMetaInterface, targetRow );
      }
    };
  }


  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      STEP_META, new SerializableStepMeta( stepMeta ),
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
      case METRICS_ACCUM:
        metricsAccumulator = (MetricsAccumulator) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED2 ) );
        break;
      default:
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
        // No-Op
        break;
    }
  }

}
