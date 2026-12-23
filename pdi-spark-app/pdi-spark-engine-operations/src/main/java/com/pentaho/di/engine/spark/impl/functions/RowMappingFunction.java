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
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.io.Serializable;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.stream.Collectors;

public class RowMappingFunction extends ConfigurableFunction<Iterator<Row>, Iterator<Row>>
  implements MapPartitionsFunction<Row, Row> {
  private static final LogChannelInterface LOG = new LogChannel( RowMappingFunction.class );
  private static final long serialVersionUID = 7659889265814619250L;
  private static final Class<?> PKG = RowMappingFunction.class;
  //messages
  private static final String FIELD_NOT_FOUND = "KettleRowMappingFunction.CantFindField";
  private static final String MSG_INITIALIZING_FUNCTION = "RowMappingFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "RowMappingFunction.Configuration";
  private static final String MSG_STEP_NAME = "RowMappingFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "RowMappingFunction.MetricsAccumulatorConfigured";
  private static final String MSG_STRUCT_TYPE_MAPPER_INITIALIZED = "RowMappingFunction.StructTypeMapperInitialized";
  private static final String MSG_INITIALIZATION_COMPLETED = "RowMappingFunction.InitializationCompleted";
  private static final String MSG_INITIALIZING_ROW_MAPPING = "RowMappingFunction.InitializingRowMapping";
  private static final String MSG_ROW_META_LOADED = "RowMappingFunction.RowMetaLoaded";
  private static final String MSG_ROW_META_FIELD_NAMES = "RowMappingFunction.RowMetaFieldNames";
  private static final String MSG_CACHING_SCHEMA = "RowMappingFunction.CachingSchema";
  private static final String MSG_SCHEMA_CACHED = "RowMappingFunction.SchemaCached";
  private static final String MSG_CREATING_ITERATOR = "RowMappingFunction.CreatingIterator";
  private static final String MSG_MAPPING_ROW = "RowMappingFunction.MappingRow";
  private static final String MSG_INPUT_COLUMN_NAMES = "RowMappingFunction.InputColumnNames";
  private static final String MSG_FIELD_NOT_FOUND_ERROR = "RowMappingFunction.FieldNotFoundError";
  private static final String MSG_MAPPED_FIELD = "RowMappingFunction.MappedField";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "RowMappingFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "RowMappingFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "RowMappingFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "RowMappingFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED_SET = "RowMappingFunction.MetricsAccumulatorConfiguredSet";
  private static final String MSG_STRUCT_TYPE_MAPPER_CONFIGURED = "RowMappingFunction.StructTypeMapperConfigured";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "RowMappingFunction.IgnoringUnknownKey";
  protected transient StructType schema;
  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient StructTypeMapper structTypeMapper;

  public RowMappingFunction() {
    super( null );
  }

  public RowMappingFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
    this.structTypeMapper = new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STRUCT_TYPE_MAPPER_INITIALIZED ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  @Override
  protected Iterator<Row> callFunction( Iterator<Row> rowIterator ) throws Exception {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZING_ROW_MAPPING ) );

    RowMetaInterface rowMeta = stepMeta.getParentTransMeta().getStepFields( stepMeta );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ROW_META_LOADED, rowMeta.size() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_ROW_META_FIELD_NAMES, String.join( ", ", rowMeta.getFieldNames() ) ) );

    // Cache the schema to limit the object creation
    if ( null == schema ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CACHING_SCHEMA ) );
      schema = structTypeMapper.schema();
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_SCHEMA_CACHED, schema.fields().length ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_CREATING_ITERATOR ) );

    return new FunctionIterator<Row>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return rowIterator.hasNext();
      }

      @Override
      protected Row nextObject() throws Exception {
        metricsAccumulator.addRowIn();
        Row row = toRow( rowIterator.next(), rowMeta );
        metricsAccumulator.addRowOut();
        return row;
      }
    };
  }

  private Row toRow( Row row, RowMetaInterface rowMeta ) {
    if ( LOG.isRowLevel() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_ROW,
                       row.size(), rowMeta.size() ) );
    }

    List<String> columnNames = RowUtil.getColumnNames( row ).stream().map( String::toLowerCase )
      .collect( Collectors.toList() );

    if ( LOG.isRowLevel() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_COLUMN_NAMES, String.join( ", ", columnNames ) ) );
    }

    List<Object> values =
      rowMeta.getValueMetaList().stream().map( meta -> {
        int rowIndex = columnNames.indexOf( meta.getName().toLowerCase() );
        // Column wasn't found
        if ( -1 == rowIndex ) {
          String errorMsg = BaseMessages.getString( PKG, FIELD_NOT_FOUND, meta.getName() );
          LOG.logError( BaseMessages.getString( PKG, MSG_FIELD_NOT_FOUND_ERROR,
                       meta.getName(), String.join( ", ", columnNames ) ) );
          throw new NoSuchElementException( errorMsg );
        }
        if ( LOG.isRowLevel() ) {
          LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPED_FIELD, meta.getName(), rowIndex ) );
        }
        return RowUtil.getObjects( row )[ rowIndex ];
      } ).collect( Collectors.toList() );

    return new GenericRowWithSchema( values.toArray(), schema );
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      SerializableStepMeta.class.getName(), new SerializableStepMeta( stepMeta ),
      MetricsAccumulator.class.getName(), metricsAccumulator,
      StructTypeMapper.class.getName(), structTypeMapper );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    if ( Objects.equals( key, SerializableStepMeta.class.getName() ) ) {
      SerializableStepMeta delegate = (SerializableStepMeta) value;
      stepMeta = delegate.getStepMeta();
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_META_CONFIGURED, stepMeta.getName() ) );
    } else if ( Objects.equals( key, MetricsAccumulator.class.getName() ) ) {
      metricsAccumulator = (MetricsAccumulator) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED_SET ) );
    } else if ( Objects.equals( key, StructTypeMapper.class.getName() ) ) {
      structTypeMapper = (StructTypeMapper) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STRUCT_TYPE_MAPPER_CONFIGURED ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
    }
  }
}
