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
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Mapping Function
 * <p>
 * Maps the column names using the hash map values (from, to)
 * <p>
 * Created by fcamara on 7/2/18.
 */
public class MappingFunction extends ConfigurableFunction<Iterator<Row>, Iterator<Row>>
  implements MapPartitionsFunction<Row, Row> {
  private static final LogChannelInterface LOG = new LogChannel( MappingFunction.class );
  private static final Class<?> PKG = MappingFunction.class;
  private static final long serialVersionUID = 1350478935998877761L;

  //serialized properties
  private static final String STEP_META = "MappingFunction-stepMeta";
  private static final String MAPPINGS = "MappingFunction-mapping";
  private static final String METRICS_ACCUM = "MappingFunction-metricsAccumulator";

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_FUNCTION = "MappingFunction.InitializingFunction";
  private static final String MSG_MAPPING_WAS_NULL = "MappingFunction.MappingWasNull";
  private static final String MSG_CONFIGURATION = "MappingFunction.Configuration";
  private static final String MSG_STEP_NAME = "MappingFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "MappingFunction.MetricsAccumulatorConfigured";
  private static final String MSG_MAPPING_ENTRIES = "MappingFunction.MappingEntries";
  private static final String MSG_MAPPING_DETAIL = "MappingFunction.MappingDetail";
  private static final String MSG_CREATING_STRUCT_TYPE = "MappingFunction.CreatingStructType";
  private static final String MSG_STRUCT_TYPE_CREATED = "MappingFunction.StructTypeCreated";
  private static final String MSG_INITIALIZATION_COMPLETED = "MappingFunction.InitializationCompleted";
  private static final String MSG_BUILDING_STRUCT_TYPE = "MappingFunction.BuildingStructType";
  private static final String MSG_ORIGINAL_STRUCT_TYPE_FIELDS = "MappingFunction.OriginalStructTypeFields";
  private static final String MSG_MAPPED_FIELD = "MappingFunction.MappedField";
  private static final String MSG_MODIFIED_STRUCT_TYPE_CREATED = "MappingFunction.ModifiedStructTypeCreated";
  private static final String MSG_CREATING_ITERATOR = "MappingFunction.CreatingIterator";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "MappingFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "MappingFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "MappingFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "MappingFunction.StepMetaConfigured";
  private static final String MSG_MAPPING_CONFIGURED = "MappingFunction.MappingConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "MappingFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "MappingFunction.IgnoringUnknownKey";


  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient Map<String, String> mapping;
  private transient StructType structType;

  public MappingFunction() {
    super( null );
  }

  public MappingFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator,
                          Map<String, String> mapping ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
                  stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
    this.mapping = mapping;
    if ( this.mapping == null ) {
      this.mapping = new HashMap<>( 0 );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_WAS_NULL ) );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_ENTRIES, this.mapping.size() ) );
    if ( !this.mapping.isEmpty() ) {
      for ( Map.Entry<String, String> entry : this.mapping.entrySet() ) {
        LOG.logDebug( BaseMessages.getString( PKG, MSG_MAPPING_DETAIL, entry.getKey(), entry.getValue() ) );
      }
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_STRUCT_TYPE ) );
    this.structType = createModifiedStructType();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STRUCT_TYPE_CREATED, this.structType.fields().length ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  private StructType createModifiedStructType() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_BUILDING_STRUCT_TYPE ) );

    RowMetaInterface rowMeta = MetaHelper.getRowMeta( stepMeta );
    StructType oldStructType = new StructTypeMapper( rowMeta ).schema();

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_ORIGINAL_STRUCT_TYPE_FIELDS, oldStructType.fields().length ) );

    List<StructField> newFields = new ArrayList<>();
    int mappedCount = 0;

    for ( StructField field : oldStructType.fields() ) {
      String oldName = field.name();
      StructField newField;
      if ( mapping != null && mapping.containsKey( oldName ) ) {
        String newName = mapping.get( oldName );
        newField = DataTypes.createStructField( newName, field.dataType(), field.nullable() );
        mappedCount++;
        LOG.logDebug( BaseMessages.getString( PKG, MSG_MAPPED_FIELD, oldName, newName, field.dataType().simpleString() ) );
      } else {
        newField = field;
      }
      newFields.add( newField );
    }

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MODIFIED_STRUCT_TYPE_CREATED, newFields.size(), mappedCount ) );

    return DataTypes.createStructType( newFields );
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

        Row row = input.next();

        // make it count
        metricsAccumulator.addRowIn();
        metricsAccumulator.addRowOut();

        return new GenericRowWithSchema( RowUtil.getObjects( row ), structType );
      }
    };
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      STEP_META, new SerializableStepMeta( stepMeta ),
      MAPPINGS, new HashMap( mapping ),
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
      case MAPPINGS:
        mapping = (HashMap<String, String>) value;
        LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_CONFIGURED, mapping != null ? mapping.size() : 0 ) );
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
