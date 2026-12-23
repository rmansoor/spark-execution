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
import com.pentaho.di.engine.spark.api.TypeMapper;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import com.pentaho.di.engine.spark.spi.FunctionIterator;
import com.pentaho.di.engine.spark.spi.RowUtil;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.i18n.BaseMessages;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

import static com.pentaho.di.engine.spark.util.ObjectStringSerializer.deser;
import static com.pentaho.di.engine.spark.util.ObjectStringSerializer.ser;

public class KettleToFormatRowFunction extends ConfigurableFunction<Iterator<Row>, Iterator<Row>>
  implements MapPartitionsFunction<Row, Row> {
  private static final LogChannelInterface LOG = new LogChannel( KettleToFormatRowFunction.class );
  private static final Class<?> PKG = KettleToFormatRowFunction.class;
  private static final long serialVersionUID = 1249005474535308786L;

  // Message keys
  private static final String MSG_INITIALIZING_FUNCTION = "KettleToFormatRowFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "KettleToFormatRowFunction.Configuration";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "KettleToFormatRowFunction.MetricsAccumulatorConfigured";
  private static final String MSG_TYPE_MAPPER_CONFIGURED = "KettleToFormatRowFunction.TypeMapperConfigured";
  private static final String MSG_TYPE_MAPPER_CLASS = "KettleToFormatRowFunction.TypeMapperClass";
  private static final String MSG_INITIALIZATION_COMPLETED = "KettleToFormatRowFunction.InitializationCompleted";
  private static final String MSG_CREATING_ITERATOR = "KettleToFormatRowFunction.CreatingIterator";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "KettleToFormatRowFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "KettleToFormatRowFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "KettleToFormatRowFunction.SettingFunctionConfig";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED2 = "KettleToFormatRowFunction.MetricsAccumulatorConfigured2";
  private static final String MSG_TYPE_MAPPER_CONFIGURED2 = "KettleToFormatRowFunction.TypeMapperConfigured2";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "KettleToFormatRowFunction.IgnoringUnknownKey";

  private static final String METRICS_ACCUMULATOR_SERIALIZED_ATT = "_METRICSACCUMULATOR";
  private static final String TYPE_MAPPER_SERIALIZED_ATT = "_TYPEMAPPER";

  private transient TypeMapper<StructType> typeMapper;
  private transient MetricsAccumulator metricsAccumulator;

  public KettleToFormatRowFunction( String operationUuid, MetricsAccumulator metricsAccumulator,
                                    TypeMapper<StructType> typeMapper ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION, operationUuid ) );

    this.metricsAccumulator = metricsAccumulator;
    this.typeMapper = typeMapper;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TYPE_MAPPER_CONFIGURED, typeMapper != null ) );
    if ( typeMapper != null ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_TYPE_MAPPER_CLASS, typeMapper.getClass().getSimpleName() ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED ) );
  }

  public KettleToFormatRowFunction() {
    super( null );
  }

  @Override
  protected Iterator<Row> callFunction( Iterator<Row> rowIterator ) throws Exception {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CREATING_ITERATOR ) );

    return new FunctionIterator<Row>( getOperationUuid() ) {

      @Override
      public boolean hasNext() {
        return rowIterator.hasNext();
      }

      @Override
      protected Row nextObject() throws Exception {

        Row row = rowIterator.next();
        metricsAccumulator.addRowIn();
        metricsAccumulator.addRowOut();

        return RowFactory.create( typeMapper.<StructType>mapValuesTo( RowUtil.getObjects( row ) ) );
      }
    };
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      getClass().getName() + METRICS_ACCUMULATOR_SERIALIZED_ATT, metricsAccumulator,
      getClass().getName() + TYPE_MAPPER_SERIALIZED_ATT, ser( typeMapper ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    if ( Objects.equals( key, getClass().getName() + METRICS_ACCUMULATOR_SERIALIZED_ATT ) ) {
      metricsAccumulator = (MetricsAccumulator) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED2 ) );
    } else if ( Objects.equals( key, getClass().getName() + TYPE_MAPPER_SERIALIZED_ATT ) ) {
      typeMapper = deser( value.toString(), this.getClass().getClassLoader() );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TYPE_MAPPER_CONFIGURED2 ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
    }
  }

}
