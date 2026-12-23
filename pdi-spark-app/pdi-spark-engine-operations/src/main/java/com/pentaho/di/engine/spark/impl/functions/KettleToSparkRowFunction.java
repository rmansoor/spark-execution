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
import com.pentaho.di.engine.spark.spi.RowUtil;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;

import java.io.Serializable;
import java.util.Map;
import java.util.Objects;

import static com.pentaho.di.engine.spark.util.ObjectStringSerializer.deser;
import static com.pentaho.di.engine.spark.util.ObjectStringSerializer.ser;

public class KettleToSparkRowFunction extends ConfigurableFunction<Row, org.apache.spark.sql.Row>
  implements Function<Row, org.apache.spark.sql.Row> {
  private static final Class<?> PKG = KettleToSparkRowFunction.class;
  private static final LogChannelInterface LOG = new LogChannel( KettleToSparkRowFunction.class );
  private static final long serialVersionUID = 1249005474535308786L;

  // Message keys
  private static final String INITIALIZING_FUNCTION = "KettleToSparkRowFunction.InitializingFunction";
  private static final String CONFIGURATION = "KettleToSparkRowFunction.Configuration";
  private static final String METRICS_ACCUMULATOR_CONFIGURED = "KettleToSparkRowFunction.MetricsAccumulatorConfigured";
  private static final String TYPE_MAPPER_CONFIGURED = "KettleToSparkRowFunction.TypeMapperConfigured";
  private static final String TYPE_MAPPER_CLASS = "KettleToSparkRowFunction.TypeMapperClass";
  private static final String INITIALIZATION_COMPLETED = "KettleToSparkRowFunction.InitializationCompleted";
  private static final String INITIALIZED_WITH_STRUCT_TYPE_MAPPER = "KettleToSparkRowFunction.InitializedWithStructTypeMapper";
  private static final String GETTING_FUNCTION_CONFIG = "KettleToSparkRowFunction.GettingFunctionConfig";
  private static final String FUNCTION_CONFIG_CREATED = "KettleToSparkRowFunction.FunctionConfigCreated";
  private static final String SETTING_FUNCTION_CONFIG = "KettleToSparkRowFunction.SettingFunctionConfig";
  private static final String METRICS_ACCUMULATOR_CONFIGURED2 = "KettleToSparkRowFunction.MetricsAccumulatorConfigured2";
  private static final String TYPE_MAPPER_CONFIGURED2 = "KettleToSparkRowFunction.TypeMapperConfigured2";
  private static final String IGNORING_UNKNOWN_KEY = "KettleToSparkRowFunction.IgnoringUnknownKey";

  private transient TypeMapper<StructType> typeMapper;
  private transient MetricsAccumulator metricsAccumulator;

  public KettleToSparkRowFunction( String operationUuid, MetricsAccumulator metricsAccumulator,
                                   TypeMapper<StructType> typeMapper ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZING_FUNCTION, operationUuid ) );

    this.metricsAccumulator = metricsAccumulator;
    this.typeMapper = typeMapper;

    LOG.logRowlevel( BaseMessages.getString( PKG, CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, TYPE_MAPPER_CONFIGURED, typeMapper != null ) );
    if ( typeMapper != null ) {
      LOG.logDebug( BaseMessages.getString( PKG, TYPE_MAPPER_CLASS, typeMapper.getClass().getSimpleName() ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, INITIALIZATION_COMPLETED ) );
  }

  public KettleToSparkRowFunction( String operationUuid, RowMetaInterface rowMeta,
                                   MetricsAccumulator metricsAccumulator ) {
    this( operationUuid, metricsAccumulator, new StructTypeMapper( rowMeta ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, INITIALIZED_WITH_STRUCT_TYPE_MAPPER, rowMeta.size() ) );
  }

  public KettleToSparkRowFunction() {
    super( null );
  }

  @Override
  protected org.apache.spark.sql.Row callFunction( Row row ) throws Exception {

    metricsAccumulator.addRowIn();
    metricsAccumulator.addRowOut();

    return RowFactory.create( typeMapper.<StructType>mapValuesTo( RowUtil.getObjects( row ) ) );
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      getClass().getName() + "_METRICSACCUMULATOR", metricsAccumulator,
      getClass().getName() + "_TYPEMAPPER", ser( typeMapper ) );

    LOG.logDebug( BaseMessages.getString( PKG, FUNCTION_CONFIG_CREATED, config.size() ) );

    return config;
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    LOG.logDebug( BaseMessages.getString( PKG, SETTING_FUNCTION_CONFIG,
                     key, value != null ? value.getClass().getSimpleName() : "null" ) );

    if ( Objects.equals( key, getClass().getName() + "_METRICSACCUMULATOR" ) ) {
      metricsAccumulator = (MetricsAccumulator) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, METRICS_ACCUMULATOR_CONFIGURED2 ) );
    } else if ( Objects.equals( key, getClass().getName() + "_TYPEMAPPER" ) ) {
      typeMapper = deser( value.toString(), this.getClass().getClassLoader() );
      LOG.logRowlevel( BaseMessages.getString( PKG, TYPE_MAPPER_CONFIGURED2 ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, IGNORING_UNKNOWN_KEY, key ) );
    }
  }

}
