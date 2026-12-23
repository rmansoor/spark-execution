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
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;

import static com.pentaho.di.engine.spark.util.ObjectStringSerializer.deser;
import static com.pentaho.di.engine.spark.util.ObjectStringSerializer.ser;

/**
 * Spark Row to Kettle Compatible Spark Row Function
 *
 * <p>
 * This function will convert a Dataset<Row> to a Dataset<Row> that is compatible with Kettle types.  For example, the
 * Spark field of ShortType will be converted to a Kettle type of Integer (since Short is not currently supported).
 * This
 * equates to a Java type of long which will be defined as a Spark field of LongType.
 * </p>
 */
public class SparkToKettleRowFunction extends ConfigurableFunction<Iterator<Row>, Iterator<Row>>
  implements FlatMapFunction<Iterator<Row>, Row> {
  private static final LogChannelInterface LOG = new LogChannel( SparkToKettleRowFunction.class );
  private static final Class<?> PKG = SparkToKettleRowFunction.class;
  private static final long serialVersionUID = -8387294136003736814L;
  private static final String METRICS_ACCUMULATOR_SERIALIZED_ATT = "-metricsAccumulator";
  private static final String TYPE_MAPPER_SERIALIZED_ATT = "-typeMapper";

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_FUNCTION = "SparkToKettleRowFunction.InitializingFunction";
  private static final String MSG_CONFIGURATION = "SparkToKettleRowFunction.Configuration";
  private static final String MSG_STEP_NAME = "SparkToKettleRowFunction.StepName";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED = "SparkToKettleRowFunction.MetricsAccumulatorConfigured";
  private static final String MSG_TYPE_MAPPER_CONFIGURED = "SparkToKettleRowFunction.TypeMapperConfigured";
  private static final String MSG_TYPE_MAPPER_CLASS = "SparkToKettleRowFunction.TypeMapperClass";
  private static final String MSG_INITIALIZATION_COMPLETED = "SparkToKettleRowFunction.InitializationCompleted";
  private static final String MSG_INITIALIZED_DEFAULT_MAPPER = "SparkToKettleRowFunction.InitializedDefaultMapper";
  private static final String MSG_CREATING_ITERATOR = "SparkToKettleRowFunction.CreatingIterator";
  private static final String MSG_GETTING_FUNCTION_CONFIG = "SparkToKettleRowFunction.GettingFunctionConfig";
  private static final String MSG_FUNCTION_CONFIG_CREATED = "SparkToKettleRowFunction.FunctionConfigCreated";
  private static final String MSG_SETTING_FUNCTION_CONFIG = "SparkToKettleRowFunction.SettingFunctionConfig";
  private static final String MSG_STEP_META_CONFIGURED = "SparkToKettleRowFunction.StepMetaConfigured";
  private static final String MSG_METRICS_ACCUMULATOR_CONFIGURED_SET = "SparkToKettleRowFunction.MetricsAccumulatorConfiguredSet";
  private static final String MSG_TYPE_MAPPER_DESERIALIZED = "SparkToKettleRowFunction.TypeMapperDeserialized";
  private static final String MSG_IGNORING_UNKNOWN_KEY = "SparkToKettleRowFunction.IgnoringUnknownKey";

  private transient StepMeta stepMeta;
  private transient MetricsAccumulator metricsAccumulator;
  private transient TypeMapper<StructType> typeMapper;

  public SparkToKettleRowFunction() {
    super( null );
  }

  public SparkToKettleRowFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator,
                                   TypeMapper<StructType> mapperFactory ) {
    super( operationUuid );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_FUNCTION,
      stepMeta.getName(), operationUuid ) );

    this.stepMeta = stepMeta;
    this.metricsAccumulator = metricsAccumulator;
    this.typeMapper = mapperFactory;

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_CONFIGURATION ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_STEP_NAME, stepMeta.getName() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED, metricsAccumulator != null ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TYPE_MAPPER_CONFIGURED, mapperFactory != null ) );
    if ( mapperFactory != null ) {
      LOG.logDebug( BaseMessages.getString( PKG, MSG_TYPE_MAPPER_CLASS, mapperFactory.getClass().getSimpleName() ) );
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED, stepMeta.getName() ) );
  }

  public SparkToKettleRowFunction( String operationUuid, StepMeta stepMeta, MetricsAccumulator metricsAccumulator ) {
    this( operationUuid, stepMeta, metricsAccumulator, new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INITIALIZED_DEFAULT_MAPPER ) );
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

        metricsAccumulator.addRowIn();
        metricsAccumulator.addRowOut();
        org.apache.spark.sql.Row row = rowIterator.next();

        Object[] objects = typeMapper.<StructType>mapValuesFrom( row.schema(), objects( row ) );
        return RowFactory.create( objects );
      }
    };
  }

  private Object[] objects( Row row ) {
    return IntStream.range( 0, row.size() )
      .mapToObj( row::get )
      .toArray();
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_GETTING_FUNCTION_CONFIG ) );

    Map<String, Serializable> config = ImmutableMap.of(
      SerializableStepMeta.class.getName(), new SerializableStepMeta( stepMeta ),
      getClass().getName() + METRICS_ACCUMULATOR_SERIALIZED_ATT, metricsAccumulator,
      getClass().getName() + TYPE_MAPPER_SERIALIZED_ATT, ser( typeMapper ) );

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
    } else if ( Objects.equals( key, getClass().getName() + METRICS_ACCUMULATOR_SERIALIZED_ATT ) ) {
      metricsAccumulator = (MetricsAccumulator) value;
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METRICS_ACCUMULATOR_CONFIGURED_SET ) );
    } else if ( Objects.equals( key, getClass().getName() + TYPE_MAPPER_SERIALIZED_ATT ) ) {
      typeMapper = deser( value.toString(), this.getClass().getClassLoader() );
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_TYPE_MAPPER_DESERIALIZED ) );
    } else {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IGNORING_UNKNOWN_KEY, key ) );
    }
  }
}
