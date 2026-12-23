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

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.w3c.dom.Node;

import java.io.Serializable;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * "Add sequence" with a counter, numbered across partitions: each row gets start + n * increment in dataset order,
 * restarting at start after the maximum, as Kettle's counter does. No row goes through the driver and no forced
 * single partition is needed. Database sequences and named (shared) counters run as a generic step.
 * <p>
 * The step settings are read from its XML because the step class lives in a plugin.
 */
@SparkOperationMapping( stepIds = { "Sequence" } )
public class SequenceSparkOperation extends BaseSparkOperation {
  static final String STEP_ID = "Sequence";

  private final transient StepMeta stepMeta;
  private final transient TransMeta transMeta;
  private final transient JavaSparkContext sparkContext;

  public SequenceSparkOperation( Operation operation, @SuppressWarnings( "unused" ) Transformation transformation,
                                 StepMeta stepMeta, JavaSparkContext sparkContext,
                                 @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.transMeta = stepMeta.getParentTransMeta();
    this.sparkContext = sparkContext;
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( SequenceSparkOperation::new ).supporting( SequenceSparkOperation::isSupported );
  }

  /** The settings of the step, from its XML. */
  static final class Settings implements Serializable {
    private static final long serialVersionUID = 1L;
    final boolean useDatabase;
    final boolean useCounter;
    final String counterName;
    final String start;
    final String increment;
    final String max;

    Settings( StepMeta stepMeta ) {
      try {
        Node step = XMLHandler.getSubNode( XMLHandler.loadXMLString( stepMeta.getXML() ), "step" );
        useDatabase = "Y".equalsIgnoreCase( XMLHandler.getTagValue( step, "use_database" ) );
        useCounter = !"N".equalsIgnoreCase( XMLHandler.getTagValue( step, "use_counter" ) );
        counterName = XMLHandler.getTagValue( step, "counter_name" );
        start = StringUtils.defaultIfBlank( XMLHandler.getTagValue( step, "start_at" ), "1" );
        increment = StringUtils.defaultIfBlank( XMLHandler.getTagValue( step, "increment_by" ), "1" );
        max = StringUtils.defaultIfBlank( XMLHandler.getTagValue( step, "max_value" ), "999999999" );
      } catch ( org.pentaho.di.core.exception.KettleException e ) {
        throw new SparkEngineException( "Cannot read the settings of " + stepMeta.getName(), e );
      }
    }
  }

  static boolean isSupported( StepMeta stepMeta ) {
    if ( !STEP_ID.equals( stepMeta.getStepID() ) ) {
      return false;
    }
    Settings settings = new Settings( stepMeta );
    if ( settings.useDatabase || !settings.useCounter || StringUtils.isNotBlank( settings.counterName ) ) {
      return false;
    }
    // positive increments only; the cycle formula below is for counting up
    TransMeta trans = stepMeta.getParentTransMeta();
    long increment = Const.toLong( trans == null ? settings.increment : trans.environmentSubstitute( settings.increment ), 0 );
    return increment > 0;
  }

  /**
   * The value of row {@code n} (0-based): start, start + increment, ... up to the largest value not above max, then
   * start again (org.pentaho.di.core.Counter with looping).
   */
  static long valueAt( long n, long start, long increment, long max ) {
    // a maximum below the start restarts after every value, so every row gets the start value
    long perCycle = max < start ? 1 : ( max - start ) / increment + 1;
    return start + ( n % perCycle ) * increment;
  }

  @Override
  public void apply( Subscriber subscriber ) {
    try {
      Dataset<Row> input = subscriber.getDatasetInput().orElse( emptyDataset() );
      subscriber.setDatasetOutput( CompletableFuture.completedFuture( number( input ) ) );
    } catch ( RuntimeException e ) {
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw e;
    }
  }

  Dataset<Row> number( Dataset<Row> input ) {
    Settings settings = new Settings( stepMeta );
    long start = Const.toLong( transMeta.environmentSubstitute( settings.start ), 1 );
    long increment = Const.toLong( transMeta.environmentSubstitute( settings.increment ), 1 );
    long max = Const.toLong( transMeta.environmentSubstitute( settings.max ), Long.MAX_VALUE );
    // the input columns plus the sequence field, typed as Kettle maps it (Integer -> long)
    StructType kettle = new StructTypeMapper( MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), operation.getId() ) )
      .schema();
    StructType schema = input.schema().add( kettle.apply( kettle.fieldNames()[ kettle.fieldNames().length - 1 ] ) );
    JavaRDD<Row> numbered = input.javaRDD().zipWithIndex().map( pair -> {
      Row row = pair._1();
      Object[] values = new Object[ row.size() + 1 ];
      for ( int i = 0; i < row.size(); i++ ) {
        values[ i ] = row.get( i );
      }
      values[ row.size() ] = valueAt( pair._2(), start, increment, max );
      return (Row) new GenericRowWithSchema( values, schema );
    } );
    return Util.getSparkSession().createDataFrame( numbered, schema );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
