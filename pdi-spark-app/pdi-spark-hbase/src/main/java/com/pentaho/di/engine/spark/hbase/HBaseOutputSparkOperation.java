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

package com.pentaho.di.engine.spark.hbase;

import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;
import com.pentaho.di.engine.spark.hbase.functions.OutputMapFunction;
import com.pentaho.di.engine.spark.hbase.util.ApiShimUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.pentaho.big.data.kettle.plugins.hbase.HBaseConnectionException;
import org.pentaho.big.data.kettle.plugins.hbase.output.HBaseOutputMeta;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.apache.spark.sql.Row;
import org.pentaho.di.engine.api.model.Transformation;
import com.pentaho.di.engine.spark.annotations.DatasetTunable;
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.spark.api.java.JavaPairRDD;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.io.File;
import java.util.Optional;

/**
 * Created by ccaspanello on 7/23/18.
 */
@DatasetTunable
@SparkOperationMapping( stepIds = { "HBaseOutput" } )
public class HBaseOutputSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = HBaseOutputSparkOperation.class;

  private static final long serialVersionUID = 1L;
  private static final String HBASE_CONF_DIR = "HBASE_CONF_DIR";
  private static final String HBASE_OUTPUT_TABLE_FORMAT = "hbase.mapred.outputtable";
  private static final String HBASE_SITE_XML = "/hbase-site.xml";

  private static final String CONNECT_ERROR = "HBaseOutputSparkOperation.CannotConnect";
  private static final String STEP_ERROR = "HBaseOutputSparkOperation.StepError";

  private final transient HBaseOutputMeta hBaseOutputMeta;
  private final transient JavaSparkContext sparkContext;
  private final transient StepMeta stepMeta;

  HBaseOutputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                             JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    hBaseOutputMeta = MetaHelper.getTypedStepMeta( stepMeta, HBaseOutputMeta.class );
    this.sparkContext = sparkContext;
    this.stepMeta = stepMeta;
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( HBaseOutputSparkOperation::new, OutputMapFunction::new );
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    Dataset<Row> inputs = subscriber.getDatasetInput().orElseGet( this::emptyDataset );

    //Create HBase write Configuration
    Configuration config = populateConfiguration();
    MetricsAccumulator metricsAccumulator = initMetricsAccumulator( subscriber );

    try {

      checkHBaseAvailable( config );

      //Map into PairRDD of HBase Puts for bulk write
      JavaPairRDD<ImmutableBytesWritable, Put> hbasePuts = inputs.toJavaRDD().mapToPair(
        new OutputMapFunction( stepMeta, metricsAccumulator )
          .asRegisteredFunction( hBaseOutputMeta.getParentStepMeta().getStepID() )
          .toPair()
      );

      //Bulk write to file system
      hbasePuts.saveAsNewAPIHadoopDataset( config );
    } catch ( HBaseConnectionException hbaseEx ) {
      OperationErrorEvent
        .sendEvent( sparkContext, getUUID(), new Exception( BaseMessages.getString( PKG, CONNECT_ERROR, hbaseEx ) ) );
    } catch ( RuntimeException runEx ) {
      OperationErrorEvent
        .sendEvent( sparkContext, getUUID(), new Exception( BaseMessages.getString( PKG, STEP_ERROR, runEx ) ) );
    }

    subscriber.setDatasetOutput( inputs );
  }

  /**
   * This method inits the Hadoop Configuration and uses hbase-site.xml to enable connections to HBase
   *
   * @return Hadoop Configuration giving context to the configuration injected from the hbase-site.xml
   */
  private Configuration populateConfiguration() {
    Configuration configuration = HBaseConfiguration.create();
    String hbaseDir = sparkContext.getConf().getenv( HBASE_CONF_DIR );

    if ( hbaseDir != null ) {
      hbaseDir = hbaseDir.endsWith( File.pathSeparator ) ? hbaseDir.substring( 0, hbaseDir.length() - 1 ) : hbaseDir;
    }

    configuration.addResource( new Path( hbaseDir + HBASE_SITE_XML ) );
    configuration.set( HBASE_OUTPUT_TABLE_FORMAT, hBaseOutputMeta.getTargetTableName() );
    configuration.set( "mapreduce.outputformat.class", "org.apache.hadoop.hbase.mapreduce.TableOutputFormat" );

    return configuration;
  }

  private MetricsAccumulator initMetricsAccumulator( Subscriber subscriber ) {
    return ( subscriber.getMetricsAccumulator() == null ) ? MetricsAccumulator.empty()
      : subscriber.getMetricsAccumulator();
  }

  private void checkHBaseAvailable( Configuration conf ) throws HBaseConnectionException {
    try {
      ApiShimUtil.isAvailable( conf );
    } catch ( Throwable t ) {
      throw new HBaseConnectionException( t.getMessage(), t );
    }
  }
}
