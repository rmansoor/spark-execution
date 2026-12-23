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
import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.hbase.functions.InputMapFunction;
import com.pentaho.di.engine.spark.hbase.util.ApiShimUtil;
import com.pentaho.di.engine.spark.hbase.util.MappingToRowMetaConverter;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.TableInputFormat;
import org.apache.hadoop.hbase.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.pentaho.big.data.kettle.plugins.hbase.HBaseConnectionException;
import org.pentaho.big.data.kettle.plugins.hbase.input.HBaseInputMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;

import java.io.File;
import java.io.IOException;
import java.util.Base64;
import java.util.Optional;

@SparkOperationMapping( stepIds = { "HBaseInput" } )
public class HBaseInputSparkOperation extends BaseSparkOperation {
  private static final Class<?> PKG = HBaseInputSparkOperation.class;

  private static final long serialVersionUID = 1L;
  private static final String HBASE_CONF_DIR = "HBASE_CONF_DIR";
  private static final String HBASE_INPUT_TABLE_FORMAT = "hbase.mapreduce.inputtable";
  private static final String HBASE_SCAN_FORMAT = "hbase.mapreduce.scan";
  private static final String HBASE_SITE_XML = "/hbase-site.xml";

  private static final int DEFAULT_ROW_CACHING = 500;
  private static final String CONNECTION_ERROR = "HBaseInputSparkOperation.CannotConnect";
  private static final String CONFIG_ERROR = "HBaseInputSparkOperation.ConfigurationError";
  private static final String STEP_ERROR = "HBaseInputSparkOperation.StepError";

  private final transient HBaseInputMeta hBaseInputMeta;
  private final transient JavaSparkContext sparkContext;
  private final transient StepMeta stepMeta;
  private final transient RowMetaInterface rowMeta;

  HBaseInputSparkOperation( Operation operation, Transformation transformation, StepMeta stepMeta,
                            JavaSparkContext sparkContext, ExecutionContext executionContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    hBaseInputMeta = MetaHelper.getTypedStepMeta( stepMeta, HBaseInputMeta.class );
    this.sparkContext = sparkContext;
    this.rowMeta = MappingToRowMetaConverter.getRowMetaFromMappings( hBaseInputMeta.getMapping() );
  }

  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( HBaseInputSparkOperation::new, InputMapFunction::new );
  }

  /**
   * Serializes Scan object to String in order to inject into Configuration
   *
   * @param scan - HBase Scan Object
   * @return - Scan properties encoded as String
   * @throws IOException
   */
  static String convertScanToString( Scan scan ) throws IOException {
    ClientProtos.Scan proto = ProtobufUtil.toScan( scan );
    return Base64.getEncoder().encodeToString( proto.toByteArray() );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    SparkSession sparkSession = SparkSession.builder().config( sparkContext.getConf() ).getOrCreate();

    MetricsAccumulator metricsAccumulator = initMetricsAccumulator( subscriber );
    Dataset<Row> inputs = subscriber.getDatasetInput().orElseGet( this::emptyDataset );

    Scan scan = setupScan();

    try {
      //Create HBase read operation based on Scan
      Configuration config = populateConfiguration( scan );

      //Verify HBase can connect to source table
      checkHBaseAvailable( config );

      //Map Scanned rows into PairRDD <Rowkey, Row>
      JavaPairRDD<ImmutableBytesWritable, Result> pairRDD = sparkContext
        .newAPIHadoopRDD( config, TableInputFormat.class,
          ImmutableBytesWritable.class, Result.class );

      inputs = sparkSession.createDataset(
        pairRDD.map(
          new InputMapFunction( operationUUID, stepMeta, metricsAccumulator )
            .asRegisteredFunction( hBaseInputMeta.getParentStepMeta().getStepID() ) ).rdd(),
        Encoders.row( new StructTypeMapper( this.rowMeta ).schema() )
      );

    } catch ( HBaseConnectionException hbaseEx ) {
      OperationErrorEvent.sendEvent( sparkContext, getUUID(),
        new Exception( BaseMessages.getString( PKG, CONNECTION_ERROR, hbaseEx ) ) );
    } catch ( IOException ioEx ) {
      OperationErrorEvent
        .sendEvent( sparkContext, getUUID(), new Exception( BaseMessages.getString( PKG, CONFIG_ERROR, ioEx ) ) );
    } catch ( RuntimeException runEx ) {
      OperationErrorEvent
        .sendEvent( sparkContext, getUUID(), new Exception( BaseMessages.getString( PKG, STEP_ERROR, runEx ) ) );
    }

    subscriber.setDatasetOutput( inputs );
  }

  /**
   * Pulls data off the meta data to setup Scan parameters
   *
   * @return - HBase Scan Object
   */
  private Scan setupScan() {
    Scan s = new Scan();

    if ( ApiShimUtil.setCachingSupported() ) {
      if ( StringUtils.isNotEmpty( hBaseInputMeta.getScannerCacheSize() ) ) {
        s.setCaching( Integer.parseInt( hBaseInputMeta.getScannerCacheSize() ) );
      } else {
        s.setCaching( DEFAULT_ROW_CACHING );
      }
    }

    if ( StringUtils.isNotEmpty( hBaseInputMeta.getKeyStartValue() ) ) {
      s.setStartRow( Bytes.toBytes( hBaseInputMeta.getKeyStartValue() ) );
    }

    if ( StringUtils.isNotEmpty( hBaseInputMeta.getKeyStopValue() ) ) {
      s.setStopRow( Bytes.toBytes( hBaseInputMeta.getKeyStopValue() ) );
    }

    return s;
  }

  /**
   * This method inits the Hadoop Configuration and uses hbase-site.xml to enable connections to HBase
   *
   * @param scan - HBase Scan object
   * @return Hadoop Configuration giving context to the configuration injected from the hbase-site.xml and the Scan
   * @throws IOException - thrown when Scan object cannot be serialized
   */
  private Configuration populateConfiguration( Scan scan ) throws IOException {
    Configuration configuration = HBaseConfiguration.create();
    String hbaseDir = sparkContext.getConf().getenv( HBASE_CONF_DIR );

    if ( hbaseDir != null ) {
      hbaseDir = hbaseDir.endsWith( File.pathSeparator ) ? hbaseDir.substring( 0, hbaseDir.length() - 1 ) : hbaseDir;
    }

    configuration.addResource( new Path( hbaseDir + HBASE_SITE_XML ) );
    configuration.set( HBASE_INPUT_TABLE_FORMAT, hBaseInputMeta.getSourceTableName() );
    configuration.set( HBASE_SCAN_FORMAT, convertScanToString( scan ) );

    return configuration;
  }

  @Override public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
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
