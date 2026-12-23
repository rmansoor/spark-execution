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
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.csvinput.CsvInputMeta;
import org.pentaho.di.trans.steps.textfileinput.TextFileInputField;

import java.nio.charset.Charset;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * "CSV file input" read with Spark's CSV source, so the file is split across executors instead of being read on the
 * driver. Values are converted to Kettle types with the same function as Text file input.
 * <p>
 * Steps with options Spark cannot honour run as a generic step instead (see {@link #isSupported(StepMeta)}): the file
 * name taken from an input field, an added file name or row number field, and number formats with grouping, a
 * currency symbol or a decimal symbol other than '.'.
 */
@SparkOperationMapping( stepIds = { "CsvInput" } )
public class CsvInputSparkOperation extends BaseSparkOperation {
  private static final LogChannelInterface LOG = new LogChannel( CsvInputSparkOperation.class );
  static final String STEP_ID = "CsvInput";

  private final transient TransMeta transMeta;
  private final transient StepMeta stepMeta;
  private final transient CsvInputMeta meta;
  private final transient JavaSparkContext sparkContext;

  public CsvInputSparkOperation( Operation operation, @SuppressWarnings( "unused" ) Transformation transformation,
                                 StepMeta stepMeta, JavaSparkContext sparkContext,
                                 @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.transMeta = stepMeta.getParentTransMeta();
    this.meta = MetaHelper.getTypedStepMeta( stepMeta, CsvInputMeta.class );
    this.sparkContext = sparkContext;
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( CsvInputSparkOperation::new, FileInputConverterFunction::new )
      .supporting( CsvInputSparkOperation::isSupported );
  }

  /** @return true if Spark's CSV source reads the step's file with the same result as the Kettle step */
  static boolean isSupported( StepMeta stepMeta ) {
    if ( !( stepMeta.getStepMetaInterface() instanceof CsvInputMeta ) ) {
      return false;
    }
    CsvInputMeta meta = (CsvInputMeta) stepMeta.getStepMetaInterface();
    if ( StringUtils.isNotBlank( meta.getFilenameField() ) || meta.isIncludingFilename()
      || StringUtils.isNotBlank( meta.getRowNumField() ) || StringUtils.isBlank( meta.getDelimiter() ) ) {
      return false;
    }
    for ( TextFileInputField field : meta.getInputFields() ) {
      if ( isNumeric( field.getType() ) && !plainNumberFormat( field ) ) {
        return false;
      }
    }
    return true;
  }

  private static boolean isNumeric( int type ) {
    return type == ValueMetaInterface.TYPE_INTEGER || type == ValueMetaInterface.TYPE_NUMBER
      || type == ValueMetaInterface.TYPE_BIGNUMBER;
  }

  /**
   * Spark parses plain numbers only. A format with grouping or a currency sign, or a decimal symbol other than '.',
   * needs Kettle's parser. (Kettle fills the currency and grouping symbols by default; they matter only if the format
   * uses them.)
   */
  static boolean plainNumberFormat( TextFileInputField field ) {
    String format = StringUtils.defaultString( field.getFormat() );
    String decimal = StringUtils.defaultIfEmpty( field.getDecimalSymbol(), "." );
    return !format.contains( "," ) && !format.contains( "\u00a4" ) && !format.contains( "$" ) && ".".equals( decimal );
  }

  @Override
  public void apply( Subscriber subscriber ) {
    try {
      subscriber.setDatasetOutput( CompletableFuture.completedFuture( read( subscriber ) ) );
    } catch ( RuntimeException e ) {
      LOG.logError( "CSV file input " + stepMeta.getName() + " failed: " + e.getMessage(), e );
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw e;
    }
  }

  Dataset<Row> read( Subscriber subscriber ) {
    String file = transMeta.environmentSubstitute( meta.getFilename() );
    String path;
    try {
      path = FileUtil.translateUri( file, transMeta );
    } catch ( FileSystemException e ) {
      throw new SparkEngineException( "Unable to translate " + file, e );
    }
    RowMetaInterface rowMeta = MetaHelper.getRowMeta( stepMeta );
    String encoding = StringUtils.defaultIfBlank( transMeta.environmentSubstitute( meta.getEncoding() ),
      Charset.defaultCharset().name() );
    // An empty quote turns quoting off in Spark, as an empty enclosure does in Kettle
    String enclosure = StringUtils.defaultString( transMeta.environmentSubstitute( meta.getEnclosure() ) );
    Dataset<Row> raw = Util.getSparkSession().read()
      .format( "csv" )
      .option( "delimiter", transMeta.environmentSubstitute( meta.getDelimiter() ) )
      .option( "header", meta.isHeaderPresent() )
      .option( "quote", enclosure )
      .option( "escape", enclosure.isEmpty() ? "\\" : enclosure )
      .option( "charset", encoding )
      .option( "multiLine", meta.isNewlinePossibleInFields() )
      .option( "mode", "FAILFAST" )
      .schema( new StructTypeMapper( rowMeta ).schemaForRead() )
      .load( path );
    subscriber.getMetricsAccumulator().setCountRowIn( true );
    return raw.mapPartitions(
      new FileInputConverterFunction( operationUUID, stepMeta, subscriber.getMetricsAccumulator() )
        .asRegisteredFunction( STEP_ID ).toMapPartitionsFunction(),
      Encoders.row( new StructTypeMapper( rowMeta ).schema() ) );
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
