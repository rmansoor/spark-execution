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
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.impl.functions.DummyRowFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;

/**
 * "DuckDB Parquet Output" (parquet-plugin) written by Spark, so a transformation with that step runs on both engines.
 * The settings mean the same: file name with date, time or a custom stamp and the extension; overwrite; create the
 * parent folder; compression; the field list with column names and Parquet types (empty: every field, with the
 * step's default types). Spark writes in parallel, so the output is a folder with that name holding part files; the
 * DuckDB Parquet Input step reads such a folder as one data set. Rows per row group and "add to result" have no
 * Spark equivalent and are ignored with a log line.
 */
@SparkOperationMapping( stepIds = { DuckDBParquetOutputSparkOperation.STEP_ID } )
public class DuckDBParquetOutputSparkOperation extends LakehouseOutputSparkOperation {
  static final String STEP_ID = "DuckDBParquetOutput";
  /** precision and scale of a BigNumber without length, as in the DuckDB step */
  static final int DEFAULT_PRECISION = 20;
  static final int DEFAULT_SCALE = 10;
  static final String TIMESTAMP_TYPE_CONF = "spark.sql.parquet.outputTimestampType";
  private static final LogChannelInterface LOG = new LogChannel( DuckDBParquetOutputSparkOperation.class );

  public DuckDBParquetOutputSparkOperation( Operation operation,
                                            @SuppressWarnings( "unused" ) Transformation transformation,
                                            StepMeta stepMeta, JavaSparkContext sparkContext,
                                            @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation, stepMeta, sparkContext );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( DuckDBParquetOutputSparkOperation::new, DummyRowFunction::new );
  }

  @Override
  protected String stepId() {
    return STEP_ID;
  }

  /** The output name as the DuckDB step builds it (without its per-copy suffix: Spark writes one folder). */
  static String filename( StepSettings s, Date now ) {
    StringBuilder name = new StringBuilder( Const.NVL( s.get( "filename" ), "" ) );
    String dateFormat = s.get( "date_format" );
    if ( s.isYes( "specify_date_format" ) && dateFormat != null ) {
      name.append( '_' ).append( new SimpleDateFormat( dateFormat ).format( now ) );
    } else {
      if ( s.isYes( "include_date" ) ) {
        name.append( '_' ).append( new SimpleDateFormat( "yyyyMMdd" ).format( now ) );
      }
      if ( s.isYes( "include_time" ) ) {
        name.append( '_' ).append( new SimpleDateFormat( "HHmmss" ).format( now ) );
      }
    }
    // the DuckDB step's default extension is "parquet"; an empty <extension/> means none
    String ext = Const.NVL( s.get( "extension" ), "" );
    if ( !ext.isEmpty() && !name.toString().endsWith( "." + ext ) ) {
      name.append( '.' ).append( ext );
    }
    return name.toString();
  }

  @Override
  void write( Dataset<Row> rows ) {
    StepSettings s = new StepSettings( stepMeta );
    String name = filename( s, new Date() );
    if ( name.isEmpty() ) {
      throw s.error( "set a file name" );
    }
    String location = uri( name );
    boolean overwrite = s.isYes( "overwrite" );
    checkTarget( s, location, overwrite, !"N".equalsIgnoreCase( s.get( "create_parent_folder" ) ) );
    if ( s.get( "row_group_size" ) != null || !"N".equalsIgnoreCase( s.get( "add_to_result" ) ) ) {
      LOG.logDetailed( stepMeta.getName() + ": rows per row group and add to result do not apply on Spark" );
    }
    Dataset<Row> data = rows.select( columns( s, MetaHelper.getRowMeta( stepMeta ) ) );
    // As the DuckDB step: timestamps as UTC-adjusted microseconds. Spark's default (INT96) has no UTC flag, and the
    // DuckDB step reads unflagged timestamps as wall-clock time, so the same transformation would shift them.
    RuntimeConfig conf = Util.getSparkSession().conf();
    String previous = conf.get( TIMESTAMP_TYPE_CONF, null );
    conf.set( TIMESTAMP_TYPE_CONF, "TIMESTAMP_MICROS" );
    try {
      data.write()
        .mode( overwrite ? SaveMode.Overwrite : SaveMode.ErrorIfExists )
        .option( "compression", compression( s.get( "compression" ) ) )
        .parquet( location );
    } finally {
      if ( previous == null ) {
        conf.unset( TIMESTAMP_TYPE_CONF );
      } else {
        conf.set( TIMESTAMP_TYPE_CONF, previous );
      }
    }
  }

  private void checkTarget( StepSettings s, String location, boolean overwrite, boolean createParent ) {
    try {
      Path path = new Path( location );
      FileSystem fs = path.getFileSystem( sparkContext.hadoopConfiguration() );
      if ( fs.exists( path ) && !overwrite ) {
        throw s.error( "the output " + location + " already exists and overwriting is not enabled" );
      }
      Path parent = path.getParent();
      if ( parent != null && !fs.exists( parent ) && !createParent ) {
        throw s.error( "the output folder " + parent + " does not exist" );
      }
    } catch ( IOException e ) {
      throw new SparkEngineException( "Unable to check " + location, e );
    }
  }

  /** Spark's name of the DuckDB step's compression setting (default SNAPPY). */
  static String compression( String setting ) {
    String c = Const.NVL( setting, "SNAPPY" ).trim().toUpperCase( Locale.ROOT );
    switch ( c ) {
      case "SNAPPY":
      case "ZSTD":
      case "GZIP":
      case "LZ4_RAW":
      case "BROTLI":
      case "UNCOMPRESSED":
        return c.toLowerCase( Locale.ROOT );
      default:
        throw new SparkEngineException( "Parquet compression " + setting + " is not supported" );
    }
  }

  /** The written columns: the configured fields, or every incoming field, cast to their Parquet types. */
  static Column[] columns( StepSettings s, RowMetaInterface stream ) {
    List<String> streamNames = s.fieldValues( "stream_name" );
    List<String> columnNames = s.fieldValues( "column" );
    List<String> types = s.fieldValues( "parquet_type" );
    List<String> precisions = s.fieldValues( "precision" );
    List<String> scales = s.fieldValues( "scale" );
    List<Column> columns = new ArrayList<>();
    if ( streamNames.isEmpty() ) {
      for ( ValueMetaInterface v : stream.getValueMetaList() ) {
        columns.add( column( v, v.getName(), null, null, null ) );
      }
    } else {
      for ( int i = 0; i < streamNames.size(); i++ ) {
        String field = streamNames.get( i );
        ValueMetaInterface v = stream.searchValueMeta( field );
        if ( v == null ) {
          throw s.error( "field '" + field + "' is not in the incoming stream" );
        }
        String column = columnNames.get( i ) != null ? columnNames.get( i ) : field;
        columns.add( column( v, column, types.get( i ), precisions.get( i ), scales.get( i ) ) );
      }
    }
    return columns.toArray( new Column[ 0 ] );
  }

  private static Column column( ValueMetaInterface v, String name, String type, String precision, String scale ) {
    DataType target = parquetType( v, type, Const.toInt( precision, -1 ), Const.toInt( scale, -1 ) );
    return functions.col( LakehouseInputSparkOperation.quote( v.getName() ) ).cast( target ).as( name );
  }

  /** The Spark type of a DuckDB Parquet type name; blank means the step's default for the PDI type. */
  static DataType parquetType( ValueMetaInterface v, String configured, int precision, int scale ) {
    String type = configured == null ? defaultType( v.getType() )
      : configured.trim().replaceAll( "\\s+", " " ).toUpperCase( Locale.ROOT );
    switch ( type ) {
      case "VARCHAR":
        return DataTypes.StringType;
      case "BOOLEAN":
        return DataTypes.BooleanType;
      case "TINYINT":
        return DataTypes.ByteType;
      case "SMALLINT":
        return DataTypes.ShortType;
      case "INTEGER":
        return DataTypes.IntegerType;
      case "BIGINT":
        return DataTypes.LongType;
      case "FLOAT":
        return DataTypes.FloatType;
      case "DOUBLE":
        return DataTypes.DoubleType;
      case "DECIMAL":
        int p = precision > 0 ? precision
          : v.getLength() > 0 && v.getLength() <= 38 ? v.getLength() : DEFAULT_PRECISION;
        int sc = scale >= 0 ? scale : v.getPrecision() >= 0 && v.getPrecision() <= p ? v.getPrecision()
          : Math.min( DEFAULT_SCALE, p );
        return DataTypes.createDecimalType( p, sc );
      case "DATE":
        return DataTypes.DateType;
      case "TIMESTAMP":
        // a wall-clock value (Parquet isAdjustedToUTC=false), as DuckDB writes TIMESTAMP
        return DataTypes.TimestampNTZType;
      case "TIMESTAMP WITH TIME ZONE":
      case "TIMESTAMPTZ":
        return DataTypes.TimestampType;
      case "BLOB":
        return DataTypes.BinaryType;
      default:
        throw new SparkEngineException( "Parquet type '" + configured + "' of column '" + v.getName()
          + "' is not supported" );
    }
  }

  private static String defaultType( int kettleType ) {
    switch ( kettleType ) {
      case ValueMetaInterface.TYPE_INTEGER:
        return "BIGINT";
      case ValueMetaInterface.TYPE_NUMBER:
        return "DOUBLE";
      case ValueMetaInterface.TYPE_BIGNUMBER:
        return "DECIMAL";
      case ValueMetaInterface.TYPE_BOOLEAN:
        return "BOOLEAN";
      case ValueMetaInterface.TYPE_DATE:
      case ValueMetaInterface.TYPE_TIMESTAMP:
        return "TIMESTAMP WITH TIME ZONE";
      case ValueMetaInterface.TYPE_BINARY:
        return "BLOB";
      default:
        return "VARCHAR";
    }
  }
}
