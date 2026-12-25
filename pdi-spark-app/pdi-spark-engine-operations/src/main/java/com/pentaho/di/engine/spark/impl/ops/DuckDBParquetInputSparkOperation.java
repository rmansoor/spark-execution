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
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * "DuckDB Parquet Input" (parquet-plugin) read by Spark, so a transformation with that step runs on both engines: the
 * Kettle engine reads with DuckDB, the Spark engine with Spark's Parquet and Delta sources. Same settings, same rows:
 * files, folders (every *.parquet below them) and wildcards; combine files by column name; Hive partition folders as
 * columns; the source file name field; a row limit; no failure when nothing is found. Table format PARQUET and DELTA
 * (latest version) run natively; ICEBERG runs as a generic step (DuckDB on the driver).
 */
@SparkOperationMapping( stepIds = { DuckDBParquetInputSparkOperation.STEP_ID } )
public class DuckDBParquetInputSparkOperation extends LakehouseInputSparkOperation {
  static final String STEP_ID = "DuckDBParquetInput";
  static final String FILE_COLUMN = "__pdi_source_file__";
  private static final LogChannelInterface LOG = new LogChannel( DuckDBParquetInputSparkOperation.class );

  public DuckDBParquetInputSparkOperation( Operation operation,
                                           @SuppressWarnings( "unused" ) Transformation transformation,
                                           StepMeta stepMeta, JavaSparkContext sparkContext,
                                           @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation, stepMeta, sparkContext );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( DuckDBParquetInputSparkOperation::new, FileInputConverterFunction::new )
      .supporting( DuckDBParquetInputSparkOperation::isSupported );
  }

  static boolean isSupported( StepMeta stepMeta ) {
    if ( !STEP_ID.equals( stepMeta.getStepID() ) ) {
      return false;
    }
    String format = tableFormat( new StepSettings( stepMeta ) );
    return "PARQUET".equals( format ) || "DELTA".equals( format );
  }

  private static String tableFormat( StepSettings s ) {
    return Const.NVL( s.get( "table_format" ), "PARQUET" ).toUpperCase( Locale.ROOT );
  }

  @Override
  protected String stepId() {
    return STEP_ID;
  }

  @Override
  protected Dataset<Row> source( StepSettings s ) {
    boolean delta = "DELTA".equals( tableFormat( s ) );
    boolean unionByName = !"N".equalsIgnoreCase( s.get( "union_by_name" ) );
    boolean hive = s.isYes( "hive_partitioning" );
    boolean allowMissing = s.isYes( "allow_missing_files" );
    boolean withFile = s.isYes( "include_filename" );
    SparkSession spark = Util.getSparkSession();

    List<Dataset<Row>> parts = new ArrayList<>();
    for ( String entry : s.children( "files", "name" ) ) {
      String location = uri( entry );
      Kind kind = kind( location );
      if ( kind == Kind.MISSING ) {
        if ( !allowMissing ) {
          throw s.error( "no Parquet files found at " + entry );
        }
        LOG.logBasic( stepMeta.getName() + ": nothing found at " + entry + ", skipped" );
        continue;
      }
      DataFrameReader reader = spark.read();
      Dataset<Row> part;
      if ( delta ) {
        part = reader.format( "delta" ).load( location );
      } else {
        reader.option( "mergeSchema", unionByName );
        if ( kind == Kind.FOLDER ) {
          // as DuckDB: every *.parquet below the folder; with Hive partitioning the folders also become columns
          reader.option( "pathGlobFilter", "*.parquet" );
          if ( !hive ) {
            reader.option( "recursiveFileLookup", true );
          }
        }
        part = reader.parquet( location );
      }
      if ( withFile ) {
        part = part.withColumn( FILE_COLUMN,
          functions.regexp_replace( functions.col( "_metadata.file_path" ), "^file:(//)?", "" ) );
      }
      parts.add( part );
    }
    if ( parts.isEmpty() ) {
      return emptySource( s, withFile );
    }
    Dataset<Row> all = parts.get( 0 );
    for ( int i = 1; i < parts.size(); i++ ) {
      all = all.unionByName( parts.get( i ), unionByName );
    }
    return all;
  }

  /** No input: an empty data set with the configured columns, so the next steps get no rows and the right layout. */
  private Dataset<Row> emptySource( StepSettings s, boolean withFile ) {
    StructType schema = new StructType();
    List<String> names = s.fieldValues( "name" );
    List<String> columns = s.fieldValues( "column" );
    for ( int i = 0; i < names.size(); i++ ) {
      schema = schema.add( columns.get( i ) != null ? columns.get( i ) : names.get( i ), DataTypes.StringType );
    }
    if ( withFile ) {
      schema = schema.add( FILE_COLUMN, DataTypes.StringType );
    }
    return Util.getSparkSession().createDataFrame( Collections.<Row>emptyList(), schema );
  }

  @Override
  protected List<Column> extraColumns( StepSettings s, Dataset<Row> source ) {
    return s.isYes( "include_filename" ) ? Collections.singletonList( functions.col( FILE_COLUMN ) )
      : Collections.emptyList();
  }

  @Override
  protected Dataset<Row> finish( StepSettings s, Dataset<Row> selected ) {
    long limit = Const.toLong( s.get( "row_limit" ), 0 );
    return limit > 0 ? selected.limit( (int) Math.min( limit, Integer.MAX_VALUE ) ) : selected;
  }

  enum Kind { FILE, FOLDER, MISSING }

  /** @return what the location is: a file or glob with matches, a folder, or nothing */
  Kind kind( String location ) {
    try {
      Path path = new Path( location );
      FileSystem fs = path.getFileSystem( sparkContext.hadoopConfiguration() );
      FileStatus[] matches = fs.globStatus( path );
      if ( matches == null || matches.length == 0 ) {
        return Kind.MISSING;
      }
      boolean glob = location.chars().anyMatch( c -> c == '*' || c == '?' || c == '[' || c == '{' );
      if ( glob || !matches[ 0 ].isDirectory() ) {
        return Kind.FILE;
      }
      // as DuckDB: a folder without any *.parquet below it counts as nothing found
      RemoteIterator<LocatedFileStatus> files = fs.listFiles( path, true );
      while ( files.hasNext() ) {
        if ( files.next().getPath().getName().endsWith( ".parquet" ) ) {
          return Kind.FOLDER;
        }
      }
      return Kind.MISSING;
    } catch ( IOException e ) {
      throw new SparkEngineException( "Unable to check " + location, e );
    }
  }
}
