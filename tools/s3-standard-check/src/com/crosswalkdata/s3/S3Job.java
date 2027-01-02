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

package com.crosswalkdata.s3;

import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Observation;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;

/**
 * S3 (CWDI-263): can Kettle code run inside Dataset.mapPartitions on Databricks standard access mode, and what of
 * today's engine (SparkContext, RDD, accumulators) is refused there? Every probe catches its own error, so one run
 * answers all of them. Lines "PASS name: ..." / "FAIL name: ..." go to stdout; the same as JSON to args[2] if set.
 * <p>
 * In a named package: on standard access mode Databricks starts a JAR task through its Scala kernel, which cannot
 * refer to a class in the default package ("not found: value S3Job").
 * <p>
 * args: input CSV (id,name,amount), output folder, [report folder], [folder of jars for the isolated-loader probe],
 * [jars to upload as artifacts, for a Spark Connect client, separated by ',']
 */
public class S3Job {
  static final StructType OUT = new StructType()
    .add( "id", DataTypes.StringType ).add( "name", DataTypes.StringType ).add( "amount", DataTypes.LongType );

  private static final Map<String, String> RESULTS = new LinkedHashMap<>();

  public static void main( String[] args ) throws Exception {
    String in = args[ 0 ];
    String out = args[ 1 ];
    String report = args.length > 2 && !args[ 2 ].isEmpty() ? args[ 2 ] : null;
    String loaderJars = args.length > 3 && !args[ 3 ].isEmpty() ? args[ 3 ] : null;
    String remote = System.getenv( "SPARK_REMOTE" );   // a local Spark Connect server; unset on Databricks
    SparkSession spark = remote == null ? SparkSession.builder().appName( "S3" ).getOrCreate() : LocalConnect.session( remote );
    if ( args.length > 4 && !args[ 4 ].isEmpty() ) {
      for ( String jar : args[ 4 ].split( "," ) ) {
        spark.addArtifact( jar );
      }
    }
    probe( "session", () -> "Spark " + spark.version() + ", " + spark.getClass().getName() );

    Dataset<Row> csv = spark.read().option( "header", "true" ).csv( in );
    probe( "kettle-rows-in-mapPartitions", () -> {
      csv.mapPartitions( new KettleFilter( false ), Encoders.row( OUT ) ).write().mode( "overwrite" )
        .parquet( out + "/core" );
      return rows( spark, out + "/core" );
    } );
    probe( "kettle-environment-on-executor", () -> {
      csv.mapPartitions( new KettleFilter( true ), Encoders.row( OUT ) ).write().mode( "overwrite" )
        .parquet( out + "/env" );
      return rows( spark, out + "/env" );
    } );
    probe( "metrics-through-observe", () -> {
      Observation seen = new Observation( "pdi" );
      csv.mapPartitions( new KettleFilter( false ), Encoders.row( OUT ) )
        .observe( seen, count( lit( 1 ) ).as( "rows_out" ) ).write().mode( "overwrite" ).parquet( out + "/observe" );
      return "rows_out=" + seen.getAsJava().get( "rows_out" );
    } );

    // what today's engine uses; expected to be refused on standard access mode
    probe( "sparkContext", () -> "appName " + spark.sparkContext().appName() );
    probe( "toJavaRDD", () -> "count " + csv.toJavaRDD().count() );
    probe( "accumulator", () -> {
      org.apache.spark.util.LongAccumulator acc = spark.sparkContext().longAccumulator( "pdi" );
      csv.foreach( (org.apache.spark.api.java.function.ForeachFunction<Row>) r -> acc.add( 1 ) );
      return "value " + acc.value();
    } );
    if ( loaderJars != null ) {
      probe( "isolated-loader-on-driver", () -> isolatedLoader( loaderJars ) );
    }

    RESULTS.forEach( ( k, v ) -> System.out.println( v.substring( 0, 4 ) + " " + k + ": " + v.substring( 5 ) ) );
    if ( report != null ) {
      spark.createDataFrame( List.of( RowFactory.create( json() ) ),
        new StructType().add( "report", DataTypes.StringType ) ).coalesce( 1 ).write().mode( "overwrite" ).text( report );
    }
  }

  /** Kettle's own metadata and compare: string fields to Kettle types, then keep amount > 50. */
  static final class KettleFilter implements MapPartitionsFunction<Row, Row> {
    private static final long serialVersionUID = 1L;
    private final boolean initEnvironment;

    KettleFilter( boolean initEnvironment ) {
      this.initEnvironment = initEnvironment;
    }

    @Override public Iterator<Row> call( Iterator<Row> input ) throws Exception {
      if ( initEnvironment ) {
        // In the standard-mode sandbox user.home is "?" and the cluster's environment variables don't arrive, so
        // Kettle would look for "?/.kettle/kettle.properties". Give it a writable home of its own.
        if ( System.getenv( "KETTLE_HOME" ) == null && System.getProperty( "KETTLE_HOME" ) == null ) {
          System.setProperty( "KETTLE_HOME", java.nio.file.Files.createTempDirectory( "kettle-home" ).toString() );
        }
        org.pentaho.di.core.KettleClientEnvironment.init();
      }
      org.pentaho.di.core.row.value.ValueMetaString text = new org.pentaho.di.core.row.value.ValueMetaString( "amount" );
      org.pentaho.di.core.row.value.ValueMetaInteger amount = new org.pentaho.di.core.row.value.ValueMetaInteger( "amount" );
      org.pentaho.di.core.row.RowMeta meta = new org.pentaho.di.core.row.RowMeta();
      meta.addValueMeta( new org.pentaho.di.core.row.value.ValueMetaString( "id" ) );
      meta.addValueMeta( new org.pentaho.di.core.row.value.ValueMetaString( "name" ) );
      meta.addValueMeta( amount );
      Long limit = 50L;
      List<Row> kept = new ArrayList<>();
      while ( input.hasNext() ) {
        Row r = input.next();
        Object[] data = { r.getString( 0 ), r.getString( 1 ), amount.convertData( text, r.getString( 2 ) ) };
        if ( meta.getValueMeta( 2 ).compare( data[ 2 ], limit ) > 0 ) {
          kept.add( RowFactory.create( data ) );
        }
      }
      return kept.iterator();
    }
  }

  /** Only for the local stand-in: the Spark Connect client's own builder, without the unified builder's token. */
  static final class LocalConnect {
    static SparkSession session( String url ) {
      return org.apache.spark.sql.connect.SparkSession.builder().remote( url ).getOrCreate();
    }
  }

  static String rows( SparkSession spark, String path ) {
    StringBuilder b = new StringBuilder();
    for ( Row r : spark.read().parquet( path ).orderBy( "id" ).collectAsList() ) {
      b.append( b.length() == 0 ? "" : " / " ).append( r.get( 0 ) ).append( ',' ).append( r.get( 1 ) ).append( ',' )
        .append( r.get( 2 ) );
    }
    return b.toString();
  }

  /** IsolatedDriverMain's approach: Kettle from a folder of jars in a child loader of the job's loader. */
  static String isolatedLoader( String folder ) throws Exception {
    File[] jars = new File( folder ).listFiles( f -> f.getName().endsWith( ".jar" ) );
    if ( jars == null || jars.length == 0 ) {
      throw new IllegalStateException( "no jars in " + folder );
    }
    URL[] urls = new URL[ jars.length ];
    for ( int i = 0; i < jars.length; i++ ) {
      urls[ i ] = jars[ i ].toURI().toURL();
    }
    // parent = the platform loader, so RowMeta can only come from the folder, not from the job's class path
    try ( URLClassLoader loader = new URLClassLoader( urls, ClassLoader.getPlatformClassLoader() ) ) {
      Class<?> c = Class.forName( "org.pentaho.di.core.row.RowMeta", true, loader );
      return jars.length + " jars; RowMeta from " + c.getProtectionDomain().getCodeSource().getLocation();
    }
  }

  static void probe( String name, Callable<String> check ) {
    try {
      RESULTS.put( name, "PASS " + check.call() );
    } catch ( Throwable t ) {
      RESULTS.put( name, "FAIL " + causes( t ) );
    }
  }

  /** The whole cause chain, one "class: first line" per level, so a task error shows its root cause. */
  static String causes( Throwable t ) {
    StringBuilder b = new StringBuilder();
    for ( Throwable c = t; c != null && b.length() < 2000; c = c.getCause() == c ? null : c.getCause() ) {
      String msg = String.valueOf( c.getMessage() ).split( "\n" )[ 0 ];
      b.append( b.length() == 0 ? "" : " <- caused by " ).append( c.getClass().getName() ).append( ": " )
        .append( msg.length() > 300 ? msg.substring( 0, 300 ) : msg );
    }
    return b.toString();
  }

  static String json() {
    StringBuilder b = new StringBuilder( "{" );
    RESULTS.forEach( ( k, v ) -> b.append( b.length() == 1 ? "" : "," ).append( '"' ).append( k ).append( "\":\"" )
      .append( v.replace( "\\", "\\\\" ).replace( "\"", "\\\"" ) ).append( '"' ) );
    return b.append( '}' ).toString();
  }
}
