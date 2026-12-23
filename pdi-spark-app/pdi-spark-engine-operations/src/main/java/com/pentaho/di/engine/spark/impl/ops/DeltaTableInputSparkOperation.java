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
import com.pentaho.di.engine.spark.impl.functions.FileInputConverterFunction;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.trans.step.StepMeta;

/**
 * Delta Table Input on Spark: reads a Delta table by name or path, optionally at a version or timestamp. Filter and
 * fields are applied by {@link LakehouseInputSparkOperation}. Table names need a Delta-aware catalog
 * (spark.sql.catalog.spark_catalog, built in on Databricks).
 */
@SparkOperationMapping( stepIds = { DeltaTableInputSparkOperation.STEP_ID } )
public class DeltaTableInputSparkOperation extends LakehouseInputSparkOperation {
  static final String STEP_ID = "DeltaTableInput";

  public DeltaTableInputSparkOperation( Operation operation, @SuppressWarnings( "unused" ) Transformation transformation,
                                        StepMeta stepMeta, JavaSparkContext sparkContext,
                                        @SuppressWarnings( "unused" ) ExecutionContext executionContext ) {
    super( operation, stepMeta, sparkContext );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( DeltaTableInputSparkOperation::new, FileInputConverterFunction::new );
  }

  @Override
  protected String stepId() {
    return STEP_ID;
  }

  @Override
  protected Dataset<Row> source( StepSettings s ) {
    String table = s.get( "table" );
    String path = s.get( "path" );
    String version = s.get( "version" );
    String timestamp = s.get( "timestamp" );
    if ( ( table == null ) == ( path == null ) ) {
      throw s.error( "set either a table name or a path" );
    }
    if ( version != null && timestamp != null ) {
      throw s.error( "set either a version or a timestamp, not both" );
    }
    DataFrameReader reader = Util.getSparkSession().read().format( "delta" );
    if ( version != null ) {
      try {
        reader.option( "versionAsOf", Long.parseLong( version ) );
      } catch ( NumberFormatException e ) {
        throw s.error( "the version must be a whole number: " + version );
      }
    }
    if ( timestamp != null ) {
      reader.option( "timestampAsOf", timestamp );
    }
    return table != null ? reader.table( table ) : reader.load( uri( path ) );
  }
}
