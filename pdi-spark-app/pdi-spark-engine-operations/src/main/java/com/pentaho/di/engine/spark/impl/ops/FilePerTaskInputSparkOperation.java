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

import com.pentaho.di.engine.spark.api.BaseSparkOperation;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.functions.FilePerTaskStepFunction;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.impl.ops.util.FileUtil;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * A file input step read in parallel, one file per Spark task: the files are listed on the driver with Hadoop's file
 * system API, and each task runs the unchanged Kettle step on its file. Rows keep the file order. The Kettle step
 * opens its file through PDI VFS, so the paths must be readable by PDI on the executors (local or mounted paths).
 */
public abstract class FilePerTaskInputSparkOperation extends BaseSparkOperation {

  protected final transient StepMeta stepMeta;
  protected final transient TransMeta transMeta;
  protected final transient JavaSparkContext sparkContext;
  private final transient FilePerTaskStepFunction function;

  protected FilePerTaskInputSparkOperation( Operation operation, StepMeta stepMeta, JavaSparkContext sparkContext ) {
    super( operation );
    this.stepMeta = stepMeta;
    this.transMeta = stepMeta.getParentTransMeta();
    this.sparkContext = sparkContext;
    this.function = new FilePerTaskStepFunction( operationUUID, stepMeta );
  }

  /** @return the step id the function is registered under */
  protected abstract String stepId();

  /** @return true when the step fails if no file is found */
  protected abstract boolean failsWithoutFiles();

  @Override
  public void apply( Subscriber subscriber ) {
    try {
      subscriber.setDatasetOutput( CompletableFuture.completedFuture( read( subscriber ) ) );
    } catch ( RuntimeException e ) {
      OperationErrorEvent.sendEvent( sparkContext, getUUID(), e );
      throw e;
    }
  }

  Dataset<Row> read( Subscriber subscriber ) {
    List<String> files = files();
    if ( files.isEmpty() && failsWithoutFiles() ) {
      throw new SparkEngineException( stepMeta.getName() + ": no input file found" );
    }
    function.setMetricsAccumulator( subscriber.getMetricsAccumulator() );
    subscriber.getMetricsAccumulator().setCountRowIn( false );
    setLoggers( subscriber );
    StructType fileSchema = new StructType().add( "file", DataTypes.StringType );
    List<Row> fileRows = files.stream().map( RowFactory::create ).collect( Collectors.toList() );
    // one file per partition, in file order
    Dataset<Row> fileNames = Util.getSparkSession().createDataFrame(
      sparkContext.parallelize( fileRows, Math.max( 1, fileRows.size() ) ), fileSchema );
    StructType output = new StructTypeMapper( MetaHelper.getRowMeta( transMeta, operation.getId() ) ).schema();
    return fileNames.mapPartitions(
      function.asRegisteredFunction( stepId() ).toMapPartitionsFunction(), Encoders.row( output ) );
  }

  @SuppressWarnings( "rawtypes" )
  private void setLoggers( Subscriber subscriber ) {
    Map<String, AccumulatorV2> accumulators = subscriber.getAccumulators();
    if ( accumulators == null ) {
      return;
    }
    accumulators.values().stream().filter( acc -> !acc.isRegistered() ).forEach( sparkContext.sc()::register );
    Optional.ofNullable( accumulators.get( SparkEngineContext.TRANS_LOGGING_ACCUM ) )
      .map( CustomCollectionAccumulator.class::cast ).map( FunctionLogger::new )
      .ifPresent( logger -> function.setTransLogger( (FunctionLogger) logger ) );
    Optional.ofNullable( accumulators.get( SparkEngineContext.OP_LOGGING_ACCUM ) )
      .map( CustomCollectionAccumulator.class::cast ).map( FunctionLogger::new )
      .ifPresent( logger -> function.setOperationLogger( (FunctionLogger) logger ) );
  }

  /** The files of the step's file list, in order, as paths PDI VFS can open. */
  List<String> files() {
    List<String> files = new ArrayList<>();
    for ( StepFileList.Entry entry : StepFileList.entries( stepMeta ) ) {
      files.addAll( resolve( entry ) );
    }
    return files;
  }

  private List<String> resolve( StepFileList.Entry entry ) {
    String name;
    try {
      name = FileUtil.translateUri( transMeta.environmentSubstitute( entry.name ), transMeta );
    } catch ( FileSystemException e ) {
      throw new SparkEngineException( "Unable to translate " + entry.name, e );
    }
    String mask = transMeta.environmentSubstitute( entry.mask );
    String exclude = transMeta.environmentSubstitute( entry.excludeMask );
    try {
      Path path = new Path( name );
      FileSystem fs = path.getFileSystem( sparkContext.hadoopConfiguration() );
      FileStatus status = fs.getFileStatus( path );
      List<String> found = new ArrayList<>();
      if ( status.isFile() ) {
        found.add( toVfsPath( status.getPath() ) );
      } else {
        Pattern include = StringUtils.isBlank( mask ) ? null : Pattern.compile( mask );
        Pattern excluded = StringUtils.isBlank( exclude ) ? null : Pattern.compile( exclude );
        list( fs, status.getPath(), entry.includeSubfolders, include, excluded, found );
      }
      if ( found.isEmpty() && entry.required ) {
        throw new SparkEngineException( stepMeta.getName() + ": required file not found: " + name );
      }
      return found;
    } catch ( FileNotFoundException e ) {
      if ( entry.required ) {
        throw new SparkEngineException( stepMeta.getName() + ": required file not found: " + name, e );
      }
      return new ArrayList<>();
    } catch ( IOException e ) {
      throw new SparkEngineException( stepMeta.getName() + ": cannot list " + name, e );
    }
  }

  private static void list( FileSystem fs, Path dir, boolean recurse, Pattern include, Pattern exclude,
                            List<String> found ) throws IOException {
    FileStatus[] children = fs.listStatus( dir );
    java.util.Arrays.sort( children, java.util.Comparator.comparing( s -> s.getPath().getName() ) );
    for ( FileStatus child : children ) {
      String fileName = child.getPath().getName();
      if ( child.isDirectory() ) {
        if ( recurse ) {
          list( fs, child.getPath(), true, include, exclude, found );
        }
      } else if ( ( include == null || include.matcher( fileName ).matches() )
        && ( exclude == null || !exclude.matcher( fileName ).matches() ) ) {
        found.add( toVfsPath( child.getPath() ) );
      }
    }
  }

  /** Local files as plain paths (PDI VFS reads them), other file systems as URIs. */
  static String toVfsPath( Path path ) {
    URI uri = path.toUri();
    return uri.getScheme() == null || "file".equals( uri.getScheme() ) ? uri.getPath() : uri.toString();
  }

  @Override
  public Optional<Operation> getLogicalOperation() {
    return Optional.of( operation );
  }
}
