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

package com.pentaho.di.engine.spark.util;

import com.google.common.collect.BiMap;
import com.google.common.collect.HashBiMap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.api.Subscriber;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.accumulators.CustomCollectionAccumulator;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import io.reactivex.Completable;
import io.reactivex.CompletableSource;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.util.AccumulatorV2;
import org.pentaho.di.core.QueueRowSet;
import org.pentaho.di.core.RowSet;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.plugins.Plugin;
import org.pentaho.di.core.plugins.PluginInterface;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.RowHandler;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

public class Util {

  public static final BiMap<LogLevel, org.pentaho.di.core.logging.LogLevel> LEVEL_MAP = HashBiMap.create();
  private static final Logger LOG = LoggerFactory.getLogger( Util.class );

  static {
    LEVEL_MAP.put( LogLevel.BASIC, org.pentaho.di.core.logging.LogLevel.BASIC );
    LEVEL_MAP.put( LogLevel.DEBUG, org.pentaho.di.core.logging.LogLevel.DEBUG );
    LEVEL_MAP.put( LogLevel.DETAILED, org.pentaho.di.core.logging.LogLevel.DETAILED );
    LEVEL_MAP.put( LogLevel.ERROR, org.pentaho.di.core.logging.LogLevel.ERROR );
    LEVEL_MAP.put( LogLevel.MINIMAL, org.pentaho.di.core.logging.LogLevel.MINIMAL );
    LEVEL_MAP.put( LogLevel.TRACE, org.pentaho.di.core.logging.LogLevel.ROWLEVEL );
  }

  /**
   * Hack method that allows replacing a stepType with another.  This is necessary in cases where the required plugin
   * will not be available in Spark (e.g. HadoopFileInput/Output) but we still need to load the meta in order to decide
   * how to deal with it.
   * <p>
   * This sort of substitution works with HadoopFileInput/Output only because the TextFileInput/Output metas are parent
   * classes.  In most cases substitution will not work and is not safe.
   */
  public static void overridePlugin( String originalType, String substituteType ) {
    PluginInterface
      original = PluginRegistry.getInstance().findPluginWithId( StepPluginType.class, originalType );
    PluginInterface
      substitute = PluginRegistry.getInstance().findPluginWithId( StepPluginType.class, substituteType );

    if ( original == null || !original.equals( substitute ) ) {
      if ( substitute instanceof Plugin ) {
        ( (Plugin) substitute ).setIds( new String[] { originalType, substituteType } );
      } else {
        // cannot override.
        throw new SparkEngineException( "couldn't substitute " + originalType + " with " + substituteType );
      }

    }
  }

  /**
   * Converts a map of future values to a single future map. Result is completed when
   * every input value is complete
   *
   * @param map map with future values
   * @param <K> map key type
   * @param <V> map value type
   * @return A future map with all keys and values
   */
  public static <K, V> CompletableFuture<ImmutableMap<K, V>> invertMap( Map<K, ? extends CompletableFuture<V>> map ) {
    CompletableFuture<ImmutableMap<K, V>> futureMap = map.entrySet().stream()
      // Convert to future stream
      .map( entry -> entry.getValue().thenApply( value -> Stream.of( Maps.immutableEntry( entry.getKey(), value ) ) ) )
      // Combine futures by merging streams
      .reduce(
        CompletableFuture.completedFuture( Stream.empty() ),
        ( left, right ) -> left.thenCombine( right, Stream::concat )
      )
      // Build the resulting map
      .thenApply( entryStream -> {
        ImmutableMap.Builder<K, V> builder = ImmutableMap.builder();
        entryStream.forEach( builder::put );
        return builder.build();
      } );
    ifCancelled( futureMap, () -> map.values().forEach( future -> future.cancel( false ) ) );
    return futureMap;
  }

  public static <T extends BaseStep> T getTypedStep( TransMeta transMeta, String stepName, Class<T> stepType ) {
    return getTypedStep( transMeta.findStep( stepName ), stepType );
  }

  public static <T extends BaseStep> T getTypedStep( StepMeta stepMeta, Class<T> stepType ) {
    return getTypedStep( stepMeta, stepType, 0 );
  }

  public static <T extends BaseStep> T getTypedStep( StepMeta stepMeta, Class<T> stepType, int copyNr ) {
    TransMeta transMeta = stepMeta.getParentTransMeta();
    StepMetaInterface smi = stepMeta.getStepMetaInterface();
    final Trans trans = getTrans( stepMeta );

    StepDataInterface sdi = smi.getStepData();
    BaseStep step = (BaseStep) smi.getStep( stepMeta, sdi, copyNr, transMeta, trans );
    step.initializeVariablesFrom( transMeta );
    step.setStepMetaInterface( smi );
    step.setStepDataInterface( sdi );

    return stepType.cast( step );
  }

  /**
   * Preps the trans: - makes log level consistent with transmeta - initializes rowsets based on trans topology.
   */
  private static Trans getTrans( StepMeta stepMeta ) {
    TransMeta transMeta = stepMeta.getParentTransMeta();
    Trans trans = new Trans();
    final LogChannel logChannel = new LogChannel( stepMeta );
    logChannel.setLogLevel( transMeta.getLogLevel() );
    trans.setLog( logChannel );
    trans.setLogLevel( transMeta.getLogLevel() );

    trans.rowsets = new ArrayList<>();
    trans.rowsets.addAll( createRowsets( transMeta, stepMeta ) );
    return trans;
  }

  public static List<RowSet> createRowsets( TransMeta transMeta, StepMeta stepMeta ) {
    return IntStream.range( 0, transMeta.nrTransHops() )
      .mapToObj( transMeta::getTransHop )
      .filter( hop -> stepMeta.equals( hop.getFromStep() ) || stepMeta.equals( hop.getToStep() ) )
      .map( hop -> {
        RowSet rs = new QueueRowSet();
        rs.setThreadNameFromToCopy( hop.getFromStep().getName(), 0, hop.getToStep().getName(), 0 );
        return rs;
      } )
      .collect( Collectors.toList() );
  }

  public static RowHandler rowGetter( Supplier<Object[]> get ) {
    return rowHandler( get, null, null );
  }

  public static RowHandler rowPutter( Consumer<Object[]> put ) {
    return rowHandler( null, put, null );
  }

  public static RowHandler rowHandler( Supplier<Object[]> get, Consumer<Object[]> put, RowErrorPutter err ) {
    return new RowHandler() {
      @Override public Object[] getRow() throws KettleException {
        return Optional.ofNullable( get ).orElse( () -> null ).get();
      }

      @Override public void putRow( RowMetaInterface rowMetaInterface, Object[] objects ) throws KettleStepException {
        Optional.ofNullable( put ).ifPresent( consumer -> consumer.accept( objects ) );
      }

      @Override
      public void putError( RowMetaInterface rowMetaInterface, Object[] objects, long l, String s, String s1,
                            String s2 )
        throws KettleStepException {
        Optional.ofNullable( err )
          .ifPresent( consumer -> consumer.putError( rowMetaInterface, objects, l, s, s1, s2 ) );
      }
    };
  }

  /**
   * Collect values from a stream into a Guava ImmutableMap. Use with {@link Stream#collect(Collector)}
   *
   * @param keyFunction   key extractor
   * @param valueFunction value extractor
   */
  public static <T, K, V> Collector<T, ?, ImmutableMap<K, V>> toImmutableMap( Function<T, K> keyFunction,
                                                                              Function<T, V> valueFunction ) {
    return Collector.of(
      ImmutableMap::<K, V>builder,
      ( builder, value ) -> builder.put( keyFunction.apply( value ), valueFunction.apply( value ) ),
      ( left, right ) -> left.putAll( right.build() ),
      ImmutableMap.Builder::build
    );
  }

  /**
   * Convert from an {@link CompletableSource} to a {@link CompletableFuture}
   * <p>
   * Use with {@link Completable#to(io.reactivex.functions.Function)}
   *
   * @param completable source
   * @return null or error future
   */
  public static CompletableFuture<Void> completableFuture( CompletableSource completable ) {
    CompletableFuture<Void> future = new CompletableFuture<>();
    Disposable disposable = Completable.wrap( completable ).subscribe(
      () -> future.complete( null ),
      future::completeExceptionally
    );
    ifCancelled( future, disposable::dispose );
    return future;
  }

  /**
   * Convert from an {@link Single} to a {@link CompletableFuture}
   * <p>
   * Use with {@link Single#to(io.reactivex.functions.Function)}
   *
   * @param single source
   * @return future with value or error
   */
  public static <T> CompletableFuture<T> completableFuture( Single<T> single ) {
    CompletableFuture<T> future = new CompletableFuture<>();
    Disposable disposable = single.subscribe( future::complete, future::completeExceptionally );
    ifCancelled( future, disposable::dispose );
    return future;
  }

  /**
   * Perform an action if the completable future is cancelled
   *
   * @param future source
   * @param action action
   */
  public static void ifCancelled( CompletableFuture<?> future, Runnable action ) {
    future.whenComplete( ( success, exception ) -> {
      if ( exception != null ) {
        //  BACKLOG-21778 - log the message as debug & suppress the stacktrace
        LOG.debug( exception.getMessage() );

      }
      // not sure why this is only executed for CancellationException.
      // other exceptions appear to get swallowed.
      if ( exception instanceof CancellationException ) {
        action.run();
      }

    } );
  }

  public static <K1, K2, V> ImmutableMap<K2, V> lookupKeys( Map<K1, V> map, Function<K1, K2> lookup ) {
    ImmutableMap.Builder<K2, V> builder = ImmutableMap.builder();
    map.forEach( ( id, future ) -> builder.put( lookup.apply( id ), future ) );
    return builder.build();
  }

  public static org.pentaho.di.core.logging.LogLevel mapKettleLogLevel( LogLevel loggingLogLevel ) {
    return LEVEL_MAP.getOrDefault( loggingLogLevel, org.pentaho.di.core.logging.LogLevel.BASIC );
  }

  public static SparkSession getSparkSession() {
    return SparkSession
      .builder()
      .appName( "SparkDriver" )
      .getOrCreate();
  }

  public static LoggingToAccumAdapter setLogAccumulators( String stepName, FunctionLogger transLogger,
                                                          FunctionLogger operationLogger ) {
    return setLogAccumulators( null, stepName, transLogger, operationLogger );
  }

  public static LoggingToAccumAdapter setLogAccumulators( String channelId, String stepName, FunctionLogger transLogger,
                                                          FunctionLogger operationLogger ) {
    LoggingToAccumAdapter loggingToAccumAdapter = new LoggingToAccumAdapter( channelId );
    KettleLogStore.getAppender().addLoggingEventListener( loggingToAccumAdapter );

    // Setting transformation generic log accumulator
    loggingToAccumAdapter.addTransLoggingAccumulator( transLogger.getAccumulator() );
    // Setting operation log accumulator
    loggingToAccumAdapter.addAccumulator( stepName, operationLogger.getAccumulator() );
    return loggingToAccumAdapter;
  }

  public static void removeLogAccumulatores( LoggingToAccumAdapter loggingToAccumAdapter ) {
    KettleLogStore.getAppender().removeLoggingEventListener( loggingToAccumAdapter );
  }

  public static FunctionLogger getTransformationLogger( Subscriber subscriber ) {
    return getFunctionLogger( SparkEngineContext.TRANS_LOGGING_ACCUM, subscriber );
  }

  public static FunctionLogger getOperationLogger( Subscriber subscriber ) {
    return getFunctionLogger( SparkEngineContext.OP_LOGGING_ACCUM, subscriber );
  }

  private static FunctionLogger getFunctionLogger( String type, Subscriber subscriber ) {
    Map<String, AccumulatorV2> accumulators = subscriber.getAccumulators();
    return new FunctionLogger( (CustomCollectionAccumulator) accumulators.get( type ) );
  }

  @FunctionalInterface interface RowErrorPutter {

    void putError( RowMetaInterface rowMetaInterface, Object[] objects, long l, String s, String s1,
                   String s2 );
  }
}
