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

package com.pentaho.di.engine.spark.impl;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.api.SparkOperationResolver;
import com.pentaho.di.engine.spark.impl.accumulators.LogEntryAccumulator;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.execution.DriverTask;
import com.pentaho.di.engine.spark.impl.execution.ExecutionPlan;
import com.pentaho.di.engine.spark.impl.execution.JobGroupDriverTask;
import com.pentaho.di.engine.spark.impl.execution.TaskObservable;
import com.pentaho.di.engine.spark.impl.listeners.LoggingAccumSparkListener;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.impl.listeners.SparkTaskMetricsListener;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.Util;
import io.reactivex.BackpressureStrategy;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.observables.ConnectableObservable;
import io.reactivex.observers.DisposableObserver;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.subjects.ReplaySubject;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.logging.DefaultLogLevel;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.ExecutionResult;
import org.pentaho.di.engine.api.events.LogEvent;
import org.pentaho.di.engine.api.events.MetricsEvent;
import org.pentaho.di.engine.api.events.PDIEvent;
import org.pentaho.di.engine.api.events.StatusEvent;
import org.pentaho.di.engine.api.events.SubTransCreationEvent;
import org.pentaho.di.engine.api.model.LogicalModelElement;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.reporting.LogEntry;
import org.pentaho.di.engine.api.reporting.LogLevel;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.engine.api.reporting.SubTransCreation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.reactivestreams.Publisher;

import java.io.Serializable;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.UUID.randomUUID;

/**
 * Provides an execution context on the Spark Engine, used by Spark Driver´s ExecutionRequestHandler.execute() method.
 * Holds information about the transformation, its parameters and environment. Provides the ability to compile (choosing
 * the native spark operations for each step whenever they exist), build an execution plan and execute a transformation.
 * Allow also controlling transformation execution.
 */
@SuppressWarnings( { "squid:S3008", "squid:CommentedOutCodeLine" } )
// PKG is our standard see 108, and mapping info is an example
public class SparkEngineContext implements ExecutionContext {
  public static final int REPLAY_BUFFER_MAX_AGE = 30;
  public static final int REPLAY_BUFFER_MAX_SIZE = 1000;
  public static final String TRANS_LOGGING_ACCUM = "trans_logging";
  public static final String OP_LOGGING_ACCUM = "op_logging";
  public static final String SEP = "-";
  //messages
  public static final String STOPPING_TRANSF_JOBGROUPID = "SparkEngineContext.StoppingJobGroupId";
  public static final String SAFESTOPPING_TRANSF_JOBGROUPID = "SparkEngineContext.SafeStoppingJobGroupId";
  public static final String RUNNING_TRANSFORMATION = "SparkEngineContext.RunningTransformation";
  public static final String SPARK_APPLICATION_ID = "SparkEngineContext.SparkApplicationId";
  public static final String RUNNING_NXT_DRV_TASK = "SparkEngineContext.RunningNextDriverTask";
  public static final String TRANSFORMATION_FINISHED = "SparkEngineContext.TransformationFinished";
  public static final String OPERATION_NOT_FOUND = "SparkEngineContext.OperationNotFound";
  public static final String COMPILING_TRANSFORMATION = "SparkEngineContext.CompilingTransformation";
  public static final String RDD_FINAL_STEP_NOT_IDENTIFIED = "RDD_FINAL_STEP_NOT_IDENTIFIED";
  public static final String RDD_INITIAL_STEP_NOT_IDENTIFIED = "RDD_INITIAL_STEP_NOT_IDENTIFIED";
  public static final String SUBTRANSFORMATIONS = "SubTransformations";
  private static final long MAX_STREAMSHUTDOWN_WAIT = 360000; // 6 minutes
  private static Class<?> PKG = SparkEngineContext.class;
  private static LogChannelInterface logChannel =
    KettleLogStore.getLogChannelInterfaceFactory().create( SparkEngineContext.class );
  final Map<String, MetricsAccumulator> metricsAccumulators;
  private final Map<String, Object> parameters = new HashMap<>();
  private final Map<String, Object> environment = new HashMap<>();
  private final SparkEngine engine;
  private final Transformation transformation;
  private final JavaSparkContext sparkContext;
  private final SparkOperationResolver resolver;
  // Global accumulator for transformation logging
  private final LogEntryAccumulator transLoggingAccumulator;
  private final String jobGroupId;
  private final String jobGroupDescription;
  private Principal actingPrincipal;
  private LogLevel loggingLogLevel;
  private Single<ExecutionPlan> executionPlanSingle;
  private ReplaySubject<LogEntry> loggingSubject;
  private AtomicBoolean listenerRegistered = new AtomicBoolean( false );
  private Map<String, Dataset<Row>> initialDatasets = new HashMap<>();
  private Map<String, Dataset<Row>> finalDatasets = new HashMap<>();
  private List<String> resultFiles;
  private LoggingToAccumAdapter loggingToAccumAdapter;
  private List<JavaStreamingContext> childStreamingContexts = new CopyOnWriteArrayList<>();
  private SparkSession sparkSession;

  // Mapping information
  // Used by steps with Mapping (Simple Mapping step & Mapping step ) to inject the mapping information to the
  // Mapping Input (one or more) and Mapping Output (one or more) steps in the sub-transformation
  // Example of the mapping information:
  //      { mappingInput1={ columnA=newColumnA, columnB=newColumnB }, mappingInput2={ columnC=newColumnC },
  //        mappingOutput1={ columnD=newColumnD}, mappingOutput2={ columnX=newColumnX, columnY=newColumnY } }
  private Map<String, Map<String, String>> mappings;

  public SparkEngineContext( SparkEngine engine, Transformation trans,
                             SparkOperationResolver resolver ) {
    this( engine, trans, null, resolver, Maps.newConcurrentMap() );
  }

  public SparkEngineContext( SparkEngine engine, Transformation trans, JavaSparkContext javaSparkContext,
                             SparkOperationResolver resolver, Map<String, MetricsAccumulator> metricsAccumulators ) {
    // DO NOT PUT GUARDS for null in this constructor they an exception that hangs the spark application.
    this.engine = engine;
    this.transformation = trans;
    // The SparkSession is created off the main thread on line 135 of SparkContextDriver
    // If you need to add options add them there, not here.
    // In the case of preforming unit tests the session must be created and then set to active.
    this.sparkSession = SparkSession.builder().getOrCreate();

    if ( javaSparkContext == null ) {
      this.sparkContext = new JavaSparkContext( sparkSession.sparkContext() );
    } else {
      this.sparkContext = javaSparkContext;
    }

    this.resolver = resolver;
    // init the class that will get kettle log events and add to spark log accumulators: transf & operations
    this.loggingToAccumAdapter = new LoggingToAccumAdapter();
    // now add as kettle log event listener
    KettleLogStore.getAppender().addLoggingEventListener( loggingToAccumAdapter );

    this.loggingSubject = ReplaySubject
      .createWithTimeAndSize( REPLAY_BUFFER_MAX_AGE, TimeUnit.SECONDS, Schedulers.trampoline(),
        REPLAY_BUFFER_MAX_SIZE );

    // Register the Transformation Logging Accumulator
    this.transLoggingAccumulator =
      LogEntryAccumulator.getTransformationLogging( sparkContext, loggingSubject, loggingToAccumAdapter );

    // Defer creation of execution plan until needed
    this.executionPlanSingle = Single.fromCallable( this::createExecutionPlan ).cache();
    this.metricsAccumulators = metricsAccumulators;
    //set job group id and group description
    jobGroupDescription =
      transformation.getConfig() != null
        ? (String) transformation.getConfig().get( TransMetaConverter.TRANS_META_NAME_CONF_KEY )
        : transformation.getId();
    jobGroupId =
      jobGroupDescription != null ? jobGroupDescription + SEP + randomUUID().toString() : randomUUID().toString();
    this.resultFiles = new ArrayList<>();

  }

  @Override public Map<String, Object> getParameters() {
    return ImmutableMap.copyOf( parameters );
  }

  @Override public void setParameters( Map<String, Object> parameters ) {
    this.parameters.clear();
    this.parameters.putAll( parameters );
  }

  @Override public Map<String, Object> getEnvironment() {
    return ImmutableMap.copyOf( environment );
  }

  @Override public void setEnvironment( Map<String, Object> environment ) {
    this.environment.clear();
    this.environment.putAll( environment );
  }

  @Override public void setParameter( String key, Object value ) {
    this.parameters.put( key, value );
  }

  @Override public void setEnvironment( String key, Object value ) {
    this.environment.put( key, value );
  }

  public LogLevel getLoggingLogLevel() {
    return loggingLogLevel;
  }

  public void setLoggingLogLevel( LogLevel logLevel ) {
    DefaultLogLevel.setLogLevel( Util.mapKettleLogLevel( logLevel ) );
    logChannel.setLogLevel( DefaultLogLevel.getLogLevel() );
    this.loggingLogLevel = logLevel;
  }

  @Override
  public void stopTransformation() {
    logChannel.logDetailed( BaseMessages.getString( PKG, STOPPING_TRANSF_JOBGROUPID, jobGroupId ) );
    childStreamingContexts.forEach( stream -> {
      logChannel.logDebug( "Stopping streaming context." );
      // stop forcefully
      stream.stop( false, false );
    } );
    sparkContext.cancelJobGroup( jobGroupId );
  }

  @Override
  @SuppressWarnings( "squid:S2142" ) // This interrupt exception is handle properly
  public void safeStopTransformation() {
    logChannel.logDetailed( BaseMessages.getString( PKG, SAFESTOPPING_TRANSF_JOBGROUPID, jobGroupId ) );
    childStreamingContexts.forEach( stream -> {
      logChannel.logDebug( "Stopping streaming context." );
      // stop while leaving spark context, allowing already received data to be processed.
      stream.stop( false, true );
    } );
    childStreamingContexts.forEach( stream -> {
      try {
        stream.awaitTerminationOrTimeout( MAX_STREAMSHUTDOWN_WAIT );
      } catch ( InterruptedException e ) {
        logChannel.logError( e.getMessage(), e );
      }
    } );
    sparkContext.cancelJobGroup( jobGroupId );
  }

  public void registerStreamingContext( JavaStreamingContext streamingContext ) {
    childStreamingContexts.add( streamingContext );
  }


  @Override public Transformation getTransformation() {
    return transformation;
  }

  @Override public CompletableFuture<ExecutionResult> execute() {
    logChannel.logDebug( BaseMessages.getString( PKG, RUNNING_TRANSFORMATION ) );

    // Send Spark Application ID to client
    String sparkApplicationId = sparkSession.sparkContext().applicationId();
    LogEntry sparkAppLog = LogEntry.LogEntryBuilder
      .aLogEntry()
      .withMessage( BaseMessages.getString( PKG, SPARK_APPLICATION_ID, sparkApplicationId ) )
      .withLogLevel( LogLevel.BASIC )
      .build();
    transLoggingAccumulator.getAccumulator().add( sparkAppLog );

    // if log level is DEBUG or TRACE then lets activate SparkTaskMetricsListener to return Spark Metrics to client
    if ( loggingLogLevel == LogLevel.DEBUG || loggingLogLevel == LogLevel.TRACE ) {
      sparkContext.sc().addSparkListener( new SparkTaskMetricsListener( transLoggingAccumulator.getAccumulator() ) );
    }

    ExecutionPlan executionPlan = getExecutionPlan();
    // Generate report from any gathered metrics
    ImmutableMap.Builder<Operation, CompletableFuture<Metrics>> reportBuilder = ImmutableMap.builder();
    for ( TaskObservable taskObservable : executionPlan.getMaterializedOperations().values() ) {
      taskObservable.getSparkOperation().getLogicalOperation().ifPresent( operation -> {
        CompletableFuture<Metrics> future = taskObservable.getMetrics().lastOrError().to( Util::completableFuture );
        reportBuilder.put( operation, future );
      } );
    }
    final CompletableFuture<ImmutableMap<Operation, Metrics>> report = Util.invertMap( reportBuilder.build() );

    // Add result observer
    ConnectableObservable<DriverTask> driverTasks = executionPlan.getDriverTasks();
    driverTasks.subscribe( new DisposableObserver<DriverTask>() {
      @Override public void onNext( DriverTask driverTask ) {
        // using JobGroupDriverTask to set spark jobgroup setting before executing the job
        // interruptOnCancel must be false so the driver session keep running after stopping an execution
        engine.getExecutorService()
          .execute( JobGroupDriverTask.create( sparkContext, jobGroupId, jobGroupDescription, false, driverTask ) );
        if ( logChannel.isDebug() ) {
          logChannel
            .logDebug( BaseMessages.getString( PKG, RUNNING_NXT_DRV_TASK, driverTask.getSparkOperation().getId() ) );
        }
      }

      @Override public void onError( Throwable e ) {
        // remove the kettle log event listener added
        if ( logChannel.isDebug() ) {
          logChannel.logError( "Error was caught: " +  e.getMessage(), e );
        }
        KettleLogStore.getAppender().removeLoggingEventListener( loggingToAccumAdapter );
        report.completeExceptionally( e );
      }

      @Override public void onComplete() {
        if ( logChannel.isDebug() ) {
          logChannel.logDebug( BaseMessages.getString( PKG, TRANSFORMATION_FINISHED ) );
        }
        // remove the kettle log event listener added
        KettleLogStore.getAppender().removeLoggingEventListener( loggingToAccumAdapter );
      }
    } );

    // Start execution
    driverTasks.connect();

    return report.thenApply( SparkEngine.Result::new );
  }

  private SparkOperation compile( Operation operation, StepMeta stepMeta ) {
    Objects.requireNonNull( operation );
    Objects.requireNonNull( stepMeta );
    try {
      return resolver.resolve( operation, transformation, stepMeta, sparkContext, this );
    } catch ( KettlePluginException e ) {
      throw new IllegalStateException( e );
    }
  }

  @Override public Principal getActingPrincipal() {
    return actingPrincipal;
  }

  @Override public void setActingPrincipal( Principal actingPrincipal ) {
    this.actingPrincipal = actingPrincipal;
  }

  @Override
  @SuppressWarnings( "squid:S3776" ) // It needs to be this complex
  public <S extends LogicalModelElement, D extends Serializable> Publisher<PDIEvent<S, D>> eventStream( S source,
                                                                                                        Class<D> type
  ) {
    ExecutionPlan executionPlan = getExecutionPlan();

    // Transformation Status monitor
    if ( source instanceof Transformation ) {

      if ( Status.class == type ) {
        return executionPlan.getStatus()
          .map( status -> (PDIEvent<S, D>) new StatusEvent<>( transformation, status ) )
          .toFlowable( BackpressureStrategy.BUFFER );
      } else if ( type == LogEntry.class ) {

        if ( loggingSubject == null ) {
          loggingSubject = ReplaySubject
            .createWithTimeAndSize( REPLAY_BUFFER_MAX_AGE, TimeUnit.SECONDS, Schedulers.trampoline(),
              REPLAY_BUFFER_MAX_SIZE );
        }

        if ( !listenerRegistered.getAndSet( true ) ) {
          sparkContext.sc()
            .addSparkListener( new LoggingAccumSparkListener( transLoggingAccumulator ) );
        }

        return loggingSubject
          .map( logEntry -> (PDIEvent<S, D>) new LogEvent<>( (Transformation) source, logEntry ) )
          .toFlowable( BackpressureStrategy.BUFFER );
      }
    }

    if ( source instanceof Operation ) {
      TaskObservable taskObservable = executionPlan.getMaterializedOperations().get( source.getId() );
      Optional<Operation> operation = Optional.ofNullable( taskObservable )
        .map( TaskObservable::getSparkOperation )
        .flatMap( SparkOperation::getLogicalOperation );
      if ( !operation.isPresent() ) {
        String message = BaseMessages.getString( PKG, OPERATION_NOT_FOUND, source.getId() );
        return Flowable.error( new IllegalArgumentException( message ) );
      } else if ( type == Status.class ) {
        // Operation status monitor
        return taskObservable.getStatus()
          .map( status -> (PDIEvent<S, D>) new StatusEvent<>( operation.get(), status ) )
          .toFlowable( BackpressureStrategy.BUFFER );
      } else if ( type == Metrics.class ) {
        // Operation metrics monitor
        return taskObservable.getMetrics()
          .map( metrics -> (PDIEvent<S, D>) new MetricsEvent<>( operation.get(), metrics ) )
          .toFlowable( BackpressureStrategy.LATEST );
      } else if ( type == LogEntry.class ) {
        // Operation status monitor
        return taskObservable.getLogging()
          .map( logEntry -> (PDIEvent<S, D>) new LogEvent<>( operation.get(), logEntry ) )
          .toFlowable( BackpressureStrategy.BUFFER );
      } else if ( type == SubTransCreation.class ) {
        // Sub trans creation
        return taskObservable.getSubTransCreation()
          .map( subTransCreation -> (PDIEvent<S, D>) new SubTransCreationEvent<>( operation.get(), subTransCreation ) )
          .toFlowable( BackpressureStrategy.BUFFER );
      }
    }

    // Default to an empty publisher if topic cannot be monitored
    return Flowable.empty();
  }

  @Override public Collection<LogicalModelElement> getReportingSources() {
    return ImmutableList.<LogicalModelElement>builder()
      .add( transformation )
      .addAll( transformation.getOperations() )
      .build();
  }

  private ExecutionPlan getExecutionPlan() {
    // Build out execution plan, apply logical model
    return executionPlanSingle.blockingGet();
  }

  private ExecutionPlan createExecutionPlan() {
    logChannel.logDebug( BaseMessages.getString( PKG, COMPILING_TRANSFORMATION ) );

    // Resolve transMeta from model
    TransMeta transMeta = MetaHelper.getTransMeta( transformation, environment );

    // Get steps by name
    ImmutableMap<String, StepMeta> stepMetas = transMeta.getSteps().stream()
      .collect( Util.toImmutableMap( StepMeta::getName, stepMeta -> stepMeta ) );

    return new ExecutionPlan.Builder( sparkContext )
      .add( transformation.getOperations(), operation -> compile( operation, stepMetas.get( operation.getId() ) ) )
      // lets use the same LoggingToAccumAdapter object in the driver
      // avoiding the creation of new kettle log listeners for each operation
      .addKettleLogListener( loggingToAccumAdapter )
      .addAccumulator( TRANS_LOGGING_ACCUM, transLoggingAccumulator.getAccumulator() )
      .metricAccumulators( metricsAccumulators )
      .build( sparkContext );
  }

  public SparkEngine getEngine() {
    return engine;
  }

  SparkOperationResolver getResolver() {
    return resolver;
  }

  /**
   * @return
   * @deprecated
   */
  @Deprecated
  public Optional<JavaRDD<Row>> getInitialRdd() {
    if ( !initialDatasets.isEmpty() && !initialDatasets.containsKey( RDD_INITIAL_STEP_NOT_IDENTIFIED ) ) {
      // return value of the first key
      return getInitialRdd( initialDatasets.keySet().iterator().next() );
    }
    return getInitialRdd( RDD_INITIAL_STEP_NOT_IDENTIFIED );
  }

  @Deprecated
  public void setInitialRdd( JavaRDD<Row> initialRDD ) {
    this.initialDatasets.put( RDD_INITIAL_STEP_NOT_IDENTIFIED,
      sparkSession.createDataset( initialRDD.rdd(), Encoders.javaSerialization( Row.class ) ) );
  }

  public Optional<Dataset<Row>> getInitialDataset() {
    if ( !initialDatasets.isEmpty() && !initialDatasets.containsKey( RDD_INITIAL_STEP_NOT_IDENTIFIED ) ) {
      return getInitialDataset( initialDatasets.keySet().iterator().next() );
    }

    return getInitialDataset( RDD_INITIAL_STEP_NOT_IDENTIFIED );
  }

  public void setInitialDataset( Dataset<Row> initialDataset ) {
    this.initialDatasets.put( RDD_INITIAL_STEP_NOT_IDENTIFIED, initialDataset );
  }

  /**
   * @param stepName
   * @return
   * @deprecated
   */
  @Deprecated
  public Optional<JavaRDD<Row>> getInitialRdd( String stepName ) {
    if ( Optional.ofNullable( initialDatasets.get( stepName ) ).isPresent() ) {
      return Optional.ofNullable( initialDatasets.get( stepName ).javaRDD() );
    }

    return Optional.ofNullable( null );
  }

  public Optional<Dataset<Row>> getInitialDataset( String stepName ) {
    return Optional.ofNullable( initialDatasets.get( stepName ) );
  }

  @Deprecated
  public void addInitialRdd( String stepName, JavaRDD<Row> initialRDD ) {
    this.initialDatasets.put( stepName,
      sparkSession.createDataset( initialRDD.rdd(), Encoders.javaSerialization( Row.class ) ) );
  }

  public void addInitialDataset( String stepName, Dataset<Row> initialDataset ) {
    this.initialDatasets.put( stepName, initialDataset );
  }

  @Deprecated
  public void addFinalRdd( String stepName, JavaRDD<Row> finalRDD ) {
    this.finalDatasets.put( stepName,
      sparkSession.createDataset( finalRDD.rdd(), Encoders.javaSerialization( Row.class ) ) );
  }

  public void addFinalDataset( String stepName, Dataset<Row> finalDataset ) {
    this.finalDatasets.put( stepName, finalDataset );
  }

  @Deprecated
  public Optional<JavaRDD<Row>> getFinalRdd() {
    if ( !finalDatasets.isEmpty() && !finalDatasets.containsKey( RDD_FINAL_STEP_NOT_IDENTIFIED ) ) {
      // return value of the first key
      return getFinalRdd( finalDatasets.keySet().iterator().next() );
    }
    return getFinalRdd( RDD_FINAL_STEP_NOT_IDENTIFIED );
  }

  @Deprecated
  public void setFinalRdd( JavaRDD<Row> finalRDD ) {
    this.finalDatasets.put( RDD_FINAL_STEP_NOT_IDENTIFIED,
      sparkSession.createDataset( finalRDD.rdd(), Encoders.javaSerialization( Row.class ) ) );
  }

  public Optional<Dataset<Row>> getFinalDataset() {
    if ( !finalDatasets.isEmpty() && !finalDatasets.containsKey( RDD_FINAL_STEP_NOT_IDENTIFIED ) ) {
      // return value of the first key
      return getFinalDataset( finalDatasets.keySet().iterator().next() );
    }
    return getFinalDataset( RDD_FINAL_STEP_NOT_IDENTIFIED );
  }

  public void setFinalDataset( Dataset<Row> finalDataset ) {
    this.finalDatasets.put( RDD_FINAL_STEP_NOT_IDENTIFIED, finalDataset );
  }

  @Deprecated
  public Optional<JavaRDD<Row>> getFinalRdd( String stepName ) {
    if ( Optional.ofNullable( finalDatasets.get( stepName ) ).isPresent() ) {
      return Optional.ofNullable( finalDatasets.get( stepName ).javaRDD() );
    }

    return Optional.ofNullable( null );
  }

  public Optional<Dataset<Row>> getFinalDataset( String stepName ) {
    return Optional.ofNullable( finalDatasets.get( stepName ) );
  }

  @Deprecated
  public Map<String, JavaRDD<Row>> getFinalRdds() {
    Map<String, JavaRDD<Row>> finalRDDs = new HashMap<>();
    finalDatasets.forEach( ( k, v ) ->
      finalRDDs.put( k, v.javaRDD() )
    );

    return finalRDDs;
  }

  public Map<String, Dataset<Row>> getFinalDatasets() {
    return finalDatasets;
  }

  public void addResultFile( String resultFile ) {
    resultFiles.add( resultFile );
  }

  public List<String> getResultFiles() {
    return resultFiles;
  }

  @SuppressWarnings( "squid:S3655" ) // the get on line 611 is never optional
  public SparkEngineContext createSubTransContext( String subTransPath ) {
    Map<String, Transformation> subTransformations =
      (HashMap) transformation.getConfig( SUBTRANSFORMATIONS ).get();
    Transformation subtrans = subTransformations.get( subTransPath );
    return createSubTransContext( subtrans );
  }

  public SparkEngineContext createSubTransContext( Transformation transformation ) {
    // Question will Hive still work in a subtrans because the a new instance of JavaSparkContext is created?
    SparkEngineContext subTransContext =
      new SparkEngineContext( engine, transformation, sparkContext, resolver, metricsAccumulators );
    subTransContext.setLoggingLogLevel( loggingLogLevel );
    subTransContext.setEnvironment( getEnvironment() );

    return subTransContext;
  }

  /**
   * Mapping information that must be processed by the mapping input and mapping output steps running in this context
   *
   * @param mappingsToAdd all the mapping (input and output)
   */
  public void addMapping( Map<String, Map<String, String>> mappingsToAdd ) {
    if ( mappings == null ) {
      mappings = new HashMap<>();
    }
    mappings.putAll( mappingsToAdd );
  }

  /**
   * Returns the mapping to be processed by the identified step. The step name should be from a mapping input step or
   * from mapping output step
   *
   * @param stepname identifies the mapping input/output step
   * @return mapping to be processed by the step identified
   */
  public Map<String, String> getMapping( String stepname ) {
    return mappings == null ? null : mappings.get( stepname );
  }

  public Map<String, Dataset<Row>> getInitialDatasets() {
    return initialDatasets;
  }

  /**
   * Return the class responsible for listening for kettle log events and adding to the register spark accumulators
   *
   * @return LoggingToAccumAdapter
   */
  public LoggingToAccumAdapter getLoggingToAccumAdapter() {
    return loggingToAccumAdapter;
  }

  public JavaSparkContext getJavaSparkContext() {
    return sparkContext;
  }

}
