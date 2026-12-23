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

package com.pentaho.di.engine.spark.driver;

import com.google.common.base.Throwables;
import com.google.common.collect.Lists;
import com.pentaho.di.engine.spark.SystemManager;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.Engine;
import org.pentaho.di.engine.api.model.LogicalModelElement;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.engine.api.reporting.Metrics;
import org.pentaho.di.engine.api.reporting.Status;
import org.pentaho.di.engine.model.ActingPrincipal;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;

import java.text.MessageFormat;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;


/**
 * Standalone app for execution of the Spark engine.
 * Can be either run directly, or invoked from spark-submit.
 * The run-engine.sh script in this project can be used to
 * set spark properties and invoke this main.
 */
public class StandaloneSparkMain {
  private static final String RUN_IN_DRIVER = "RunInDriver";
  private static final String MASTER_LOCAL = "local[*]";
  private static final String ANONYMOUS = "anonymous";
  private static final String PRINT_PATTERN = "%-32s|%10s%10s%10s%10s%n";
  private static final String STEP_ID = "Step ID";
  private static final String IN = "in";
  private static final String OUT = "out";
  private static final String DROPPED = "dropped";
  private static final String IN_FLIGHT = "inFlight";
  private static final String EVENT_PATTERN = "{0} {1}: {2}";
  //messages
  private static final String USING_ENGINE = "StandaloneSparkMain.UsingEngine";
  private static final String COMPLETED = "StandaloneSparkMain.Completed";
  private static final String KTR_NOT_SPECIFIED = "StandaloneSparkMain.KtrNotSpecified";
  private static Class<?> PKG = StandaloneSparkMain.class;
  private static SystemManager systemManager = SystemManager.getInstance();

  public static void main( String[] args ) {
    CLI cli = new CLI();
    if ( args.length == 0 ) {
      cli.printUsage();
      System.exit( 2 );
    } else if ( cli.parse( Lists.newArrayList( args ) ) ) {
      SparkConf sparkConf = new SparkConf();
      if ( cli.runInDriver() ) {
        sparkConf.setAppName( RUN_IN_DRIVER ).setMaster( MASTER_LOCAL );
      }
      SparkContext sparkContext = SparkContext.getOrCreate( sparkConf );
      CompletableFuture<Void> execute = execute( cli );
      if ( !cli.keepAlive() ) {
        execute.whenComplete( ( success, error ) -> {
          Optional.ofNullable( error ).ifPresent( Throwable::printStackTrace );
          KettleEnvironment.shutdown();
          sparkContext.stop();
          System.exit( error == null ? 0 : 1 );
        } );
      }
    } else {
      System.exit( 2 );
    }
  }

  private static CompletableFuture<Void> execute( CLI cli ) {
    // Running in standalone mode
    String engineId = cli.getEngine();
    println( BaseMessages.getString( PKG, USING_ENGINE, engineId ) );
    return systemManager.loadEngine( engineId )
      .thenCombine( getTransformation( cli ), Engine::prepare )
      .thenCompose( context -> {
        context.setActingPrincipal( new ActingPrincipal( ANONYMOUS ) );
        context.setLoggingLogLevel( cli.getLogLevel() );
        context.subscribeAll( Transformation.class, Status.class, StandaloneSparkMain::printEvent );
        context.subscribeAll( Operation.class, Status.class, StandaloneSparkMain::printEvent );
        context.subscribeAll( Operation.class, Metrics.class, StandaloneSparkMain::printEvent );

        return context.execute();
      } )
      .thenAccept( result -> {
        println( BaseMessages.getString( PKG, COMPLETED ) );
        System.out.format( PRINT_PATTERN, STEP_ID, IN, OUT, DROPPED, IN_FLIGHT );
        result.getDataEventReport().forEach( ( operation, metrics ) -> System.out.format( PRINT_PATTERN,
          operation.getId(), metrics.getIn(), metrics.getOut(), metrics.getDropped(), metrics.getInFlight()
        ) );
      } );
  }

  private static void printEvent( LogicalModelElement src, Object event ) {
    println( MessageFormat.format( EVENT_PATTERN, src.getClass().getSimpleName(), src.getId(), event ) );
  }

  private static CompletableFuture<Transformation> getTransformation( CLI cli ) {
    return CompletableFuture.runAsync( systemManager::initializeOnce ).thenApply( ready -> {
      String ktrPath = cli.getKtrPath()
        .orElseThrow( () -> new IllegalArgumentException( BaseMessages.getString( PKG, KTR_NOT_SPECIFIED ) ) );
      try {
        return TransMetaConverter.convert( new TransMeta( ktrPath ) );
      } catch ( Exception e ) {
        throw Throwables.propagate( e );
      }
    } );
  }

  private static void println( String message ) {
    System.out.println( message );
  }
}
