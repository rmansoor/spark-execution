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

import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.sql.SparkSession;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.engine.api.Engine;
import org.pentaho.di.engine.api.remote.ExecutionFetchRequest;
import org.pentaho.di.i18n.BaseMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.security.Principal;
import java.security.PrivilegedExceptionAction;
import java.util.Map;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Driver Server for the Spark jobs execution with Spark Context Reuse
 */
public class SparkContextDriver {
  private static final Class<?> PKG = SparkContextDriver.class;
  private static final Logger LOG = LoggerFactory.getLogger( SparkContextDriver.class );
  //messages
  private static final String DRV_IDLE_TOUT_EXP = "SparkContextDriver.IdleTimeExpiredClosing";
  private static final String DRV_SESS_MONITOR_INTRVL_CHECK = "SparkContextDriver.SessionMonitorIntervalCheck";
  private static final String DRV_LIV_TOUT_EXP = "SparkContextDriver.LivingTimeExpired";
  private static final String DRV_SESS_NOT_REUSED = "SparkContextDriver.SessionNotReused";
  private static final String DRV_IDLE_TOUT_EXPIRED = "SparkContextDriver.IdleTimeExpired";
  private static final String WAIT_ACTV_JOBS_FINSH = "SparkContextDriver.WaitingActiveJobs";
  private static final String WBSCK_DRV_CLT_ENDED = "SparkContextDriver.DriverStarted";
  private static final String WBSCK_DRV_CLT_STARTED = "SparkContextDriver.StartingDriver";
  private static final String FLD_CLS_KETTLE_ENV = "SparkContextDriver.FailedClosingEnvironment";
  private static final String CLS_KETTLE_SPARK_SESS = "SparkContextDriver.ClosingEnvironment";
  private static final String CLS_KETTLE_SPARK_SESS_COMPLETE = "SparkContextDriver.ClosingEnvironmentComplete";
  private static final String NO_FIRST_REQ_TIMEOUT = "SparkContextDriver.NoFirstRequestWithinTimeout";
  private static final String DRV_FINALIZED = "SparkContextDriver.DriverFinalized";
  private static final String ERROR_LOG = "SparkContextDriver.UnexpectedError";
  private static final String ENDED_JOB_QUEUE_SUB = "SparkContextDriver.EndedJob";
  private static final String STARTING_JOB_QUEUE_SUB = "SparkContextDriver.StartingJob";
  private static final String CTX_READY = "SparkContextDriver.ContextReady";
  private static final String STRT_CTV_INIT = "SparkContextDriver.StartingContextInit";
  private static final String WITH_SPARK_CTXT_REUSE = "SparkContextDriver.DriverWithSparkContextReuse";
  private static final String WITHOUT_SPARK_CTXT_REUSE = "SparkContextDriver.DriverWithoutSparkContextReuse";
  private static final String INIT_UGI = "SparkContextDriver.InitializingUserGroupInformation";
  private static final String SEND_FIRST_REQ = "SparkContextDriver.SendingFirstRequestToServer";
  private static final String SHUTDOWN_CTX_DRV = "SparkContextDriver.ShuttingDownContextDriver";
  private static final String SHUTDOWN_CTX_DRV_COMPLETE = "SparkContextDriver.ShuttingDownContextDriverComplete";
  private static final String RUNNING_FLAG_FALSE = "SparkContextDriver.RunningFlagSetToFalse";
  private static final String CLOSING_CLIENT_ENDPOINT = "SparkContextDriver.ClosingSparkContextClientEndpoint";
  private static final String CLOSING_CLIENT_ENDPOINT_COMPLETE = "SparkContextDriver.ClosingSparkContextClientEndpointComplete";
  private static final String SHUTDOWN_ENGINE = "SparkContextDriver.ShuttingDownEngine";
  private static final String SHUTDOWN_ENGINE_COMPLETE = "SparkContextDriver.ShuttingDownEngineComplete";
  private static final String CANCEL_IDLE_TIMER = "SparkContextDriver.CancellingIdleTimer";
  private static final String CANCEL_SESSION_MONITOR = "SparkContextDriver.CancellingSessionMonitor";
  private static final String SHUTDOWN_DUE_TO_EXCEPTION = "SparkContextDriver.ShuttingDownDueToException";
  private static final String SHUTDOWN_PREV_COMPLETE_CAPTURED_EXCEPTION  = "SparkContextDriver.ShutdownPreviouslyCompleteException";
  private static final String SPARK_SESSION_STOPPING = "SparkContextDriver.SparkSessionStopping";
  private static final String SPARK_SESSION_STOPPING_COMPLETE = "SparkContextDriver.SparkSessionStoppingComplete";
  private static final String SPARK_SESSION_STOPPING_NULL = "SparkContextDriver.SparkSessionStoppingNull";
  private static final String DRIVER_WAITING_SHUTDOWN = "SparkContextDriver.DriverWaitingForShutdown";
  private static final String DRIVER_WAITING_SHUTDOWN_RECEIVED = "SparkContextDriver.DriverWaitingForShutdownReceived";
  private static final String STARTING_IDLE_MONITOR = "SparkContextDriver.StartingIdleMonitor";
  private static final String SHUTDOWN_EXCEPTION_MSG = "SparkContextDriver.ShutdownExceptionMessage";
  private static final String SHUTDOWN_PREV_COMPLETE_CAPTURED_MSG = "SparkContextDriver.ShutdownPreviouslyCompleteMessage";
  private static final String SHUTDOWN_NORMAL = "SparkContextDriver.ShuttingDownNormal";
  private static final String SHUTDOWN_DUE_TO_EXCEPTION_MSG = "SparkContextDriver.ShuttingDownDueToExceptionMsg";
  private static final String CREATING_SPARK_SESSION = "SparkContextDriver.CreatingSparkSession";
  
  private final SparkWebSocketMain.ArgHandler argHandler;
  private final Map<String, RequestHandler> activeJobs;
  private final CountDownLatch shutdownLock;
  private final CountDownLatch firstRequestReceive;
  private Principal principal;
  private Supplier<Engine> engineSupplier = null;
  private boolean contextReady = false;
  private boolean reuseDriverSession = false;
  private SparkSession sparkSession = null;
  /**
   * False when a Spark session was running before this driver asked for one: on Databricks the runtime creates it
   * before the job's main class runs, and stopping it ends the job run ("Spark became unavailable").
   */
  private boolean ownsSparkSession = true;
  private String userId = null;
  //request's queue
  private volatile boolean running = false;
  private SparkContextClientEndpoint sparkContextClientEndpoint = null;
  private CountDownLatch activeJobsLock = null;
  private Timer idleTimer = null;
  private Timer sessionMonitor = null;


  SparkContextDriver( SparkWebSocketMain.ArgHandler args ) {
    this.argHandler = args;
    this.shutdownLock = new CountDownLatch( 1 );
    this.firstRequestReceive = new CountDownLatch( 1 );
    activeJobs = new ConcurrentHashMap<>();
  }

  @SuppressWarnings( { "squid:S00112", "squid:S2139" } )  // Runtime exception is required to get back to PDI console
  private UserGroupInformation initUserGroupInformation() {
    LOG.atInfo().log( BaseMessages.getString( PKG, INIT_UGI ) );
    try {
      return UserGroupInformationHelper.getUserGroupInformation(
        getProxyingUser(), getProxyKeyTab(),
        getActingPrincipal(),
        isDisableProxyUser() );
    } catch ( IOException e ) {
      LOG.atError().log( BaseMessages.getString( PKG, ERROR_LOG ), e );
      throw new RuntimeException( e );
    }
  }

  @SuppressWarnings( { "squid:S2142", "squid:S00112", "squid:S2139" } )
  // We have to handle the interrupt exception in this manner to notify PDI
  private void initEngineContext( UserGroupInformation ugi ) {
    try {
      ugi.doAs( (PrivilegedExceptionAction<Void>) () -> {
        LOG.atInfo().log( BaseMessages.getString( PKG, STRT_CTV_INIT ) );
        long ti = System.nanoTime();
        engineSupplier = EngineLoader::load;
        engineSupplier.get();

        LOG.atInfo().log( BaseMessages.getString( PKG, CREATING_SPARK_SESSION ) );
        ownsSparkSession = !sparkSessionRunning();
        sparkSession = SparkSession.builder().getOrCreate();

        LOG.atInfo().log( BaseMessages.getString( PKG, CTX_READY, System.nanoTime() - ti ) );
        contextReady = true;
        return null;
      } );
    } catch ( IOException | InterruptedException e ) {
      LOG.atError().log( BaseMessages.getString( PKG, ERROR_LOG ), e );
      throw new RuntimeException( e );
    }
  }

  private void submitJobQueue() {
    LOG.atInfo().log( BaseMessages.getString( PKG, STARTING_JOB_QUEUE_SUB ) );
    //let's submit requests that arrive during the context initialization
    sparkContextClientEndpoint.submitRequestInQueue();
    LOG.atInfo().log( BaseMessages.getString( PKG, ENDED_JOB_QUEUE_SUB ) );
  }

  @SuppressWarnings( { "squid:S00112", "squid:S2139" } )  // Runtime exception is required to get back to PDI console
  private void sendFirstRequestToServer() {
    LOG.atInfo().log( BaseMessages.getString( PKG, SEND_FIRST_REQ ) );
    //first requestUUID trigger
    try {
      sparkContextClientEndpoint.sendMessage( new ExecutionFetchRequest( argHandler.requestId ) );
    } catch ( Exception e ) {
      LOG.atError().log( BaseMessages.getString( PKG, ERROR_LOG ), e );
      throw new RuntimeException( e );
    }
  }

  /**
   * Shutdown SparkContextDriver normally
   */
  private void shutdownNormal() {
    LOG.atInfo().log( BaseMessages.getString( PKG, SHUTDOWN_NORMAL ) );
    shutdown( null );
  }

  /**
   * Shutdown SparkContextDriver due to exception
   *
   * @param throwable The exception that caused the shutdown
   */
  private void shutdownThenThrowException( Throwable throwable ) {
    LOG.atError().log( BaseMessages.getString( PKG, SHUTDOWN_DUE_TO_EXCEPTION_MSG, throwable ) );
    shutdown( throwable );
  }

  /**
   * Shutdown SparkContextDriver
   *
   * @param throwable The exception that caused the shutdown, null if normal shutdown
   */
  private synchronized void shutdown( Throwable throwable ) {
    LOG.atInfo().log( BaseMessages.getString( PKG, SHUTDOWN_CTX_DRV ) );
    if ( !running ) {
      // highly unlikely scenario as shutdown is triggered by the driver itself,
      // but let's be defensive and log if it happens
      LOG.atError().log( BaseMessages.getString( PKG, SHUTDOWN_PREV_COMPLETE_CAPTURED_EXCEPTION ) );
      throw new SparkShutdownException(
        BaseMessages.getString( PKG, SHUTDOWN_PREV_COMPLETE_CAPTURED_MSG,
          throwable != null ? throwable.getMessage() : null ),
        throwable );
    }
    LOG.atDebug().log( BaseMessages.getString( PKG, RUNNING_FLAG_FALSE ) );
    running = false;

    //close websocket session
    try {
      if ( sparkContextClientEndpoint != null ) {
        LOG.atDebug().log( BaseMessages.getString( PKG, CLOSING_CLIENT_ENDPOINT ) );
        sparkContextClientEndpoint.close( BaseMessages.getString( PKG, DRV_FINALIZED ) );
        LOG.atDebug().log( BaseMessages.getString( PKG, CLOSING_CLIENT_ENDPOINT_COMPLETE ) );
      }
    } catch ( Exception e ) {
      //ignore
      LOG.atError().log( BaseMessages.getString( PKG, ERROR_LOG ), e );
    }
    //close executionContext
    if ( engineSupplier != null ) {
      LOG.atDebug().log( BaseMessages.getString( PKG, SHUTDOWN_ENGINE ) );
      engineSupplier.get().shutdown();
      LOG.atDebug().log( BaseMessages.getString( PKG, SHUTDOWN_ENGINE_COMPLETE ) );
    }

    //close idle monitor
    if ( idleTimer != null ) {
      LOG.atDebug().log( BaseMessages.getString( PKG, CANCEL_IDLE_TIMER ) );
      idleTimer.cancel();
    }
    //close session monitor
    if ( sessionMonitor != null ) {
      LOG.atDebug().log( BaseMessages.getString( PKG, CANCEL_SESSION_MONITOR ) );
      sessionMonitor.cancel();
    }

    try {
      LOG.atDebug().log( BaseMessages.getString( PKG, CLS_KETTLE_SPARK_SESS ) );
      KettleEnvironment.shutdown();
      LOG.atDebug().log( BaseMessages.getString( PKG, CLS_KETTLE_SPARK_SESS_COMPLETE ) );
    } catch ( Exception e ) {
      LOG.atWarn().log( BaseMessages.getString( PKG, FLD_CLS_KETTLE_ENV ), e );
    }

    // the engine leaves the Spark context running (it does not own it); stop it here, on both paths, if ours
    stopSparkSession();

    if ( throwable != null ) {
      LOG.atError().log( BaseMessages.getString( PKG, SHUTDOWN_DUE_TO_EXCEPTION ) );
      throw new SparkShutdownException(
        BaseMessages.getString( PKG, SHUTDOWN_EXCEPTION_MSG, throwable.getMessage() ),
        throwable );
    }

    LOG.atInfo().log( BaseMessages.getString( PKG, SHUTDOWN_CTX_DRV_COMPLETE ) );
  }

  /** @return true when a Spark session is already running in this JVM (Databricks creates one for the job) */
  static boolean sparkSessionRunning() {
    return SparkSession.getDefaultSession().isDefined() || SparkSession.getActiveSession().isDefined();
  }

  /** Stops the Spark session if this driver created it; the runtime's own session stays running. */
  void stopSparkSession() {
    if ( sparkSession == null ) {
      LOG.atWarn().log( BaseMessages.getString( PKG, SPARK_SESSION_STOPPING_NULL ) );
    } else if ( ownsSparkSession ) {
      LOG.atInfo().log( BaseMessages.getString( PKG, SPARK_SESSION_STOPPING ) );
      sparkSession.stop();
      LOG.atInfo().log( BaseMessages.getString( PKG, SPARK_SESSION_STOPPING_COMPLETE ) );
    } else {
      LOG.atInfo().log( "Leaving the Spark session running: it was running before this driver (the runtime's)" );
    }
  }

  // for tests
  void useSparkSession( SparkSession session, boolean owned ) {
    this.sparkSession = session;
    this.ownsSparkSession = owned;
  }

  protected Engine getEngine() {
    return engineSupplier.get();
  }

  @SuppressWarnings( "squid:S3358" ) // Do not want to incur testing costs with changing the ternary operator on 242
  void run() {
    running = true;
    try {
      // start Websocket
      LOG.atInfo().log( BaseMessages.getString( PKG, WBSCK_DRV_CLT_STARTED ) );
      sparkContextClientEndpoint = new SparkContextClientEndpoint( this.argHandler, this );
      // send First RequestHandler to the daemon server so we can we receive the request data
      sendFirstRequestToServer();
      LOG.atInfo().log( BaseMessages.getString( PKG, WBSCK_DRV_CLT_ENDED ) );

      // we need the Principal to start the Engine and the SparkContext
      if ( !firstRequestReceive.await( argHandler.driverFirstRequestTimeout, TimeUnit.MILLISECONDS ) ) {
        // if no first request we must shut down
        throw new IllegalStateException( BaseMessages.getString( PKG, NO_FIRST_REQ_TIMEOUT ) );
      }
      LOG.atInfo().log( BaseMessages.getString( PKG, reuseDriverSession ? WITH_SPARK_CTXT_REUSE : WITHOUT_SPARK_CTXT_REUSE ) );

      //Let's init the User Group Information once and reuse
      UserGroupInformation ugi = initUserGroupInformation();
      sparkContextClientEndpoint.setUserGroupInformation( ugi );

      // init Kettle & SparkContext
      initEngineContext( ugi );

      // let's submit requests that arrive during context init
      submitJobQueue();

      //Let's start session monitor
      startSessionMonitor();

      //Idle Monitor and MaxDriverLivingSession Monitor only makes sense when reusing Spark Context
      boolean driverLivingTimeExpired = false;
      if ( reuseDriverSession ) {
        //Let's start idle time monitor
        startIdleMonitor();
        // now lets wait until shutdown happens or Max Driver LivingTime expires
        driverLivingTimeExpired = !shutdownLock.await( argHandler.maxDriverLivingTime, TimeUnit.MILLISECONDS );
      } else {
        // now lets wait until shutdown happens
        LOG.atInfo().log( BaseMessages.getString( PKG, DRIVER_WAITING_SHUTDOWN ) );
        shutdownLock.await();
        LOG.atInfo().log( BaseMessages.getString( PKG, DRIVER_WAITING_SHUTDOWN_RECEIVED ) );
      }

      if ( driverLivingTimeExpired ) {
        LOG.atWarn().log( BaseMessages.getString( PKG, DRV_IDLE_TOUT_EXP, argHandler.maxDriverLivingTime ) );
      }
      //sending message to Daemon Server to close Session
      sparkContextClientEndpoint.sendDriverSessionClosed( userId,
        !reuseDriverSession ? BaseMessages.getString( PKG, DRV_SESS_NOT_REUSED )
          : ( driverLivingTimeExpired ? BaseMessages.getString( PKG, DRV_LIV_TOUT_EXP )
          : BaseMessages.getString( PKG, DRV_IDLE_TOUT_EXPIRED ) ) );

      if ( activeJobs.size() > 0 ) {
        LOG.atWarn().log( BaseMessages.getString( PKG, WAIT_ACTV_JOBS_FINSH ) );
        activeJobsLock = new CountDownLatch( 1 );
        activeJobsLock.await();
      }
    } catch ( Exception e ) {
      LOG.atError().log( BaseMessages.getString( PKG, ERROR_LOG ), e );
      shutdownThenThrowException( e );
    }
    shutdownNormal();
  }

  private void startIdleMonitor() {
    LOG.atInfo().log( BaseMessages.getString( PKG, STARTING_IDLE_MONITOR, argHandler.maxDriverIdleTime ) );
    if ( activeJobs.size() == 0 ) {
      idleTimer = new Timer();
      idleTimer.schedule( new TimerTask() {
        @Override public void run() {
          LOG.atWarn().log( BaseMessages.getString( PKG, DRV_IDLE_TOUT_EXP, argHandler.maxDriverIdleTime ) );
          shutdownLock.countDown();
        }
      }, argHandler.maxDriverIdleTime );
    }
  }

  private void startSessionMonitor() {
    sessionMonitor = new Timer();
    sessionMonitor.schedule( new TimerTask() {
      @Override public void run() {
        LOG.atTrace().log( BaseMessages.getString( PKG, DRV_SESS_MONITOR_INTRVL_CHECK,
          argHandler.driverSessionMonitorTimeInterval ) );
        try {
          sparkContextClientEndpoint.sessionValid();
        } catch ( RuntimeException e ) {
          shutdownThenThrowException( e );
        }
      }
    }, 0, argHandler.driverSessionMonitorTimeInterval );
  }

  public void newExecuteRequest( RequestHandler requestMsg ) {
    activeJobs.put( requestMsg.getRequestId(), requestMsg );
    //let's cancel the idle monitor only after being initiated
    if ( idleTimer != null ) {
      idleTimer.cancel();
    }
  }

  public void finishedExecutingRequest( String requestId ) {
    activeJobs.remove( requestId );
    if ( activeJobs.size() <= 0 ) {
      startIdleMonitor();
      if ( activeJobsLock != null ) {
        activeJobsLock.countDown();
      }
    }
  }

  public void unlockShutDown() {
    shutdownLock.countDown();
  }

  public void setDriverProperties( Principal principal, boolean reuseDriverSession ) {
    this.principal = principal;
    this.reuseDriverSession = reuseDriverSession;
  }

  public void firstRequestReceived() {
    this.firstRequestReceive.countDown();
  }

  public void setUserId( String userId ) {
    if ( this.userId == null ) {
      this.userId = userId;
    }
  }

  public boolean isContextReady() {
    return contextReady;
  }

  public String getProxyingUser() {
    return argHandler.proxyingUser;
  }

  public String getProxyKeyTab() {
    return argHandler.proxyKeytab;
  }

  public String getDaemonURL() {
    return argHandler.daemonURL;
  }

  public String getDriverSecurityKeyTab() {
    return argHandler.driverSecurityKeytab;
  }

  public boolean isDisableProxyUser() {
    return argHandler.disableProxyUser;
  }

  public String getDriverSecurityPrincipal() {
    return argHandler.driverSecurityPrincipal;
  }

  public int getMaxRequestThread() {
    return argHandler.maxRequestThreads > 0 ? argHandler.maxRequestThreads : 0;
  }

  public RequestHandler getRequestHandler( String requestId ) {
    return activeJobs.get( requestId );
  }

  public Principal getActingPrincipal() {
    return principal;
  }

  public boolean isReuseDriverSession() {
    return reuseDriverSession;
  }
}
