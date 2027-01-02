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

package com.crosswalkdata.di.engine.spark.driver;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;

/**
 * Starts the PDI driver with Kettle in its own class loader. On Databricks the driver JVM's class path is the
 * runtime's (/databricks/jars), and {@code spark.driver.extraClassPath} does not reach it. Putting Kettle's jars there
 * instead breaks the runtime itself (PDI's Jetty 12 next to its Jetty 9.4). So this main class, the only one the job
 * loads from the runtime's side, opens PDI's folders in a {@link PdiClassLoader} and runs the real main class in it.
 *
 * <p>System properties:
 * <ul>
 *   <li>{@value #FOLDERS}: the folders whose jars Kettle needs, separated by {@link File#pathSeparator}
 *       (default {@value #DEFAULT_FOLDERS});</li>
 *   <li>{@value #MAIN}: the main class to run (default {@value #DEFAULT_MAIN}).</li>
 * </ul>
 */
public final class IsolatedDriverMain {
  static final String FOLDERS = "pdi.isolated.folders";
  static final String MAIN = "pdi.isolated.main";
  /** PDI's lib/, the Spark plugin's jars and the plugin's own lib/ (HttpClient 5, spark-step-capabilities). */
  static final String DEFAULT_FOLDERS = "/databricks/pdi/data-integration/lib"
    + ":/databricks/pdi/data-integration/plugins/spark-execution-plugin"
    + ":/databricks/pdi/data-integration/plugins/spark-execution-plugin/lib";
  static final String DEFAULT_MAIN = "com.pentaho.di.engine.spark.driver.SparkWebSocketMain";

  private IsolatedDriverMain() {
  }

  public static void main( String[] args ) throws Throwable {
    String folders = System.getProperty( FOLDERS, DEFAULT_FOLDERS );
    String main = System.getProperty( MAIN, DEFAULT_MAIN );
    PdiClassLoader loader = new PdiClassLoader( jars( folders ), IsolatedDriverMain.class.getClassLoader() );
    System.err.println( "PDI driver: " + loader.getURLs().length + " jars from " + folders + ", main " + main );
    DriverLogCopier.startIfConfigured( System.getenv( DriverLogCopier.ENV ) );
    DriverDiagnostics.install();
    int shared = shareWithExecutors( loader.getURLs() );
    if ( shared > 0 ) {
      System.err.println( "PDI driver: " + shared + " jars added to the running Spark context for the executors" );
    }
    run( loader, main, args );
    System.err.println( "PDI driver: " + main + ".main returned" );
  }

  /** Runs {@code main} from {@code loader}, with the loader as the thread's context class loader (Spark uses it). */
  static void run( ClassLoader loader, String main, String[] args ) throws Throwable {
    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    thread.setContextClassLoader( loader );
    try {
      Method m = Class.forName( main, true, loader ).getMethod( "main", String[].class );
      m.invoke( null, (Object) args );
    } catch ( InvocationTargetException e ) {
      throw e.getCause();
    } finally {
      thread.setContextClassLoader( previous );
    }
  }

  /**
   * On Databricks the SparkContext exists before the job's main class runs, so its executors (on a single-node
   * cluster, threads of this JVM) load task classes through the runtime's class loader, not the PDI loader: a task
   * whose function is a Kettle class could not be deserialized. The PDI jars are added to that context, so executors
   * load Kettle classes from them, in Spark's own per-executor class loader, not the runtime's class path.
   *
   * @return how many jars were added; 0 when no Spark session is running yet (the driver creates its own)
   */
  static int shareWithExecutors( URL[] jars ) {
    scala.Option<org.apache.spark.sql.SparkSession> session = org.apache.spark.sql.SparkSession.getDefaultSession();
    if ( session.isEmpty() ) {
      session = org.apache.spark.sql.SparkSession.getActiveSession();
    }
    if ( session.isEmpty() ) {
      return 0;
    }
    org.apache.spark.SparkContext context = session.get().sparkContext();
    for ( URL jar : jars ) {
      context.addJar( jar.toString() );
    }
    return jars.length;
  }

  /** The jars of each folder, in name order; a folder that is missing or holds no jar is an error. */
  static URL[] jars( String folders ) throws IOException {
    List<URL> urls = new ArrayList<>();
    for ( String name : folders.split( File.pathSeparator ) ) {
      if ( name.isBlank() ) {
        continue;
      }
      File[] found = new File( name ).listFiles( f -> f.isFile() && f.getName().endsWith( ".jar" ) );
      if ( found == null || found.length == 0 ) {
        throw new IOException( "No PDI jars in " + name + " (set " + FOLDERS + ")" );
      }
      Arrays.sort( found );
      for ( File f : found ) {
        urls.add( f.toURI().toURL() );
      }
    }
    return urls.toArray( new URL[ 0 ] );
  }

  /**
   * Child-first for everything but the JDK and the runtime's own Spark, Scala, Hadoop, Databricks and logging (SLF4J,
   * log4j2) classes, which Kettle on Spark must share with the runtime. So PDI's own Jetty, Jackson, Guava or
   * commons-lang3 win over the runtime's versions, and the runtime keeps its own.
   */
  static final class PdiClassLoader extends URLClassLoader {
    /**
     * Logging too: Spark and the driver log through the runtime's SLF4J 2 API (PDI's lib/ has SLF4J 1.7), and two
     * log4j2 copies find each other's plugins and fail with ClassCastException.
     */
    static final List<String> SHARED = List.of( "scala.", "org.apache.spark.", "org.apache.hadoop.", "com.databricks.",
      "py4j.", "org.slf4j.", "org.apache.logging.log4j." );

    static {
      registerAsParallelCapable();
    }

    private final ClassLoader platform = ClassLoader.getPlatformClassLoader();

    PdiClassLoader( URL[] urls, ClassLoader parent ) {
      super( urls, parent );
    }

    static boolean shared( String name ) {
      for ( String prefix : SHARED ) {
        if ( name.startsWith( prefix ) ) {
          return true;
        }
      }
      return false;
    }

    @Override
    protected Class<?> loadClass( String name, boolean resolve ) throws ClassNotFoundException {
      synchronized ( getClassLoadingLock( name ) ) {
        Class<?> c = findLoadedClass( name );
        if ( c == null ) {
          c = jdk( name );
        }
        if ( c == null && !shared( name ) ) {
          try {
            c = findClass( name );
          } catch ( ClassNotFoundException e ) {
            // not PDI's: the runtime's
          }
        }
        if ( c == null ) {
          c = getParent().loadClass( name );
        }
        if ( resolve ) {
          resolveClass( c );
        }
        return c;
      }
    }

    private Class<?> jdk( String name ) {
      try {
        return platform.loadClass( name );
      } catch ( ClassNotFoundException e ) {
        return null;
      }
    }

    @Override
    public URL getResource( String name ) {
      if ( shared( name.replace( '/', '.' ) ) ) {
        return super.getResource( name );
      }
      URL url = findResource( name );
      return url != null ? url : getParent().getResource( name );
    }

    @Override
    public Enumeration<URL> getResources( String name ) throws IOException {
      List<URL> all = new ArrayList<>( Collections.list( findResources( name ) ) );
      all.addAll( Collections.list( getParent().getResources( name ) ) );
      return Collections.enumeration( all );
    }
  }
}
