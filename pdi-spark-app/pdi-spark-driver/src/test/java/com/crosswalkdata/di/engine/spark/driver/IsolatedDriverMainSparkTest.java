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

import org.apache.spark.sql.SparkSession;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.tools.ToolProvider;
import java.io.File;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The Databricks situation (S2): the SparkContext exists before the JAR task runs, so Spark's task threads use the
 * runtime's class loader, not the PDI loader. A job whose function comes from a PDI jar then fails on the executor
 * side unless the PDI jars are added to the running context ({@link IsolatedDriverMain#shareWithExecutors}).
 */
public class IsolatedDriverMainSparkTest {
  @ClassRule
  public static TemporaryFolder tmp = new TemporaryFolder();
  private static SparkSession spark;
  private static URL[] pdiJars;

  /** A fake PDI jar: a Spark function and a job that uses it, compiled against this test's class path. */
  @BeforeClass
  public static void start() throws Exception {
    Path src = tmp.newFolder( "src" ).toPath();
    Path out = tmp.newFolder( "classes" ).toPath();
    Files.createDirectories( src.resolve( "demo" ) );
    Files.writeString( src.resolve( "demo/Twice.java" ), "package demo; public class Twice implements "
      + "org.apache.spark.api.java.function.Function<Integer, Integer> { "
      + "public Integer call( Integer i ) { return 2 * i; } }" );
    Files.writeString( src.resolve( "demo/Job.java" ), "package demo; public class Job { "
      + "public static java.util.List<Integer> run( org.apache.spark.sql.SparkSession s ) { "
      + "return new org.apache.spark.api.java.JavaSparkContext( s.sparkContext() )"
      + ".parallelize( java.util.List.of( 1, 2, 3, 4 ), 2 ).map( new Twice() ).collect(); } }" );
    assertEquals( 0, ToolProvider.getSystemJavaCompiler().run( null, null, null, "-cp",
      System.getProperty( "java.class.path" ), "-d", out.toString(), src.resolve( "demo/Twice.java" ).toString(),
      src.resolve( "demo/Job.java" ).toString() ) );
    File lib = tmp.newFolder( "lib" );
    File demoJar = new File( lib, "pdi-demo.jar" );
    try ( JarOutputStream jar = new JarOutputStream( Files.newOutputStream( demoJar.toPath() ) ) ) {
      for ( String name : List.of( "demo/Twice.class", "demo/Job.class" ) ) {
        jar.putNextEntry( new JarEntry( name ) );
        jar.write( Files.readAllBytes( out.resolve( name ) ) );
      }
    }
    pdiJars = IsolatedDriverMain.jars( lib.getPath() );
    // created before the PDI loader exists, on the application class loader: what Databricks does
    spark = SparkSession.builder().master( "local[2]" ).appName( "isolated-test" )
      .config( "spark.ui.enabled", "false" ).config( "spark.task.maxFailures", "1" ).getOrCreate();
  }

  @AfterClass
  public static void stop() {
    if ( spark != null ) {
      spark.stop();
    }
  }

  @SuppressWarnings( "unchecked" )
  private static List<Integer> runJob( ClassLoader loader ) throws Throwable {
    Thread t = Thread.currentThread();
    ClassLoader previous = t.getContextClassLoader();
    t.setContextClassLoader( loader );
    try {
      return (List<Integer>) Class.forName( "demo.Job", true, loader ).getMethod( "run", SparkSession.class )
        .invoke( null, spark );
    } catch ( java.lang.reflect.InvocationTargetException e ) {
      throw e.getCause();
    } finally {
      t.setContextClassLoader( previous );
    }
  }

  @Test
  public void aPdiFunctionRunsOnTheExecutorsOnceThePdiJarsAreShared() throws Throwable {
    IsolatedDriverMain.PdiClassLoader loader =
      new IsolatedDriverMain.PdiClassLoader( pdiJars, IsolatedDriverMainSparkTest.class.getClassLoader() );
    try {
      runJob( loader );
      fail( "without the PDI jars on the executors, the task can't load demo.Twice (the S2 stall)" );
    } catch ( org.apache.spark.SparkException e ) {
      // the executor can't resolve the PDI class: ClassNotFoundException, or this ClassCastException for the
      // function's serialized lambda
      assertTrue( e.getMessage(), e.getMessage().contains( "Lost task" ) );
    }
    assertEquals( "jars added to the running context", 1, IsolatedDriverMain.shareWithExecutors( pdiJars ) );
    assertEquals( List.of( 2, 4, 6, 8 ), runJob( loader ) );
  }
}
