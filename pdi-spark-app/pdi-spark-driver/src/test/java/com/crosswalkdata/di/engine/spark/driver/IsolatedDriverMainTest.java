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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** {@link IsolatedDriverMain} with a tiny fake runtime (the parent) and a tiny fake PDI lib folder (the jars). */
public class IsolatedDriverMainTest {
  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  /** Compiles {@code sources} (class name, body) into a fresh folder. */
  private Path compile( String... sources ) throws IOException {
    Path src = tmp.newFolder().toPath();
    Path out = tmp.newFolder().toPath();
    String[] files = new String[ sources.length / 2 + 2 ];
    files[ 0 ] = "-d";
    files[ 1 ] = out.toString();
    for ( int i = 0; i < sources.length; i += 2 ) {
      String name = sources[ i ];
      Path f = src.resolve( name.replace( '.', '/' ) + ".java" );
      Files.createDirectories( f.getParent() );
      String pkg = name.substring( 0, name.lastIndexOf( '.' ) );
      String simple = name.substring( name.lastIndexOf( '.' ) + 1 );
      Files.writeString( f, "package " + pkg + "; public class " + simple + " { " + sources[ i + 1 ] + " }" );
      files[ 2 + i / 2 ] = f.toString();
    }
    JavaCompiler javac = ToolProvider.getSystemJavaCompiler();
    assertEquals( "compiled", 0, javac.run( null, null, null, files ) );
    return out;
  }

  private static void jar( Path classes, File jar, String resource, String text ) throws IOException {
    try ( JarOutputStream out = new JarOutputStream( Files.newOutputStream( jar.toPath() ) ) ) {
      try ( var walk = Files.walk( classes ) ) {
        for ( Path p : (Iterable<Path>) walk.filter( Files::isRegularFile )::iterator ) {
          out.putNextEntry( new JarEntry( classes.relativize( p ).toString().replace( File.separatorChar, '/' ) ) );
          out.write( Files.readAllBytes( p ) );
        }
      }
      out.putNextEntry( new JarEntry( resource ) );
      out.write( text.getBytes( StandardCharsets.UTF_8 ) );
    }
  }

  private static String read( URL url ) throws IOException {
    try ( InputStream in = url.openStream() ) {
      return new String( in.readAllBytes(), StandardCharsets.UTF_8 );
    }
  }

  @Test
  public void pdisOwnClassesWinButSparkAndTheJdkComeFromTheRuntime() throws Throwable {
    Path runtime = compile(
      "demo.Which", "public static String name() { return \"runtime\"; }",
      "org.apache.spark.Shared", "public static String name() { return \"runtime\"; }" );
    Files.writeString( Files.createDirectories( runtime.resolve( "demo" ) ).resolve( "res.txt" ), "runtime" );
    Path pdi = compile(
      "demo.Which", "public static String name() { return \"pdi\"; }",
      "org.apache.spark.Shared", "public static String name() { return \"pdi\"; }",
      "demo.Main", "public static void main( String[] a ) { System.setProperty( \"isolated.test\", a[ 0 ] + \",\""
        + " + demo.Which.name() + \",\" + org.apache.spark.Shared.name() + \",\""
        + " + ( Thread.currentThread().getContextClassLoader() == Main.class.getClassLoader() ) ); }" );
    File lib = tmp.newFolder( "lib" );
    jar( pdi, new File( lib, "pdi-demo-1.0.jar" ), "demo/res.txt", "pdi" );
    Files.writeString( new File( lib, "README.txt" ).toPath(), "not a jar" );

    try ( URLClassLoader parent = new URLClassLoader( new URL[] { runtime.toUri().toURL() }, null ) ) {
      IsolatedDriverMain.PdiClassLoader loader =
        new IsolatedDriverMain.PdiClassLoader( IsolatedDriverMain.jars( lib.getPath() ), parent );
      assertEquals( "only the jar", 1, loader.getURLs().length );
      assertEquals( "PDI's copy of a class wins", lib.getPath(),
        new File( loader.loadClass( "demo.Which" ).getProtectionDomain().getCodeSource().getLocation().toURI() )
          .getParent() );
      assertEquals( "Spark's classes are the runtime's", parent,
        loader.loadClass( "org.apache.spark.Shared" ).getClassLoader() );
      assertEquals( "the JDK's are the JDK's", String.class, loader.loadClass( "java.lang.String" ) );
      assertEquals( "PDI's resource first", "pdi", read( loader.getResource( "demo/res.txt" ) ) );

      IsolatedDriverMain.run( loader, "demo.Main", new String[] { "arg" } );
      assertEquals( "main ran in the loader, with it as the context class loader", "arg,pdi,runtime,true",
        System.getProperty( "isolated.test" ) );
    } finally {
      System.clearProperty( "isolated.test" );
    }
  }

  @Test
  public void sparkScalaHadoopDatabricksAndLoggingAreShared() {
    for ( String name : new String[] { "org.apache.spark.SparkContext", "scala.Option", "org.apache.hadoop.fs.Path",
      "com.databricks.Main", "org.slf4j.Logger", "org.apache.logging.log4j.core.LoggerContext" } ) {
      assertTrue( name, IsolatedDriverMain.PdiClassLoader.shared( name ) );
    }
    for ( String name : new String[] { "org.pentaho.di.i18n.BaseMessages", "org.eclipse.jetty.http.MimeTypes",
      "com.fasterxml.jackson.databind.ObjectMapper", "org.apache.commons.lang3.StringUtils" } ) {
      assertFalse( name, IsolatedDriverMain.PdiClassLoader.shared( name ) );
    }
  }

  @Test
  public void aMissingOrEmptyFolderNamesTheFolder() throws IOException {
    File empty = tmp.newFolder( "empty" );
    for ( String folders : new String[] { empty.getPath(), empty.getPath() + "-missing" } ) {
      try {
        IsolatedDriverMain.jars( folders );
        fail( "no jars in " + folders );
      } catch ( IOException e ) {
        assertTrue( e.getMessage(), e.getMessage().contains( folders ) );
      }
    }
  }

  @Test
  public void jarsComeInNameOrderFolderByFolder() throws IOException {
    File a = tmp.newFolder( "a" );
    File b = tmp.newFolder( "b" );
    for ( String n : new String[] { "z.jar", "m.jar" } ) {
      Files.writeString( new File( a, n ).toPath(), "" );
    }
    Files.writeString( new File( b, "a.jar" ).toPath(), "" );
    URL[] urls = IsolatedDriverMain.jars( a.getPath() + File.pathSeparator + b.getPath() );
    assertEquals( 3, urls.length );
    assertTrue( urls[ 0 ].getPath().endsWith( "/a/m.jar" ) );
    assertTrue( urls[ 1 ].getPath().endsWith( "/a/z.jar" ) );
    assertTrue( urls[ 2 ].getPath().endsWith( "/b/a.jar" ) );
  }
}
