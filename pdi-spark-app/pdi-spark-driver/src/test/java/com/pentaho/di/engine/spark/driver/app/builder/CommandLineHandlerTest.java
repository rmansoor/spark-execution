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

package com.pentaho.di.engine.spark.driver.app.builder;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * Created by rfellows on 3/30/17.
 */
public class CommandLineHandlerTest {

  @Test
  public void testParse_noArgs() {
    String[] args = new String[] {};
    CommandLineHandler clh = new CommandLineHandler( args );
    clh.formatter = spy( new HelpFormatter() );
    AppBuilderContext context = clh.parse();
    assertNull( context );
    verify( clh.formatter ).printHelp( anyString(), any( Options.class ) );
  }

  @Test
  public void testParse_pdiLocation() {
    String[] args = { "-p", "target/test-classes/data-integration" };

    CommandLineHandler clh = new CommandLineHandler( args );
    AppBuilderContext context = clh.parse();
    File expected = new File( "target/test-classes/data-integration" );
    assertEquals( expected.getPath(), context.getPdiLocation().getPath() );

    args[ 0 ] = "--pdiLocation";

    clh = new CommandLineHandler( args );
    context = clh.parse();

    assertEquals( expected.getPath(), context.getPdiLocation().getPath() );

    assertTrue( context.isValid() );

  }

  @Test
  public void testParse_outputLocation() {
    String[] args = { "-p", "target/test-classes/data-integration", "-o", "target" };

    CommandLineHandler clh = new CommandLineHandler( args );
    AppBuilderContext context = clh.parse();

    assertEquals( "target", context.getOutputLocation().getPath() );

    args[ 2 ] = "--outputLocation";

    clh = new CommandLineHandler( args );
    context = clh.parse();

    assertEquals( "target", context.getOutputLocation().getPath() );

    assertTrue( context.isValid() );
  }

  @Test
  public void testParse_excluded() {
    Set<String> exclusions = Sets.newHashSet( new String[] { "**/folderOne", "*.someFileExtension", "**/folderTwo" } );
    List<String> options = Lists.newArrayList( "-p", "target/test-classes/data-integration", "-x" );
    options.addAll( exclusions );
    CommandLineHandler clh = new CommandLineHandler( options.toArray( new String[] {} ) );
    AppBuilderContext context = clh.parse();
    Sets.SetView<String> symmetricDifference = Sets.symmetricDifference( exclusions, context.getExclusions() );

    assertEquals( AppBuilderContext.DEFAULT_GLOB_EXCLUSIONS.length + exclusions.size(),
      context.getExclusions().size() );

    // the difference between the list of exclusions and the ones passed in as options should be the size of the
    // default set of exclusions
    assertEquals( AppBuilderContext.DEFAULT_GLOB_EXCLUSIONS.length, symmetricDifference.size() );

    // Make sure they are all in there
    for ( String exclusion : exclusions ) {
      assertTrue( context.getExclusions().contains( exclusion ) );
    }

    assertTrue( context.isValid() );
  }

  @Test
  public void testParse_pluginExcluded() {
    Set<String> pluginExclusions = Sets.newHashSet( new String[] { "my-plugin", "your-plugin" } );
    List<String> options = Lists.newArrayList( "-p", "target/test-classes/data-integration", "--exclude-plugins" );
    options.addAll( pluginExclusions );
    CommandLineHandler clh = new CommandLineHandler( options.toArray( new String[] {} ) );
    AppBuilderContext context = clh.parse();
    Sets.SetView<String> symmetricDifference =
      Sets.symmetricDifference( pluginExclusions, context.getPluginExclusions() );

    assertEquals( AppBuilderContext.DEFAULT_PLUGIN_EXCLUSIONS.length + pluginExclusions.size(),
      context.getPluginExclusions().size() );

    // the difference between the list of exclusions and the ones passed in as options should be the size of the
    // default set of exclusions
    assertEquals( AppBuilderContext.DEFAULT_PLUGIN_EXCLUSIONS.length, symmetricDifference.size() );

    // Make sure they are all in there
    for ( String exclusion : pluginExclusions ) {
      assertTrue( context.getPluginExclusions().contains( exclusion ) );
    }

    assertTrue( context.isValid() );
  }
}
