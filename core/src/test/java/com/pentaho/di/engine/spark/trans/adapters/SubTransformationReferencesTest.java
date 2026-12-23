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

package com.pentaho.di.engine.spark.trans.adapters;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.pentaho.di.core.KettleClientEnvironment;
import org.pentaho.di.core.Props;
import org.pentaho.di.core.fileinput.FileInputList;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.core.vfs.KettleVFS;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.junit.rules.RestorePDIEngineEnvironment;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.fileinput.text.TextFileInputMeta;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputMeta;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * Converting a transformation for the Spark engine must not open Spark-native file URIs on the client: Spark resolves
 * them on the cluster. Opening an s3a:// path through PDI VFS would create PDI's own S3 client on the client machine.
 */
public class SubTransformationReferencesTest {
  @ClassRule public static RestorePDIEngineEnvironment env = new RestorePDIEngineEnvironment();

  @BeforeClass
  public static void init() throws Exception {
    KettleClientEnvironment.init();
    PluginRegistry.addPluginType( StepPluginType.getInstance() );
    PluginRegistry.init();
    if ( !Props.isInitialized() ) {
      Props.init( 0 );
    }
  }

  @AfterClass
  public static void cleanUp() {
    KettleClientEnvironment.reset();
  }

  private static TransMeta transWithSparkNativeFiles( TextFileInputMeta input, TextFileOutputMeta output ) {
    input.setDefault();
    input.allocateFiles( 4 );
    String[] inputs = { "s3a://bucket/trips/", "abfss://c@acct.dfs.core.windows.net/trips/", "gs://bucket/trips/",
      "hdfs://namenode:8020/trips/" };
    for ( int i = 0; i < inputs.length; i++ ) {
      input.inputFiles.fileName[ i ] = inputs[ i ];
      input.inputFiles.fileMask[ i ] = ".*\\.csv";
      input.inputFiles.excludeFileMask[ i ] = "";
      input.inputFiles.fileRequired[ i ] = "Y";
      input.inputFiles.includeSubFolders[ i ] = "N";
    }
    output.setDefault();
    output.setFileName( "s3a://results/summary" );
    TransMeta meta = new TransMeta();
    meta.setFilename( "spark-native.ktr" );
    meta.addStep( new StepMeta( "TextFileInput", "Trips", input ) );
    meta.addStep( new StepMeta( "TextFileOutput", "Summary", output ) );
    return meta;
  }

  @Test
  public void fileStepsAreNotAskedForResourceDependencies() {
    TextFileInputMeta input = spy( new TextFileInputMeta() );
    TextFileOutputMeta output = spy( new TextFileOutputMeta() );
    TransMeta meta = transWithSparkNativeFiles( input, output );

    assertTrue( SubTransformationReferences.of( meta ).isEmpty() );

    verify( input, never() ).getResourceDependencies( any(), any() );
    verify( output, never() ).getResourceDependencies( any(), any() );
  }

  @Test
  public void convertingForSparkOpensNoFileThroughPdiVfs() {
    TransMeta meta = transWithSparkNativeFiles( new TextFileInputMeta(), new TextFileOutputMeta() );
    try ( MockedStatic<FileInputList> fileInputList = mockStatic( FileInputList.class, CALLS_REAL_METHODS );
          MockedStatic<KettleVFS> vfs = mockStatic( KettleVFS.class, CALLS_REAL_METHODS ) ) {
      Transformation transformation = TransMetaConverter.convert( meta );

      assertEquals( 2, transformation.getOperations().size() );
      // listing input files and getting a VFS file object are how PDI would create its own S3 client
      fileInputList.verifyNoInteractions();
      vfs.verify( () -> KettleVFS.getFileObject( any( String.class ) ), never() );
      vfs.verify( () -> KettleVFS.getFileObject( any( String.class ), any( org.pentaho.di.core.variables.VariableSpace.class ) ), never() );
      vfs.verify( () -> KettleVFS.getInstance(), never() );
    }
  }

  @Test
  @SuppressWarnings( "unchecked" )
  public void subTransformationsAreStillFound() throws Exception {
    TransMeta parent = new TransMeta( getClass().getResource( "trans-meta-converter-parent.ktr" ).getPath() );
    assertEquals( 1, SubTransformationReferences.of( parent ).size() );
    Transformation transformation = TransMetaConverter.convert( parent );
    Map<String, Transformation> subs =
      (Map<String, Transformation>) transformation.getConfig( TransMetaConverter.SUB_TRANSFORMATIONS_KEY ).get();
    assertEquals( 1, subs.size() );
  }
}
