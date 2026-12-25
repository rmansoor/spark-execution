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

package com.pentaho.di.engine.spark.capabilities;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class StepCapabilityRegistryTest {

  /** The list SparkStepsCategory.FORCE_COALESCE_STEPS held before the registry replaced it. */
  private static final List<String> LEGACY_COALESCE = List.of(
    "AccessInput", "AccessOutput", "AutoDoc", "BlockUntilStepsFinish", "BlockingStep", "ClosureGenerator",
    "ConcatFields", "CsvInput", "CubeInput", "CubeOutput", "DataGrid", "Delete", "Denormaliser", "DetectLastRow",
    "ExcelInput", "ExcelOutput", "FieldsChangeSequence", "FixedInput", "Flattener", "Flatterner", "GetFileNames",
    "GetFilesRowsCount", "GetRepositoryNames", "GetSubFolders", "GetTableNames", "HL7Input", "InsertUpdate",
    "JmsInput", "JmsOutput", "JsonInput", "JsonOutput", "LDAPInput", "LDAPOutput", "LDIFInput", "LoadFileInput",
    "MailInput", "MondrianInput", "MQInput", "MQOutput", "MQTTProducer", "OlapInput", "ParallelGzipCsvInput",
    "PentahoReportingOutput", "PropertyInput", "PropertyOutput", "PythonExecutor", "RandomCCNumberGenerator",
    "RandomValue", "RowGenerator", "RssInput", "RssOutput", "S3CSVINPUT", "S3FileOutputPlugin", "SAPINPUT", "SASInput",
    "SQLFileOutput", "SalesforceDelete", "SalesforceInput", "SalesforceInsert", "SalesforceUpsert", "Sequence",
    "ShapeFileReader", "SynchronizeAfterMerge", "SystemInfo", "TypeExitExcelWriterStep",
    "TypeExitGoogleAnalyticsInputStep", "Update", "XBaseInput", "XMLInputStream", "XMLOutput", "YamlInput", "getXMLData"
  );

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private final StepCapabilityRegistry registry = StepCapabilityRegistry.load( null );

  @Test
  public void seedKeepsEveryLegacyCoalesceStepUnsafe() {
    assertEquals( 72, LEGACY_COALESCE.size() );
    for ( String id : LEGACY_COALESCE ) {
      assertFalse( id + " must not be parallel safe", registry.isParallelSafe( id ) );
      assertFalse( id + " must not be ROW_LOCAL", registry.has( id, StepCapability.ROW_LOCAL ) );
    }
  }

  @Test
  public void unlistedStepsAreRowLocalAndSafe() {
    for ( String id : List.of( "FilterRows", "SelectValues", "TableInput", "SortRows", "SomePluginStep" ) ) {
      assertTrue( id, registry.isParallelSafe( id ) );
      assertEquals( Set.of( StepCapability.ROW_LOCAL ), registry.getCapabilities( id ) );
    }
    assertTrue( registry.isParallelSafe( null ) );
  }

  @Test
  public void lookupIgnoresCase() {
    assertFalse( registry.isParallelSafe( "csvinput" ) );
    assertTrue( registry.has( "CSVINPUT", StepCapability.INPUT ) );
    assertTrue( registry.has( "insertupdate", StepCapability.SIDE_EFFECT ) );
    assertTrue( registry.has( "sequence", StepCapability.GLOBAL_ORDER ) );
  }

  @Test
  public void nativeStepsListed() {
    assertEquals( 39, registry.getNativeSteps().size() );
    assertTrue( registry.isNative( "filterrows" ) );
    assertFalse( registry.isNative( "XMLInputStream" ) );
    assertFalse( registry.isNative( null ) );
  }

  @Test
  public void sparkOnlyStepsListed() {
    assertTrue( registry.isSparkOnly( "deltatableinput" ) );
    assertTrue( registry.isSparkOnly( "DeltaTableOutput" ) );
    assertFalse( registry.isSparkOnly( "CsvInput" ) );
    // runs on both engines: DuckDB on the Kettle engine, a native operation on Spark
    assertTrue( registry.isNative( "DuckDBParquetInput" ) );
    assertFalse( registry.isSparkOnly( "DuckDBParquetInput" ) );
    assertFalse( registry.isSparkOnly( null ) );
    // a Spark-only step must have a native operation, or no engine could run it
    registry.getSparkOnlySteps().forEach( id -> assertTrue( id, registry.isNative( id ) ) );
  }

  @Test
  public void overrideReplacesAndAddsEntries() throws Exception {
    File f = tmp.newFile( "override.txt" );
    Files.writeString( f.toPath(), "# test\nCsvInput = INPUT, KEYED  # still an input\nMyStep = SIDE_EFFECT\nSequence = ROW_LOCAL\n" );
    StepCapabilityRegistry r = StepCapabilityRegistry.load( f.toPath() );
    assertFalse( r.isParallelSafe( "CsvInput" ) ); // INPUT still unsafe
    assertTrue( r.has( "CsvInput", StepCapability.KEYED ) );
    assertFalse( r.isParallelSafe( "MyStep" ) );
    assertTrue( r.isParallelSafe( "Sequence" ) );
    assertTrue( registry.has( "Sequence", StepCapability.GLOBAL_ORDER ) ); // built-in registry unaffected
  }

  @Test( expected = IllegalArgumentException.class )
  public void unknownCapabilityInOverrideFails() throws Exception {
    File f = tmp.newFile( "bad.txt" );
    Files.writeString( f.toPath(), "MyStep = FAST\n" );
    StepCapabilityRegistry.load( f.toPath() );
  }

  @Test( expected = IllegalArgumentException.class )
  public void malformedOverrideLineFails() throws Exception {
    File f = tmp.newFile( "bad2.txt" );
    Files.writeString( f.toPath(), "MyStep\n" );
    StepCapabilityRegistry.load( f.toPath() );
  }
}
