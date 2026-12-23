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

import java.util.List;

public class SparkStepsCategory {

  private SparkStepsCategory() { }

  /**
   * List of step names that require forced coalescing during Spark execution.
   * These steps are joined into a single pipe-separated string and passed to the PluginRegistryResolver.
   * Coalescing ensures that these steps are executed with a single partition in Spark for correct behavior.
   */
  public static final List<String> FORCE_COALESCE_STEPS = List.of(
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

  /**
   * List of step names that have Spark Native Operations available
   * These steps work independently and are supported by Spark.
   */
  public static final List<String> SPARK_AWARE_STEPS = List.of(
    "Abort", "AvroInputNew", "AvroOutput", "Dummy", "FilterRows", "GroupBy", "HadoopFileInputPlugin",
    "HadoopFileOutputPlugin", "JavaFilter", "JoinRows", "KafkaConsumerInput", "KinesisConsumer", "MQTTConsumer",
    "Mapping", "MappingInput", "MappingOutput", "MemoryGroupBy", "MergeJoin", "MergeRows", "MetaInject", "OrcInput",
    "OrcOutput", "ParquetInput", "ParquetOutput", "RecordsFromStream", "RowsFromResult", "RowsToResult",
    "SimpleMapping", "SortRows", "StreamLookup", "SwitchCase", "TableInput", "TableOutput", "TextFileInput",
    "TextFileOutput", "TransExecutor", "Unique", "UniqueRowsByHashSet", "WriteToLog"
  );

  /**
   * Checks if the given step is safe to run in parallel in Spark.
   *
   * @param stepId the step name to check
   * @return {@code true} if the step does not require forced coalescing and is parallel safe, {@code false} otherwise
   */
  public static boolean isParallelSafe( String stepId ) {
    return FORCE_COALESCE_STEPS.stream().noneMatch( s -> s.equalsIgnoreCase( stepId ) );
  }

  /**
   * Checks if the given step is supported by Spark native operations.
   *
   * @param stepId the step name to check
   * @return {@code true} if the step is Spark aware, {@code false} otherwise
   */
  public static boolean isSparkAware( String stepId ) {
    return SPARK_AWARE_STEPS.stream().anyMatch( s -> s.equalsIgnoreCase( stepId ) );
  }
}
