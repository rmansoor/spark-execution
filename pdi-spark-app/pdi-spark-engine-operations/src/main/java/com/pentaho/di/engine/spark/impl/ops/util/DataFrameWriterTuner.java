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

package com.pentaho.di.engine.spark.impl.ops.util;

import org.apache.spark.sql.DataFrameWriter;
import scala.collection.immutable.Seq;
import scala.jdk.CollectionConverters;

import java.util.Arrays;
import java.util.stream.Collectors;

/**
 * Interface and default methods for implementing tuning ability on DataFrameWriter spark object.
 * <p>
 * SparkOperations implementing this interface should override implementations of getters corresponding to the
 * DataFrameWriter parameters they support (e.g., getWriterRepartitionColumns(), getWriterSortColumns(), etc),
 * then perform a call to applyWriterTuning() on the DataFrameWriter object prior to calling a save function.
 * <p>
 * For setting the parameters, the implementing SparkOperation can use the @DataFrameWriterTunable annotation and
 * mark corresponding fields with @SparkTuningSetting annotation. This will allow SparkTuningInjector class (called
 * from PluginRegistryResolver.resolve() ) set these params based on values coming from the transformation/.ktr file.
 */
public interface DataFrameWriterTuner {

  enum LogMessage {
    WRITER_REPARTITION_COLUMNS_PARAM_SET( "DataFrameWriterTuner.WriterRepartitionColumns.ParamSet" ),
    WRITER_BUCKETING_COLUMNS_PARAM_SET( "DataFrameWriterTuner.WriterBucketingColumns.ParamSet" ),
    WRITER_BUCKETING_NUMBER_PARAM_SET( "DataFrameWriterTuner.WriterBucketingNumber.ParamSet" ),
    WRITER_SORT_COLUMNS_PARAM_SET( "DataFrameWriterTuner.WriterSortColumns.ParamSet" );

    private String message;

    LogMessage( String str ) {
      this.message = str;
    }

    @Override
    public String toString() {
      return this.message;
    }
  }

  /**
   * Returns the value for tuning parameter writer.repartition.columns, if present/supported
   */
  default String getWriterRepartitionColumns() {
    return null;
  }

  /**
   * Returns the value for tuning parameter writer.bucketing.columns, if present/supported
   */
  default String getWriterBucketingColumns() {
    return null;
  }

  /**
   * Returns the value for tuning parameter writer.bucketing.number, if present/supported
   */
  default Integer getWriterBucketingNumber() {
    return null;
  }

  /**
   * Returns the value for tuning parameter writer.sort.columns, if present/supported
   */
  default String getWriterSortColumns() {
    return null;
  }

  /**
   * Logs a message using implementing class logging mechanism.
   * Default implementation is empty, classes interested in having tuning messages should implement with something like
   * Util.getOperationLogger(subscriber).basic( BaseMessages.getString(this.class, message, params) )
   *
   * @param message
   */
  default void logTuningMessage( String message, Object... params ) {
  }

  /**
   * Applies all supported tuning parameters to a DataFrameWriter object (returned by spark dataset.write() API call)
   * Since some parameters depend on others (e.g., sort depends on bucketing), this method also handles dependencies
   * and resolve conflicts.
   *
   * @param dfw input DataFrameWriter object to which tuning parameters must be applied
   * @return DataFrameWriter object after applying tuning parameters specified
   */
  default DataFrameWriter applyWriterTuning( DataFrameWriter dfw ) {
    DataFrameWriter resultDfw = dfw;

    // writer.repartition.columns - check if tuning param is present and apply it to our DataFrameWriter object
    Seq<String> partitionCols = splitTuningParamsToSeq( getWriterRepartitionColumns() );
    if ( partitionCols != null ) {
      logTuningMessage( LogMessage.WRITER_REPARTITION_COLUMNS_PARAM_SET.toString(), getWriterRepartitionColumns() );
      resultDfw = resultDfw.partitionBy( partitionCols );
    }

    // writer.bucketing.columns/number tuning params section
    Seq<String> bucketingCols = splitTuningParamsToSeq( getWriterBucketingColumns() );
    if ( getWriterBucketingNumber() != null && bucketingCols != null ) {
      resultDfw = resultDfw.bucketBy( getWriterBucketingNumber(),
        bucketingCols.apply( 0 ), bucketingCols.drop( 1 ).toSeq() );
      logTuningMessage( LogMessage.WRITER_BUCKETING_COLUMNS_PARAM_SET.toString(), getWriterBucketingColumns() );
      logTuningMessage( LogMessage.WRITER_BUCKETING_NUMBER_PARAM_SET.toString(), getWriterBucketingNumber() );

      // writer.sort.columns tuning params section - sort on spark depend on bucketing
      Seq<String> sortCols = splitTuningParamsToSeq( getWriterSortColumns() );
      if ( sortCols != null ) {
        resultDfw = resultDfw.sortBy( sortCols.apply( 0 ), sortCols.drop( 1 ).toSeq() );
        logTuningMessage( LogMessage.WRITER_SORT_COLUMNS_PARAM_SET.toString(), getWriterSortColumns() );
      }
    }

    // additional blocks for applying tuning for other parameters can be done here

    return resultDfw;
  }

  /**
   * Helper method to split/trim a String with comma-separated tuning params and return a Seq (used by Spark API)
   *
   * @param toSplit
   * @return a Seq scala object or null in case string is null
   */
  static Seq<String> splitTuningParamsToSeq( String toSplit ) {
    return toSplit == null ? null : CollectionConverters.CollectionHasAsScala(
        Arrays.asList( toSplit.split( "," ) ).stream().map( String::trim ).collect( Collectors.toList() ) )
      .asScala().toSeq();
  }

}
