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

import org.apache.commons.collections.CollectionUtils;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.i18n.BaseMessages;

import java.util.Arrays;
import java.util.Collection;

public class FieldUtil {
  private static final LogChannelInterface LOG = new LogChannel( FieldUtil.class );
  private static final Class<?> PKG = FieldUtil.class;

  // Message keys for internationalization
  private static final String MSG_REMOVING_UNUSED_FIELDS = "FieldUtil.RemovingUnusedFields";
  private static final String MSG_USED_FIELDS_COUNT = "FieldUtil.UsedFieldsCount";
  private static final String MSG_DATASET_TOTAL_FIELDS = "FieldUtil.DatasetTotalFields";
  private static final String MSG_DATASET_FIELDS = "FieldUtil.DatasetFields";
  private static final String MSG_USED_FIELDS = "FieldUtil.UsedFields";
  private static final String MSG_IDENTIFIED_UNUSED_FIELDS = "FieldUtil.IdentifiedUnusedFields";
  private static final String MSG_UNUSED_FIELDS_TO_BE_REMOVED = "FieldUtil.UnusedFieldsToBeRemoved";
  private static final String MSG_NO_USED_FIELDS_SPECIFIED = "FieldUtil.NoUsedFieldsSpecified";
  private static final String MSG_NO_MATCHING_FIELDS = "FieldUtil.NoMatchingFields";
  private static final String MSG_DROPPING_UNUSED_FIELDS = "FieldUtil.DroppingUnusedFields";
  private static final String MSG_OUTPUT_DATASET_FIELDS = "FieldUtil.OutputDatasetFields";
  private static final String MSG_FIELD_REMOVAL_COMPLETED = "FieldUtil.FieldRemovalCompleted";

  private FieldUtil() {
    throw new IllegalStateException( "Utility class" );
  }

  public static Dataset<Row> removeUnusedFields( Dataset<Row> ds, String[] usedFieldNames ) {
    LOG.logDebug( BaseMessages.getString( PKG, MSG_REMOVING_UNUSED_FIELDS ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_USED_FIELDS_COUNT, usedFieldNames.length ) );

    Dataset<Row> outputDataset;
    String[] datasetFields = ds.schema().fieldNames();
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DATASET_TOTAL_FIELDS, datasetFields.length ) );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_DATASET_FIELDS, String.join( ", ", datasetFields ) ) );
    if ( usedFieldNames.length > 0 ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_USED_FIELDS, String.join( ", ", usedFieldNames ) ) );
    }

    //get unused fields
    Collection<String> unusedFields = CollectionUtils.subtract( Arrays.asList( datasetFields ),
      Arrays.asList( usedFieldNames ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_IDENTIFIED_UNUSED_FIELDS, unusedFields.size() ) );

    if ( !unusedFields.isEmpty() ) {
      LOG.logRowlevel( BaseMessages.getString( PKG, MSG_UNUSED_FIELDS_TO_BE_REMOVED, String.join( ", ", unusedFields ) ) );
    }

    //If the field dialog is blank or if none of the fields match the dataset columns
    if ( usedFieldNames.length == 0 || unusedFields.containsAll( Arrays.asList( datasetFields ) ) ) {
      if ( usedFieldNames.length == 0 ) {
        LOG.logDebug( BaseMessages.getString( PKG, MSG_NO_USED_FIELDS_SPECIFIED ) );
      } else {
        LOG.logDebug( BaseMessages.getString( PKG, MSG_NO_MATCHING_FIELDS ) );
      }
      return ds;
    }

    LOG.logDebug( BaseMessages.getString( PKG, MSG_DROPPING_UNUSED_FIELDS, unusedFields.size() ) );
    outputDataset = ds.drop( unusedFields.toArray( new String[ unusedFields.size() ] ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_DATASET_FIELDS, outputDataset.schema().fieldNames().length ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_FIELD_REMOVAL_COMPLETED ) );

    return outputDataset;
  }
}
