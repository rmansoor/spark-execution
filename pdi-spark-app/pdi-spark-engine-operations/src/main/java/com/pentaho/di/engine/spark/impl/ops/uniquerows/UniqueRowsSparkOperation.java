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

package com.pentaho.di.engine.spark.impl.ops.uniquerows;

import com.pentaho.di.engine.spark.api.SparkOperation;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.mapper.UniqueRowsMetaDataMapper;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.model.UniqueRowsAelMeta;
import com.pentaho.di.engine.spark.spi.SparkOperationFactory;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.api.java.JavaSparkContext;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.engine.api.ExecutionContext;
import org.pentaho.di.engine.api.model.Operation;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.uniquerows.UniqueRowsMeta;
import com.pentaho.di.engine.spark.annotations.SparkOperationMapping;

/**
 * Native Spark Operation for the PDI Unique Rows Step
 * <p>
 * Created by Joe Rice - 2/22/2018
 */
@SparkOperationMapping( stepIds = { "Unique" } )
public class UniqueRowsSparkOperation extends BaseUniqueRowsSparkOperation implements SparkOperation {
  private static final long serialVersionUID = 1778585150509557393L;
  private static final LogChannelInterface LOG = new LogChannel( UniqueRowsSparkOperation.class );
  private static final Class<?> PKG = UniqueRowsSparkOperation.class;

  // Message keys for internationalization
  private static final String MSG_INITIALIZING_OPERATION = "UniqueRowsSparkOperation.InitializingOperation";
  private static final String MSG_METADATA_LOADED_SUCCESSFULLY = "UniqueRowsSparkOperation.MetadataLoadedSuccessfully";
  private static final String MSG_COUNT_ROWS = "UniqueRowsSparkOperation.CountRows";
  private static final String MSG_COUNT_FIELD = "UniqueRowsSparkOperation.CountField";
  private static final String MSG_REJECT_DUPLICATE_ROW = "UniqueRowsSparkOperation.RejectDuplicateRow";
  private static final String MSG_ERROR_DESCRIPTION = "UniqueRowsSparkOperation.ErrorDescription";
  private static final String MSG_COMPARE_FIELDS = "UniqueRowsSparkOperation.CompareFields";
  private static final String MSG_INITIALIZATION_COMPLETED = "UniqueRowsSparkOperation.InitializationCompleted";
  private static final String MSG_MAPPING_METADATA_TO_AEL = "UniqueRowsSparkOperation.MappingMetadataToAel";
  private static final String MSG_INPUT_ROW_META_FIELDS = "UniqueRowsSparkOperation.InputRowMetaFields";
  private static final String MSG_OUTPUT_ROW_META_FIELDS = "UniqueRowsSparkOperation.OutputRowMetaFields";
  private static final String MSG_MAPPING_SUCCESSFUL = "UniqueRowsSparkOperation.MappingSuccessful";
  private static final String MSG_AEL_STEP_NAME = "UniqueRowsSparkOperation.AelStepName";
  private static final String MSG_AEL_REDIRECT_DUPLICATE_ROWS = "UniqueRowsSparkOperation.AelRedirectDuplicateRows";
  private static final String MSG_AEL_COMPARE_FIELDS_COUNT = "UniqueRowsSparkOperation.AelCompareFieldsCount";

  private final UniqueRowsMeta uniqueRowsMeta;

  @SuppressWarnings( "unused" )
  private UniqueRowsSparkOperation( Operation operation,
                                    Transformation transformation,
                                    StepMeta stepMeta,
                                    JavaSparkContext sparkContext,
                                    ExecutionContext executionContext ) {
    super( operation, transformation, stepMeta, sparkContext, executionContext );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZING_OPERATION, stepMeta.getName() ) );

    uniqueRowsMeta = MetaHelper.getTypedStepMeta( stepMeta, UniqueRowsMeta.class );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_METADATA_LOADED_SUCCESSFULLY ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_COUNT_ROWS, uniqueRowsMeta.isCountRows() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_COUNT_FIELD, uniqueRowsMeta.getCountField() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_REJECT_DUPLICATE_ROW, uniqueRowsMeta.isRejectDuplicateRow() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_ERROR_DESCRIPTION, uniqueRowsMeta.getErrorDescription() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_COMPARE_FIELDS, uniqueRowsMeta.getCompareFields() != null ?
      String.join( ", ", uniqueRowsMeta.getCompareFields() ) : "none" ) );

    LOG.logDebug( BaseMessages.getString( PKG, MSG_INITIALIZATION_COMPLETED ) );
  }

  @SuppressWarnings( "unused" )
  public static SparkOperationFactory factory() {
    return new SparkOperationFactory( UniqueRowsSparkOperation::new );
  }

  @Override
  protected UniqueRowsAelMeta mapToUniqueRowsAelMeta( RowMetaInterface inRowMeta, RowMetaInterface outRowMeta ) {
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_METADATA_TO_AEL ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_INPUT_ROW_META_FIELDS, inRowMeta.size() ) );
    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_OUTPUT_ROW_META_FIELDS, outRowMeta.size() ) );

    // Build the UniqueRows Ael model from the incoming metadata
    UniqueRowsAelMeta aelMeta = UniqueRowsMetaDataMapper.fromPdiToAelUniqueRowsMeta( uniqueRowsMeta, inRowMeta, outRowMeta );

    LOG.logRowlevel( BaseMessages.getString( PKG, MSG_MAPPING_SUCCESSFUL ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_AEL_STEP_NAME, aelMeta.getStepName() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_AEL_REDIRECT_DUPLICATE_ROWS, aelMeta.isRedirectDuplicateRow() ) );
    LOG.logDebug( BaseMessages.getString( PKG, MSG_AEL_COMPARE_FIELDS_COUNT, aelMeta.getCompareFields() != null ?
      aelMeta.getCompareFields().size() : 0 ) );

    return aelMeta;
  }
}
