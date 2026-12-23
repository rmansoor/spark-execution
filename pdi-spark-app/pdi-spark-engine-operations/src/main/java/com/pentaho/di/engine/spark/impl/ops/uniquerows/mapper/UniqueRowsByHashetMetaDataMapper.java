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

package com.pentaho.di.engine.spark.impl.ops.uniquerows.mapper;

import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.api.PentahoSparkField;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.model.UniqueRowsAelMeta;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.model.UniqueRowsCompareField;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.trans.steps.uniquerowsbyhashset.UniqueRowsByHashSetMeta;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Data Mapper that maps data from the incoming Pentaho MetaData objects into simplified AEL model classes.
 * <p>
 * Created by Joe Rice 2/22/2018
 */
public class UniqueRowsByHashetMetaDataMapper {

  private UniqueRowsByHashetMetaDataMapper() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Builds a new UniqueRowsAelMeta object from the information in the incomming UniqueRowsByHashSetMeta, inRowMeta, and
   * outRowMeta objects
   *
   * @param uniqueRowsByHashSetMeta - the meta object for the Unique Rows By Hashset Step set by PDI and transferred
   *                                over the wire to AEL
   * @param inRowMeta               - Metadata about the incoming rows
   * @param outRowMeta              - Metadata about the outgoing rows
   * @return new UniqueRowsAelMeta that contains the step configuration information and field metadata.
   */
  public static UniqueRowsAelMeta fromPdiToAelUniqueRowsByHashSetRowsMeta(
    UniqueRowsByHashSetMeta uniqueRowsByHashSetMeta,
    RowMetaInterface inRowMeta,
    RowMetaInterface outRowMeta ) {

    UniqueRowsAelMeta uniqueRowsAelMeta = new UniqueRowsAelMeta();

    uniqueRowsAelMeta.setStepName( uniqueRowsByHashSetMeta.getParentStepMeta().getName() );
    uniqueRowsAelMeta.setAddCounterToOputut( false );
    uniqueRowsAelMeta.setCounterField( null );
    uniqueRowsAelMeta.setDuplicateRowErrorDescription( uniqueRowsByHashSetMeta.getErrorDescription() );
    uniqueRowsAelMeta.setRedirectDuplicateRow( uniqueRowsByHashSetMeta.isRejectDuplicateRow() );

    uniqueRowsAelMeta.setCompareFields(
      mapCompareFields( uniqueRowsAelMeta, uniqueRowsByHashSetMeta, inRowMeta, outRowMeta ) );

    return uniqueRowsAelMeta;
  }

  protected static List<UniqueRowsCompareField> mapCompareFields( UniqueRowsAelMeta uniqueRowsAelMeta,
                                                                  UniqueRowsByHashSetMeta uniqueRowsMeta,
                                                                  RowMetaInterface inRowMeta,
                                                                  RowMetaInterface outRowMeta ) {
    List<UniqueRowsCompareField> uniqueRowsCompareFields = new ArrayList<>();

    StructType inSchema = new StructTypeMapper( inRowMeta ).schema();

    // Loop through all the compare field names and build a list of UniqueRowsCompareField objects for each compare
    // field name
    uniqueRowsCompareFields = IntStream
      .range( 0, uniqueRowsMeta.getCompareFields().length )
      .mapToObj( i -> {
        UniqueRowsCompareField uniqueRowsCompareField = new UniqueRowsCompareField();

        String compareFieldName = uniqueRowsMeta.getCompareFields()[ i ];

        uniqueRowsCompareField.setCompareField( mapPentahoSparkField( compareFieldName, inSchema, inRowMeta ) );
        uniqueRowsCompareField.setIgnoreCase( false );

        uniqueRowsAelMeta.setHasIgnoreCaseFields( false );

        return uniqueRowsCompareField;
      } ).collect( Collectors.toList() );
    return uniqueRowsCompareFields;
  }

  protected static PentahoSparkField mapPentahoSparkField( String fieldName,
                                                           StructType schema,
                                                           RowMetaInterface rowMeta ) {
    PentahoSparkField pentahoSparkField = new PentahoSparkField();

    DataType dataType = schema.fields()[ ( (Integer) schema.getFieldIndex( fieldName ).get() ) ].dataType();

    Column column = functions.col( fieldName );

    Field pentahoField = StructTypeMapper.fromField( fieldName, rowMeta );

    pentahoSparkField.setFieldName( fieldName );
    pentahoSparkField.setPentahoField( pentahoField );
    pentahoSparkField.setSparkSqlColumn( column );
    pentahoSparkField.setSparkSqlDataType( dataType );

    return pentahoSparkField;
  }
}
