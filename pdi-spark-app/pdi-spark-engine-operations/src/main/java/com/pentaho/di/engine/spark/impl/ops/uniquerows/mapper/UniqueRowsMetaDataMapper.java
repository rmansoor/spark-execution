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
import org.pentaho.di.trans.steps.uniquerows.UniqueRowsMeta;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Data Mapper that maps data from the incoming Pentaho MetaData objects into simplified AEL model classes.
 * <p>
 * Created by Joe Rice 2/22/2018
 */
public class UniqueRowsMetaDataMapper {

  private UniqueRowsMetaDataMapper() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Builds a new UniqueRowsAelMeta object from the information in the incomming UniqueRowsMeta, inRowMeta, and
   * outRowMeta objects
   *
   * @param uniqueRowsMeta - the meta object for the Unique Rows Step set by PDI and transferred over the wire to AEL
   * @param inRowMeta      - Metadata about the incoming rows
   * @param outRowMeta     - Metadata about the outgoing rows
   * @return new UniqueRowsAelMeta that contains the step configuration information and field metadata.
   */
  public static UniqueRowsAelMeta fromPdiToAelUniqueRowsMeta( UniqueRowsMeta uniqueRowsMeta,
                                                              RowMetaInterface inRowMeta,
                                                              RowMetaInterface outRowMeta ) {

    UniqueRowsAelMeta uniqueRowsAelMeta = new UniqueRowsAelMeta();

    uniqueRowsAelMeta.setStepName( uniqueRowsMeta.getParentStepMeta().getName() );
    uniqueRowsAelMeta.setAddCounterToOputut( uniqueRowsMeta.isCountRows() );
    uniqueRowsAelMeta.setCounterField( uniqueRowsMeta.getCountField() );
    uniqueRowsAelMeta.setDuplicateRowErrorDescription( uniqueRowsMeta.getErrorDescription() );
    uniqueRowsAelMeta.setRedirectDuplicateRow( uniqueRowsMeta.isRejectDuplicateRow() );

    uniqueRowsAelMeta.setCompareFields( mapCompareFields( uniqueRowsAelMeta, uniqueRowsMeta, inRowMeta, outRowMeta ) );
    uniqueRowsAelMeta.setStepErrorMeta( uniqueRowsMeta.getParentStepMeta().getStepErrorMeta() );

    return uniqueRowsAelMeta;
  }

  protected static List<UniqueRowsCompareField> mapCompareFields( UniqueRowsAelMeta uniqueRowsAelMeta,
                                                                  UniqueRowsMeta uniqueRowsMeta,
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
        Boolean compareCaseSensitive = uniqueRowsMeta.getCaseInsensitive()[ i ];

        uniqueRowsCompareField.setCompareField( mapPentahoSparkField( compareFieldName, inSchema, inRowMeta ) );
        uniqueRowsCompareField.setIgnoreCase( compareCaseSensitive );

        // if any of the compare field are set as "ignore case", set the flag on the uniqueRowsAelMeta object
        if ( compareCaseSensitive == true ) {
          uniqueRowsAelMeta.setHasIgnoreCaseFields( true );
        }
        return uniqueRowsCompareField;
      } ).collect( Collectors.toList() );
    return uniqueRowsCompareFields;
  }

  protected static PentahoSparkField mapPentahoSparkField( String fieldName,
                                                           StructType schema,
                                                           RowMetaInterface rowMeta ) {
    PentahoSparkField pentahoSparkField = new PentahoSparkField();

    DataType dataType = null;
    if ( !schema.isEmpty() ) {
      dataType = schema.fields()[ ( (Integer) schema.getFieldIndex( fieldName ).get() ) ].dataType();
    }

    Column column = functions.col( fieldName );

    Field pentahoField = StructTypeMapper.fromField( fieldName, rowMeta );

    pentahoSparkField.setFieldName( fieldName );
    pentahoSparkField.setPentahoField( pentahoField );
    pentahoSparkField.setSparkSqlColumn( column );
    pentahoSparkField.setSparkSqlDataType( dataType );

    return pentahoSparkField;
  }
}
