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

package com.pentaho.di.engine.spark.impl.ops.groupby.mapper;

import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.api.PentahoSparkField;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAelMeta;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAggregateField;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAggregationTypeEnum;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.trans.steps.groupby.GroupByMeta;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Data Mapper that maps data from the incoming Pentaho MetaData objects into simplified AEL model classes.
 * <p>
 * Created by Joe Rice 2/9/2018
 */
public class GroupByMetaDataMapper {

  private GroupByMetaDataMapper() {
    // Private constructor prevents instantiation of utility classes
  }

  /**
   * Builds a new GroupByAelMeta object from the information in the incomming groupByMeta, inRowMeta, and outRowMeta
   * objects
   *
   * @param groupByMeta - the meta object for the Group By Step set by PDI and transferred over the wire to AEL
   * @param inRowMeta   - Metadata about the incoming rows
   * @param outRowMeta  - Metadata about the outgoing rows
   * @return new GroupByAelMeta that contains the step configuration information and field metadata.
   */
  public static GroupByAelMeta fromPdiToAelGroupByMeta( GroupByMeta groupByMeta,
                                                        RowMetaInterface inRowMeta,
                                                        RowMetaInterface outRowMeta ) {
    GroupByAelMeta groupByAelMeta = new GroupByAelMeta();

    // Set the non field info
    groupByAelMeta.setStepName( groupByMeta.getParentStepMeta().getName() );
    groupByAelMeta.setShouldAddLineNumbersToEachRow( groupByMeta.isAddingLineNrInGroup() );
    groupByAelMeta.setLineNumbersFieldName( groupByMeta.getLineNrInGroupField() );
    groupByAelMeta.setShouldAlwaysReturnResultRow( groupByMeta.isAlwaysGivingBackOneRow() );
    groupByAelMeta.setShouldIncludeAllRows( groupByMeta.passAllRows() );

    groupByAelMeta.setGroupingFields( mapGroupingFields( groupByMeta, inRowMeta ) );
    groupByAelMeta.setAggregateFields( mapAggregateFields( groupByMeta, inRowMeta, outRowMeta ) );

    return groupByAelMeta;
  }

  protected static List<GroupByAggregateField> mapAggregateFields( GroupByMeta groupByMeta,
                                                                   RowMetaInterface inRowMeta,
                                                                   RowMetaInterface outRowMeta ) {
    List<GroupByAggregateField> aggregateFields = new ArrayList<>();

    StructType inSchema = new StructTypeMapper( inRowMeta ).schema();
    StructType outSchema = new StructTypeMapper( outRowMeta ).schema();

    // Loop through all the aggregateFieldNames and build a list of GroupByAggregateField objects for each aggregate
    // field name
    aggregateFields = IntStream
      .range( 0, groupByMeta.getAggregateField().length )
      .mapToObj( i -> {
        GroupByAggregateField aggregateField = new GroupByAggregateField();

        String aggregateFieldName = groupByMeta.getAggregateField()[ i ];
        String subjectFieldName = groupByMeta.getSubjectField()[ i ];
        String aggregateFieldConfigValue = groupByMeta.getValueField()[ i ];
        int aggregateType = groupByMeta.getAggregateType()[ i ];

        aggregateField.setAggregateField( mapPentahoSparkField( aggregateFieldName, outSchema, outRowMeta ) );
        aggregateField.setSubjectField( mapPentahoSparkField( subjectFieldName, inSchema, inRowMeta ) );
        aggregateField.setAggregateFieldConfgValue( aggregateFieldConfigValue );
        aggregateField
          .setAggregateType( GroupByAggregationTypeEnum.getGroupByAggregateTypeByGroupById( aggregateType ) );

        aggregateField = makeTypeSpecificAggregateFieldModifications( aggregateField );

        return aggregateField;
      } ).collect( Collectors.toList() );


    // If the "Add Line Number in Group" option was selected, add it as a hardcoded aggregate field of the ROW_NUMBER
    // type
    if ( groupByMeta.passAllRows() && groupByMeta.isAddingLineNrInGroup() ) {
      GroupByAggregateField aggregateField = new GroupByAggregateField();

      String rowNumberAggregateFieldName = groupByMeta.getLineNrInGroupField();

      aggregateField
        .setAggregateField( mapPentahoSparkField( rowNumberAggregateFieldName, outSchema, outRowMeta ) );
      aggregateField.setSubjectField( null );
      aggregateField.setAggregateFieldConfgValue( null );
      aggregateField.setAggregateType( GroupByAggregationTypeEnum.TYPE_GROUP_ROW_NUMBER );

      aggregateFields.add( aggregateField );
    }

    return aggregateFields;
  }

  protected static GroupByAggregateField makeTypeSpecificAggregateFieldModifications(
    GroupByAggregateField aggregateField ) {
    // if the aggregation type is TYPE_GROUP_PERCENTILE, need to change the value.  PDI expects perentile values to
    // be between
    // 10 and 100.  Spark SQL expects to be between 0 and 1.
    if ( aggregateField.getAggregateType().equals( GroupByAggregationTypeEnum.TYPE_GROUP_PERCENTILE ) ) {
      if ( aggregateField.getAggregateFieldConfgValue() == null ) {
        return aggregateField;
      }

      double percentValue;

      try {
        percentValue = Double.valueOf( aggregateField.getAggregateFieldConfgValue() );
      } catch ( NumberFormatException e ) {
        // if value is not a number, keep it.  Let validation logic catch it upstream
        return aggregateField;
      }

      if ( percentValue > 1 ) {
        aggregateField.setAggregateFieldConfgValue( Double.toString( percentValue / 100 ) );
      }
    }

    // if the aggregation type is TYPE_GROUP_CONCAT_STRING
    if ( aggregateField.getAggregateType().equals( GroupByAggregationTypeEnum.TYPE_GROUP_CONCAT_STRING ) ) {
      if ( aggregateField.getAggregateFieldConfgValue() == null ) {
        return aggregateField;
      }

      if ( ( aggregateField.getAggregateFieldConfgValue().startsWith( "\"" )
        && aggregateField.getAggregateFieldConfgValue().endsWith( "\"" ) )
        || ( aggregateField.getAggregateFieldConfgValue().startsWith( "'" )
        && aggregateField.getAggregateFieldConfgValue().endsWith( "'" ) ) ) {
        return aggregateField;
      }

      aggregateField.setAggregateFieldConfgValue( "'" + aggregateField.getAggregateFieldConfgValue() + "'" );
    }

    return aggregateField;
  }

  protected static List<PentahoSparkField> mapGroupingFields( GroupByMeta groupByMeta, RowMetaInterface inRowMeta ) {
    List<PentahoSparkField> groupingFields = new ArrayList<>();

    String[] groupFieldNames = groupByMeta.getGroupField();

    StructType schema = new StructTypeMapper( inRowMeta ).schema();

    groupingFields = Arrays.stream( groupFieldNames )
      .map( fieldName -> {
        PentahoSparkField pentahoSparkField = mapPentahoSparkField( fieldName, schema, inRowMeta );

        return pentahoSparkField;
      } ).collect( Collectors.toList() );

    return groupingFields;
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
