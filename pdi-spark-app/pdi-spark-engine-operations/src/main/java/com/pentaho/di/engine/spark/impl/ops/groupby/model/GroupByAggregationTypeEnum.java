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

package com.pentaho.di.engine.spark.impl.ops.groupby.model;

import com.pentaho.di.engine.spark.impl.functions.sql.functions.ConcatStringUDAggregateFunction;
import com.pentaho.di.engine.spark.impl.functions.sql.functions.FirstUDAggregateFunction;
import com.pentaho.di.engine.spark.impl.functions.sql.functions.LastValueUDAggregateFunction;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Enum containing metadata for all the Aggregate Types in both the PDI "Group By" and "Memory Group By" steps.
 * <p>
 * Note this Enum holds the constant values from the existing org.pentaho.di.trans.steps.groupby.GroupByMeta Refactored
 * here fo simplify AEL code
 * <p>
 * DataMappers will be used to map from the GroupByMeta to this class.
 * <p>
 * This enum also contains quite a bit of configuration for each aggregation type.  The GroupBySparkSqlQueryBuilder uses
 * the configuration in this enum to build out the SQL generically.  So, future aggregation types can be supported just
 * by adding the new type and ocnfiguration data to this class.
 * <p>
 * Created by Joe Rice - 2/9/2018
 */
public enum GroupByAggregationTypeEnum {
  TYPE_GROUP_NONE( 0, 0, "-", "-", null, 1, null, false, false, false ),
  TYPE_GROUP_SUM( 1, 1, "SUM", "sum", null, 1, null, false, false, false ),
  TYPE_GROUP_AVERAGE( 2, 2, "AVERAGE", "avg", null, 1, null, false, false, false ),
  TYPE_GROUP_MEDIAN( 3, 3, "MEDIAN", "percentile", null, 2, "0.5", false, false, false ),
  TYPE_GROUP_PERCENTILE( 4, 4, "PERCENTILE", "percentile", null, 2, null, false, false, false ),
  TYPE_GROUP_MIN( 5, 5, "MIN", "min", null, 1, null, false, false, false ),
  TYPE_GROUP_MAX( 6, 6, "MAX", "max", null, 1, null, false, false, false ),
  TYPE_GROUP_COUNT_ALL( 7, 7, "COUNT_ALL", "count", null, 1, null, false, false, false ),
  TYPE_GROUP_CONCAT_COMMA( 8, 8, "CONCAT_COMMA", "concatenateStringValues", ConcatStringUDAggregateFunction.class, 2,
    "', '", false, false, false ),
  TYPE_GROUP_FIRST( 9, 9, "FIRST", "firstValue", FirstUDAggregateFunction.class, 2, "true", false, false, false ),
  TYPE_GROUP_LAST( 10, 10, "LAST", "lastValue", LastValueUDAggregateFunction.class, 2, "true", false, false, false ),
  TYPE_GROUP_FIRST_INCL_NULL( 11, 11, "FIRST_INCL_NULL", "firstNonNullValue", FirstUDAggregateFunction.class, 2,
    "false",
    false, false, false ),
  TYPE_GROUP_LAST_INCL_NULL( 12, 12, "LAST_INCL_NULL", "lastNonNullValue", LastValueUDAggregateFunction.class, 2,
    "false",
    false, false, false ),
  TYPE_GROUP_CUMULATIVE_SUM( 13, -1, "CUM_SUM", "sum", null, 1, null, false, true, false ),
  TYPE_GROUP_CUMULATIVE_AVERAGE( 14, -1, "CUM_AVG", "avg", null, 1, null, false, true, false ),
  TYPE_GROUP_STANDARD_DEVIATION( 15, 13, "STD_DEV", "stddev_pop", null, 1, null, false, false, false ),
  TYPE_GROUP_CONCAT_STRING( 16, 14, "CONCAT_STRING", "concatenateStringValues", ConcatStringUDAggregateFunction.class,
    2, null, false, false, false ),
  TYPE_GROUP_COUNT_DISTINCT( 17, 15, "COUNT_DISTINCT", "count", null, 1, null, true, false, false ),
  TYPE_GROUP_COUNT_ANY( 18, 16, "COUNT_ANY", "count", null, 1, null, false, false, true ),
  TYPE_GROUP_ROW_NUMBER( 19, -1, "ROW_NUMBER", "row_number", null, 0, null, false, false, false );

  private final int groupById;
  private final int memoryGroupById;
  private final String code;
  private final String sqlAggFunctionName;
  private final Class sqlAggFunctionUserDefinedClass;
  private final int sqlAggFunctionNumOfParameters;
  private final String sqlAggFunction2ndParameterValue;
  private final Boolean isSqlAggFunctionDistinct;
  private final Boolean isSqlAggFunctionCumulative;
  private final Boolean doesSqlAggOperateOnAllColumns;

  /**
   * Constructor
   *
   * @param groupById                              - the ID for the Group By Aggregate type for GroupByStep:  This value
   *                                               should be the same as the values in org.pentaho.di.trans.steps
   *                                               .groupby.GroupByMeta for each aggregate type.
   * @param memoryGroupById                        - the ID for the Group By Aggregate type for MemoryGroupByStep:  This
   *                                               value should be the same as the values in org.pentaho.di.trans
   *                                               .steps.memgroupby.MemoryGroupByMeta for each aggregate type.Q
   * @param code                                   - the code for the Group By Aggregate type.  This value should be the
   *                                               same as the values in org .pentaho.di.trans.steps.groupby.GroupByMeta
   *                                               for each aggregate type.
   * @param sqlAggFunctionName                     - the function name that will be used in the SQL query.  ex sum
   * @param sqlAggFunctionUserDefinedClass         - The User Defined Aggregate Function class associated with this
   *                                               aggregate type.  NOTE:  if this value is null, it is assumed that
   *                                               'sqlAggFunctionName' refers to a standard Spark SQL Aggregate
   *                                               function name.
   * @param sqlAggFunctionNumOfParameters          - The number of parameters the SQl aggregate function takes.  This
   *                                               value should be either 0, 1, or 2.  Ex:  0 - row_numbewr().  1 - sum(
   *                                               fieldName ) , 2 - percentile( field1, 0.3).  If num of parameters 1
   *                                               or more, the first parameter is always assumed to  be a field name.
   * @param sqlAggFunction2ndParameterDefaultValue - The value to be used in the 2nd parameter for any aggregate
   *                                               functions that take 2 parameters.  If the number of parameters > 1
   *                                               and this value is null, the user must supply a value.
   * @param isSqlAggFunctionDistinct               - Is this Aggregate Function a distinct operation?  eg
   *                                               "count(distrinct fieldName)"
   * @param isSqlAggFunctionCumulative             Is this aggregate function a cumulative operation? - This only
   *                                               applies when all rows are returned.
   * @param doesSqlAggOperateOnAllColumns          - Does this aggregate function operate on all columns.  ex
   *                                               "count(*)"
   */
  GroupByAggregationTypeEnum( int groupById,
                              int memoryGroupById,
                              String code,
                              String sqlAggFunctionName,
                              Class sqlAggFunctionUserDefinedClass,
                              int sqlAggFunctionNumOfParameters,
                              String sqlAggFunction2ndParameterDefaultValue,
                              Boolean isSqlAggFunctionDistinct,
                              Boolean isSqlAggFunctionCumulative,
                              Boolean doesSqlAggOperateOnAllColumns ) {
    this.groupById = groupById;
    this.memoryGroupById = memoryGroupById;
    this.code = code;
    this.sqlAggFunctionName = sqlAggFunctionName;
    this.sqlAggFunctionNumOfParameters = sqlAggFunctionNumOfParameters;
    this.sqlAggFunction2ndParameterValue = sqlAggFunction2ndParameterDefaultValue;
    this.doesSqlAggOperateOnAllColumns = doesSqlAggOperateOnAllColumns;
    this.isSqlAggFunctionDistinct = isSqlAggFunctionDistinct;
    this.isSqlAggFunctionCumulative = isSqlAggFunctionCumulative;
    this.sqlAggFunctionUserDefinedClass = sqlAggFunctionUserDefinedClass;
  }

  /**
   * Returns an enumeration for a given Aggregate Type Id
   *
   * @param typeGroupId - a string of the spark property name to get the enumeration for
   * @return the enumeration representing the spark property name passed in.  Returns null if there is no Enumeration
   * for the spark property name.
   */
  public static GroupByAggregationTypeEnum getGroupByAggregateTypeByGroupById( int typeGroupId ) {
    if ( typeGroupId < 0 || typeGroupId > 18 ) {
      return null;
    }

    for ( GroupByAggregationTypeEnum groupByAggType : values() ) {
      if ( groupByAggType.getGroupById() == typeGroupId ) {
        return groupByAggType;
      }
    }

    return null;
  }

  /**
   * Returns an enumeration for a given Aggregate Type Id
   *
   * @param typeGroupId - a string of the spark property name to get the enumeration for
   * @return the enumeration representing the spark property name passed in.  Returns null if there is no Enumeration
   * for the spark property name.
   */
  public static GroupByAggregationTypeEnum getGroupByAggregateTypeByMemoryGroupById( int typeGroupId ) {
    if ( typeGroupId < 0 || typeGroupId > 18 ) {
      return null;
    }

    for ( GroupByAggregationTypeEnum groupByAggType : values() ) {
      if ( groupByAggType.getMemoryGroupById() == typeGroupId ) {
        return groupByAggType;
      }
    }

    return null;
  }

  /**
   * Returns a list of all aggregate types that have custom function classes associated with it.
   *
   * @return list of all aggregate types that have a custom function.
   */
  public static List<GroupByAggregationTypeEnum> getAllAggregateTypesWithCustomUdaFunction() {
    return Arrays
      .stream( values() )
      .filter( enumValue -> enumValue.isCustomUdaFunction() )
      .collect( Collectors.toList() );
  }

  /**
   * Returns whether a particular aggregation type requires a value from the user
   *
   * @return - true if the # of parameters for this function is more than 1 and if there is no
   * sqlAggFunction2ndParameterValue value configured
   */
  public boolean isAggregateConfigValueRequired() {
    return sqlAggFunctionNumOfParameters > 1
      && ( sqlAggFunction2ndParameterValue == null || sqlAggFunction2ndParameterValue.isEmpty() );
  }

  /**
   * Conveience method for getting a value for the 2nd parameter.
   *
   * @param aggregateConfigValue - If a 2nd parameter has been pre-configured for this aggregation type, it is returned.
   *                             othrewise the value passed in is returned.
   * @return
   */
  public String getAggregateConfigValue( String aggregateConfigValue ) {
    return ( aggregateConfigValue != null && !aggregateConfigValue.isEmpty() )
      ? aggregateConfigValue : sqlAggFunction2ndParameterValue;
  }

  /**
   * Is this aggregate type a custom function?
   *
   * @return true if there is a custom functon class associated with this type.  false if there is not one (i.e. this
   * aggregate type is a standard Spark SQL Aggregate type.
   */
  public boolean isCustomUdaFunction() {
    return this.getSqlAggFunctionUserDefinedClass() != null;
  }

  public int getGroupById() {
    return groupById;
  }

  public String getCode() {
    return code;
  }

  public String getSqlAggFunctionName() {
    return sqlAggFunctionName;
  }

  public Boolean getIsSqlAggFunctionDistinct() {
    return isSqlAggFunctionDistinct;
  }

  public int getSqlAggFunctionNumOfParameters() {
    return sqlAggFunctionNumOfParameters;
  }

  public String getSqlAggFunction2ndParameterValue() {
    return sqlAggFunction2ndParameterValue;
  }

  public Boolean getDoesSqlAggOperateOnAllColumns() {
    return doesSqlAggOperateOnAllColumns;
  }

  public Class getSqlAggFunctionUserDefinedClass() {
    return sqlAggFunctionUserDefinedClass;
  }

  public Boolean isSqlAggFunctionDistinct() {
    return isSqlAggFunctionDistinct;
  }

  public Boolean isSqlAggFunctionCumulative() {
    return isSqlAggFunctionCumulative;
  }

  public int getMemoryGroupById() {
    return memoryGroupById;
  }
}
