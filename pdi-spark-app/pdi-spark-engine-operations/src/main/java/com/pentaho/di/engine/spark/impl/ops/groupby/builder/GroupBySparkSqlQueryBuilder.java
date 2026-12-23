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

package com.pentaho.di.engine.spark.impl.ops.groupby.builder;

import com.pentaho.di.engine.spark.api.PentahoSparkField;
import com.pentaho.di.engine.spark.impl.exception.SparkOperationException;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAelMeta;
import com.pentaho.di.engine.spark.impl.ops.groupby.model.GroupByAggregateField;
import org.pentaho.di.i18n.BaseMessages;

import java.util.List;

/**
 * Builds a Spark SQL Query string for the GroupBy Spark Native Operation.
 * <p>
 * The SQL String returned from this class supports all 17 Group By aggregate types in the Group By step
 * <p>
 * NOTE: This implementation is very specific to the AEL GroupBy Step.  It uses the simplest implementation that meets
 * the requirements.  It is NOT a general-purpose SQL Builder.
 * <p>
 * If future requirements warrant, this class can be refactoed into a generic builder that handler multiple use casesr
 * (find re-use, don't creae it :-)).
 * <p>
 * Created by Joe Rice 2/9/2018
 */
public class GroupBySparkSqlQueryBuilder {
  protected static final String TABLE_ALIAS = "A";
  protected static final String FORMATTING_LEADING_SPACES_SQL_FIELD = "       ";
  protected static final String FORMATTING_LEADING_SPACES_SQL_CLAUSE = "";
  protected static final String TEXT_FIELD_SEPARATOR = ", ";
  protected static final String TEXT_TABLE_ALIAS_SEPARATOR = ".";
  protected static final String TEXT_NEWLINE_CHAR = "\n";
  protected static final String TEXT_OPEN_PAREN = "(";
  protected static final String TEXT_CLOSE_PAREN = ")";
  protected static final String SQL_CLAUSE_SELECT = "SELECT";
  protected static final String SQL_CLAUSE_FROM = "FROM";
  protected static final String SQL_CLAUSE_GROUP_BY = "GROUP BY";
  protected static final String SQL_CLAUSE_ORDER_BY = "ORDER BY";
  protected static final String SQL_CLAUSE_OVER = "OVER";
  protected static final String SQL_CLAUSE_PARTITION_BY = "PARTITION BY";
  protected static final String SQL_CLAUSE_DISTINCT = "DISTINCT";
  protected static final String SQL_CLAUSE_ALL_COLUMNS = "*";
  protected static final String SQL_CLAUSE_CAST = "cast";
  protected static final String SQL_CLAUSE_AS = "AS";
  protected static final String SQL_CLAUSE_CUMULATIVE_RESULTS = "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
  private static final Class<?> PKG = GroupBySparkSqlQueryBuilder.class;
  protected final GroupByAelMeta groupByAelMeta;
  protected final String tableName;

  private GroupBySparkSqlQueryBuilder( GroupByAelMeta groupByAelMeta, String tableName ) {
    this.groupByAelMeta = groupByAelMeta;
    this.tableName = tableName;
  }

  /**
   * Factory method to return a new instance of GroupBySparkSqlQueryBuilder class.
   *
   * @param groupByAelMeta - model class containing the Group By step configuration and field metadata.
   * @param tableName      - the Spark SQL Table name to use in the query.
   * @return a new GroupBySparkSqlQueryBuilder that can buidl SQL Query string for the given groupByAelMeta
   */
  public static GroupBySparkSqlQueryBuilder init( GroupByAelMeta groupByAelMeta, String tableName ) {
    return new GroupBySparkSqlQueryBuilder( groupByAelMeta, tableName );
  }

  /**
   * Builds SQL Query configured by the groupByAelMeta to perform the PDI Group By Step in Native Spark. <br> <br> NOTE:
   * There are 2 types of SQL that will be built based on if "Include All Rows" optiono was selected by user in group by
   * step. <br> <br> <b>Include All Rows = FALSE</b> - Return only group by fields + aggregate fiels.  Use Group By
   * statement for aggregate operations
   * <p>
   * <pre>
   * SELECT A.groupField1,
   *        A.groupField2,
   *        sum(A.subjectField1) as aggregateField1,
   *        avg(A.subjectField2) as aggregateField2
   *   FROM table1 A
   * GROUP BY A.groupField1,
   *          A.groupField2
   * ORDER BY A.groupField1,
   *          A.groupField2
   * </pre>
   * <p>
   * <b>Include All Rows = TRUE</b> - Return ALL fields from original table  + aggregate fiels.  Use window functions
   * for aggregate operations.  No Group By statement
   * <p>
   * <pre>
   * SELECT A.*
   *        sum(A.subjectField1) OVER ( PARTITION BY A.groupField1, A.groupField2 ORDER BY A.groupField1,
   * A.groupField2)
   * as aggregateField1,
   *        avg(A.subjectField2) OVER ( PARTITION BY A.groupField1, A.groupField2 ORDER BY A.groupField1,
   * A.groupField2)
   * AS aggregateField2
   *   FROM table1 A
   * ORDER BY A.groupField1,
   *          A.groupField2
   * </pre>
   *
   * @return String - A Spark SQL Query that can be executed to perfrom the operations configured for the group BY step
   */
  public String buildGroupBySparkSqlQuery() {
    StringBuilder queryStringBuilder = new StringBuilder();

    Boolean includeAllRows = groupByAelMeta.getShouldIncludeAllRows();

    queryStringBuilder
      // Build the Select Clause
      .append( buildSelectString( includeAllRows ) )
      .append( TEXT_NEWLINE_CHAR )

      // Build the From Clause
      .append( buildFromString() )
      .append( TEXT_NEWLINE_CHAR );

    // If the "Include All Rows" option was selected, we will use Spark SQL Window functions to calculate aggregate data
    // And NOT a Group By statement.  Also, if there were no group fields selected, the SQL will contain only aggregate
    // fields.  In both cases, do NOT create Group By statement.
    if ( !includeAllRows && groupByAelMeta.hasGroupingFields() ) {
      // Build the Group BY Clause
      queryStringBuilder
        .append( buildGroupByString( includeAllRows ) )
        .append( TEXT_NEWLINE_CHAR );
    }

    // If no group fields selected, will contain only aggregate fields.  Result will be 1 row.  No Order By needed.
    if ( groupByAelMeta.hasGroupingFields() ) {
      // Build the Order By Clause
      queryStringBuilder
        .append( buildOrderByString( includeAllRows ) );
    }

    return queryStringBuilder.toString();
  }

  /**
   * Builds the SELECT portion of the Sql Query
   *
   * @param includeAllRows - true if user has selected to return all rows.  False otherwise.
   * @return - String containing th SELECT statement including all grouping and aggregate fields that will be returned.
   */
  protected StringBuilder buildSelectString( Boolean includeAllRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    queryStringBuilder
      .append( FORMATTING_LEADING_SPACES_SQL_CLAUSE )
      .append( "SELECT " )

      // Add the grouping fields to the SELECT
      .append(
        this.buildGroupFieldsString( groupByAelMeta.getGroupingFields(), includeAllRows ) )

      // Now add the aggregate fields and function expressions to the SELECT
      .append(
        this.buildAggregateFieldsString(
          groupByAelMeta.getGroupingFields(),
          groupByAelMeta.getAggregateFields(),
          groupByAelMeta.hasGroupingFields(),
          includeAllRows ) );

    return queryStringBuilder;
  }

  protected StringBuilder buildGroupFieldsString( List<PentahoSparkField> groupingFields,
                                                  Boolean includeAllRows ) {
    return this.buildGroupFieldsString( groupingFields,
      includeAllRows,
      false,
      false );
  }

  /**
   * Builds the group fields string.  These are the fields that are being grouped by.  Will be used in SELECT statement
   * and Sql Window functions.
   *
   * @param groupingFields            - List of PentahoSparkField objects for each grouping field.
   * @param includeAllRows            - true if user has selected to return all rows.  If so. all columns of original
   *                                  table will be selected (not just the grouping column.  "SELECT *" will be returned
   *                                  for this string.  If false, each group by field will be returned in this SELECT
   * @param returnGroupFieldsOverride - an override flag that if set to true, will always return only te group fields
   *                                  (even if includeAllRows is true)
   * @param singleLine                - whether to return fields on a single line.  If false, each field will be on a
   *                                  separate line. if true, one line is returned.  This is needed by the window
   *                                  functions.
   * @return String with the group field names to be used in SELECT statement or Window functions.
   */
  protected StringBuilder buildGroupFieldsString( List<PentahoSparkField> groupingFields,
                                                  Boolean includeAllRows,
                                                  Boolean returnGroupFieldsOverride,
                                                  Boolean singleLine ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    // If the "Include All Rows" option was not selected or override flag was not true, return each group field name
    // in the select
    if ( !includeAllRows || returnGroupFieldsOverride ) {
      // Add the first field.  First field has no leading field separator (",").
      groupingFields
        .stream()
        .findFirst()
        .ifPresent( groupingField -> {
          queryStringBuilder
            .append( singleLine ? "" : TEXT_NEWLINE_CHAR )
            .append( singleLine ? "" : FORMATTING_LEADING_SPACES_SQL_FIELD )
            .append( TABLE_ALIAS + TEXT_TABLE_ALIAS_SEPARATOR )
            .append( groupingField.getFieldName() );
        } );

      // Add all other fields.  Include leading field separator for all others
      groupingFields
        .stream().
        skip( 1 )
        .forEach( groupingField -> {
          queryStringBuilder
            .append( TEXT_FIELD_SEPARATOR )
            .append( singleLine ? "" : TEXT_NEWLINE_CHAR )
            .append( singleLine ? "" : FORMATTING_LEADING_SPACES_SQL_FIELD )
            .append( TABLE_ALIAS + TEXT_TABLE_ALIAS_SEPARATOR )
            .append( groupingField.getFieldName() );
        } );
    } else if ( includeAllRows ) {
      // If "Include All Rows" option was selected, then all columns in original table will be included in the query
      // results.  So, return "A.*" as the grouping field to select all columns.
      queryStringBuilder
        .append( singleLine ? "" : TEXT_NEWLINE_CHAR )
        .append( singleLine ? "" : FORMATTING_LEADING_SPACES_SQL_FIELD )
        .append( TABLE_ALIAS + TEXT_TABLE_ALIAS_SEPARATOR )
        .append( SQL_CLAUSE_ALL_COLUMNS );
    }

    return queryStringBuilder;
  }

  /**
   * Builds the aggregate fields string.  These are the fields that have aggregate functions.  Will be used in Group By
   * statement or Sql Window functions.
   *
   * @param groupingFields  - List of grouping fields.  These will be used window fucnctions partition by clause.
   * @param aggregateFields - list of aggregate fields.
   * @param includeAllRows  true if user has selected to return all rows.  If so. we will build window functions for
   *                        each aggregate field name instead of group by aggregate functions.
   * @return String of all aggregate fields and function expressions to be used in Group By statement or window
   * function.
   */
  protected StringBuilder buildAggregateFieldsString( List<PentahoSparkField> groupingFields,
                                                      List<GroupByAggregateField> aggregateFields,
                                                      Boolean hasGroupFields,
                                                      Boolean includeAllRows ) {

    if ( includeAllRows && !groupByAelMeta.hasGroupingFields() ) {
      throw new SparkOperationException( BaseMessages.getString( PKG,
        "GroupBySparkSqlQueryBuilder.IncludeAllRows.GroupFieldNotProvided" ) );
    }

    StringBuilder queryStringBuilder = new StringBuilder();

    // if "include all rows, then we will build window functions.  And the group field names need to be used in the
    // window functions.  Get a string with comma-seperated list of group field names.
    final String groupingFieldsStringSingleLine = includeAllRows
      ? this.buildGroupFieldsString( groupingFields, includeAllRows, true, true ).toString()
      : null;

    // loop through all aggregate fields and build out the expression for each field.  Expression could be group by
    // aggregate function or a window function depends on value of "includeAllRows",.
    aggregateFields
      .stream()
      .findFirst()
      .ifPresent( aggregateField -> {
        queryStringBuilder
          .append( hasGroupFields ? TEXT_FIELD_SEPARATOR : "" ) // if no group fields, do not include a separator.
          .append( TEXT_NEWLINE_CHAR )
          .append( FORMATTING_LEADING_SPACES_SQL_FIELD )
          .append(
            this.buildAggreagteFieldExpression( aggregateField, groupingFieldsStringSingleLine, includeAllRows ) );
      } );

    aggregateFields
      .stream().
      skip( 1 )
      .forEach( aggregateField -> {
        queryStringBuilder
          .append( TEXT_FIELD_SEPARATOR )
          .append( TEXT_NEWLINE_CHAR )
          .append( FORMATTING_LEADING_SPACES_SQL_FIELD )
          .append(
            this.buildAggreagteFieldExpression( aggregateField, groupingFieldsStringSingleLine, includeAllRows ) );
      } );

    return queryStringBuilder;
  }

  /**
   * Builds an aggregate expression for a single aggreage field based on configuration.
   * <p>
   * If includeAllRows = false, a Group By aggregate expression will be returned.  If includeAlRows = true, a window
   * function expression will be returned
   *
   * @param aggregateField
   * @param groupingFieldsStringSingleLine
   * @param includeAllRows
   * @return
   */
  protected StringBuilder buildAggreagteFieldExpression( GroupByAggregateField aggregateField,
                                                         String groupingFieldsStringSingleLine,
                                                         Boolean includeAllRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    // Cast the return type to be what the PDI row meta expects.  This is the opening cast block
    queryStringBuilder
      .append( SQL_CLAUSE_CAST )
      .append( TEXT_OPEN_PAREN )
      .append( " " )

      // build out the aggregate function expression.  for example "count( field1 )"
      .append( aggregateField.getAggregateType().getSqlAggFunctionName() )
      .append( TEXT_OPEN_PAREN )
      .append( " " );

    // some aggregate functions take no parameters (like ROW_NUMBER()".  Only add the aggregate function expression if
    // number of parmeters > 0
    if ( aggregateField.getAggregateType().getSqlAggFunctionNumOfParameters() > 0 ) {
      // if this is a distinct aggregation, add the DISTINCT clause
      if ( aggregateField.getAggregateType().getIsSqlAggFunctionDistinct() ) {
        queryStringBuilder
          .append( SQL_CLAUSE_DISTINCT )
          .append( " " );
      }

      if ( aggregateField.getAggregateType().getDoesSqlAggOperateOnAllColumns() ) {
        queryStringBuilder
          .append( SQL_CLAUSE_ALL_COLUMNS );
      } else {
        queryStringBuilder
          .append( TABLE_ALIAS + TEXT_TABLE_ALIAS_SEPARATOR )
          .append( aggregateField.getSubjectField().getFieldName() );
      }

      // if the agg function takes more than 1 parameter, the 2nd parameter will be set to the field value supplied.
      if ( aggregateField.getAggregateType().getSqlAggFunctionNumOfParameters() > 1 ) {
        queryStringBuilder
          .append( TEXT_FIELD_SEPARATOR )
          .append( " " )
          .append( aggregateField
            .getAggregateType()
            .getAggregateConfigValue( aggregateField.getAggregateFieldConfgValue() ) );
      }
    }

    // close the aggregate function expression
    queryStringBuilder
      .append( " " )
      .append( TEXT_CLOSE_PAREN );

    // If "Include All Rows" was selected, add the window function expression at the end of the aggregate function
    // ecxpression.  ex:  "over (partition by field1 ORDER BY field 1)"
    if ( includeAllRows ) {
      queryStringBuilder
        .append( " " )
        .append( SQL_CLAUSE_OVER )
        .append( " " )
        .append( TEXT_OPEN_PAREN )
        .append( " " )
        .append( SQL_CLAUSE_PARTITION_BY )
        .append( " " )
        .append( groupingFieldsStringSingleLine )
        .append( " " )
        .append( SQL_CLAUSE_ORDER_BY )
        .append( " " )
        .append( groupingFieldsStringSingleLine );

      if ( aggregateField.getAggregateType().isSqlAggFunctionCumulative() ) {
        queryStringBuilder
          .append( " " )
          .append( SQL_CLAUSE_CUMULATIVE_RESULTS );
      }

      // close out the window function
      queryStringBuilder
        .append( " " )
        .append( TEXT_CLOSE_PAREN );

    }

    queryStringBuilder
      // Cast the return type to be what the PDI row meta expects.  This is the closing cast block
      .append( " " )
      .append( SQL_CLAUSE_AS )
      .append( " " )
      .append( aggregateField.getAggregateField().getSparkSqlDataType().typeName() )
      .append( " " )
      .append( TEXT_CLOSE_PAREN )

      // setting the field name for the aggregate function
      .append( " " )
      .append( SQL_CLAUSE_AS )
      .append( " " )
      .append( aggregateField.getAggregateField().getFieldName() );

    return queryStringBuilder;
  }


  /**
   * Builds the FROM clause of the Sql Query
   *
   * @return string with FROM clause
   */
  protected StringBuilder buildFromString() {
    StringBuilder queryStringBuilder = new StringBuilder();

    queryStringBuilder
      .append( FORMATTING_LEADING_SPACES_SQL_CLAUSE )
      .append( "FROM " + tableName )
      .append( " " + TABLE_ALIAS );

    return queryStringBuilder;
  }

  /**
   * Builds the GROUP BY clause of the Sql Query
   *
   * @param includeAllRows true to include all rows, false otherwise
   * @return string with GROUP BY clause
   */
  protected StringBuilder buildGroupByString( Boolean includeAllRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    queryStringBuilder.
      append( FORMATTING_LEADING_SPACES_SQL_CLAUSE )
      .append( "GROUP BY " )
      .append( this.buildGroupFieldsString( groupByAelMeta.getGroupingFields(), includeAllRows ) );

    return queryStringBuilder;
  }

  /**
   * Build the ORDER BY clause of the SQL Operation
   *
   * @param includeAllRows true to include all rows, false otherwise
   * @return String with the ORDER BY clause
   */
  protected StringBuilder buildOrderByString( Boolean includeAllRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    queryStringBuilder
      .append( FORMATTING_LEADING_SPACES_SQL_CLAUSE )
      .append( "ORDER BY " )
      .append( this.buildGroupFieldsString( groupByAelMeta.getGroupingFields(), includeAllRows, true, false ) );

    return queryStringBuilder;
  }


}
