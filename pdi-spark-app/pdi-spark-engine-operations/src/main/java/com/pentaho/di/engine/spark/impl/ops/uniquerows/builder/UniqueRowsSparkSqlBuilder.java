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

package com.pentaho.di.engine.spark.impl.ops.uniquerows.builder;

import com.pentaho.di.engine.spark.api.Field;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.model.UniqueRowsAelMeta;
import com.pentaho.di.engine.spark.impl.ops.uniquerows.model.UniqueRowsCompareField;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Builds Spark SQL Query strings and column names for the Unique Rows Spark Native Operation.
 * <p>
 * Created by Joe Rice 2/26/2018
 */
public class UniqueRowsSparkSqlBuilder {
  private static final String TABLE_ALIAS = "A";
  private static final String FORMATTING_LEADING_SPACES_SQL_FIELD = "       ";
  private static final String FORMATTING_LEADING_SPACES_SQL_FIELD_JOIN = "               ";
  private static final String FORMATTING_LEADING_SPACES_SQL_CLAUSE = "";
  private static final String FORMATTING_LEADING_SPACES_SQL_CLAUSE_JOIN = "           ";
  private static final String TEXT_FIELD_SEPARATOR = ", ";
  private static final String TEXT_NEWLINE_CHAR = "\n";
  private static final String TEXT_OPEN_PAREN = "(";
  private static final String TEXT_CLOSE_PAREN = ")";
  private static final String SQL_CLAUSE_SELECT = "SELECT";
  private static final String SQL_CLAUSE_FROM = "FROM";
  private static final String SQL_CLAUSE_WHERE = "WHERE";
  private static final String SQL_CLAUSE_ORDER_BY = "ORDER BY";
  private static final String SQL_CLAUSE_OVER = "OVER";
  private static final String SQL_CLAUSE_PARTITION_BY = "PARTITION BY";
  private static final String SQL_CLAUSE_ALL_COLUMNS = "*";
  private static final String SQL_CLAUSE_COUNT = "count";
  private static final String SQL_CLAUSE_ROW_NUMBER = "row_number";
  private static final String SQL_FIELD_NAME_ROW_NUMBER = "rowNumber";

  private final UniqueRowsAelMeta uniqueRowsAelMeta;
  private final String inputTableName;
  private final List<Field> inRowFields;
  private Dataset<Row> inputRowsDataFrame;
  private boolean isSqlBuilderInitialized = false;

  private UniqueRowsSparkSqlBuilder( UniqueRowsAelMeta uniqueRowsAelMeta,
                                     String inputTableName,
                                     List<Field> inRowFields,
                                     Dataset<Row> inputRowsDataFrame ) {
    this.uniqueRowsAelMeta = uniqueRowsAelMeta;
    this.inputTableName = inputTableName;
    this.inRowFields = inRowFields;
    this.inputRowsDataFrame = inputRowsDataFrame;

    initializeSqlBuilder();
  }

  /**
   * Factory method to return a new instance of UniqueRowsSparkSqlBuilder class.
   *
   * @param uniqueRowsAelMeta - model class containing the Unique Rows step configuration and field metadata.
   * @param inputTableName    - the Spark SQL Table name of the input data to use in the query.
   * @param inRowFields       - list of fields from the incomming step.
   * @return a new UniqueRowsSparkSqlBuilder that can buidl SQL Query string for the given UniqRowsAelMeta
   */
  public static UniqueRowsSparkSqlBuilder init( UniqueRowsAelMeta uniqueRowsAelMeta,
                                                String inputTableName,
                                                List<Field> inRowFields,
                                                Dataset<Row> inputRowsDataFrame ) {
    return new UniqueRowsSparkSqlBuilder( uniqueRowsAelMeta, inputTableName, inRowFields, inputRowsDataFrame );
  }

  private void initializeSqlBuilder() {
    List<UniqueRowsCompareField> caseInsensitiveFields = null;
    StructType inputRowsSchema = null;
    DataType fromDataType = null;
    Column fromColumn = null;
    Column toColumn = null;

    if ( isSqlBuilderInitialized ) {
      return;
    }

    // if there are any fields that have been configured as "IngoreCase", then add case-insensitive columns to the
    // schema.
    if ( uniqueRowsAelMeta.hasIgnoreCaseFields() ) {
      inputRowsSchema = inputRowsDataFrame.schema();

      caseInsensitiveFields = this.buildIgnoreCaseColumnNames();

      assert caseInsensitiveFields != null;

      for ( UniqueRowsCompareField field : caseInsensitiveFields ) {
        fromColumn = functions.col( field.getCompareField().getFieldName() );

        fromDataType =
          inputRowsSchema.fields()[ ( (Integer) inputRowsSchema.getFieldIndex( field.getCompareField().getFieldName() )
            .get() ) ].dataType();

        // Only create new "upper" case sensitive fields for string types.
        if ( DataTypes.StringType.equals( fromDataType ) ) {
          toColumn = functions.upper( fromColumn );
        } else {
          toColumn = fromColumn;
        }

        // add the ignore case toColumn to the dataframe
        inputRowsDataFrame = inputRowsDataFrame.withColumn( field.getFieldNameCase(), toColumn );
      }
    }

    // Register a Temp Table for the DataFrame so we can run Spark SQL Queries against it.
    inputRowsDataFrame.registerTempTable( inputTableName );

    isSqlBuilderInitialized = true;
  }

  /**
   * Builds SQL Query configured for the unique rows step based on the step configuration.  If the step configuration
   * does not require a SQL Query, thisd merthod returns null.
   *
   * @return SQL Query String if the Unique Rows configuration requires a SQL statement.  Returns null if SQL Query not
   * required.
   */
  public String buildUniqueRowsSparkSqlQuery( boolean isSqlForRejectedRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    queryStringBuilder
      // Build the Select Clause
      .append( buildSelectString( true, isSqlForRejectedRows ) )
      .append( TEXT_NEWLINE_CHAR )

      // Build the From Clause
      .append( SQL_CLAUSE_FROM )
      .append( TEXT_NEWLINE_CHAR )

      // Build the Sub Select clause
      .append( buildSubSelectString() )
      .append( TEXT_NEWLINE_CHAR )

      // Build the Where Clause
      .append( buildWhereString( isSqlForRejectedRows ) );

    return queryStringBuilder.toString();
  }

  private StringBuilder buildSelectString( boolean isOuterSelect, boolean isSqlForRejectedRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    // All scenarios will include a list of all input fields in the Select statement
    queryStringBuilder
      .append( FORMATTING_LEADING_SPACES_SQL_CLAUSE )
      .append( SQL_CLAUSE_SELECT + " " )
      .append( this.buildAllInputFields( false, isSqlForRejectedRows ) );

    // if the user selected to add a counter field, add it.
    if ( uniqueRowsAelMeta.isAddCounterToOputut() ) {
      // in the subselect, we define the counterField window function and give it a field name.
      // in the outer select, we just reference the counter field name in the select string.
      if ( isOuterSelect && !isSqlForRejectedRows ) {
        queryStringBuilder
          .append( TEXT_FIELD_SEPARATOR )
          .append( TEXT_NEWLINE_CHAR )
          .append( FORMATTING_LEADING_SPACES_SQL_FIELD )
          .append( uniqueRowsAelMeta.getCounterField() );
        // If redirecting duplicates do not include Count column
      } else if ( !isSqlForRejectedRows ) {
        queryStringBuilder
          .append( this.buildCounterField() );
      }
    }

    // in the subselect, we also reference the ignoreCaseFieldNames in the select string.  So, they can be used
    // in the rowNumber() and counterField() window functions to find unique rows ignoring case.
    // We do NOT include them in the outer select because we don't want them returned.
    if ( uniqueRowsAelMeta.hasIgnoreCaseFields() && !isOuterSelect ) {
      queryStringBuilder
        .append( this.buildIgnoreCaseFields() );
    }

    return queryStringBuilder;
  }

  private StringBuilder buildAllInputFields( boolean singleLine, boolean isSqlForRejectedRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    // Loop through all the rejected row fields and add all the field names to the string
    IntStream
      .range( 0, inRowFields.size() )
      .forEach( i -> {
        Field field = inRowFields.get( i );

        queryStringBuilder
          .append( i == 0 ? "" : TEXT_FIELD_SEPARATOR )
          .append( singleLine ? "" : TEXT_NEWLINE_CHAR )
          .append( singleLine ? "" : FORMATTING_LEADING_SPACES_SQL_FIELD_JOIN )
          .append( field.getName() );
      } );

    if ( isSqlForRejectedRows ) {

      // The Error Handle Dialog Box determines if the field is displayed or not.
      // This information is stored in getStepErrorMeta.
      String errorNoColumn = uniqueRowsAelMeta.getStepErrorMeta().getNrErrorsValuename();
      if ( ( errorNoColumn != null ) && ( !errorNoColumn.isEmpty() ) ) {
        // Hardcoded 1 because that's what classic kettle does
        queryStringBuilder.append( ",       CAST(1 AS LONG) as " + errorNoColumn );
      }

      String errorDescriptionColumn = uniqueRowsAelMeta.getStepErrorMeta().getErrorDescriptionsValuename();
      if ( ( errorDescriptionColumn != null ) && ( !errorDescriptionColumn.isEmpty() ) ) {
        String errorDescription = uniqueRowsAelMeta.getDuplicateRowErrorDescription();
        if ( errorDescription == null ) {
          errorDescription = "";
        }

        queryStringBuilder.append( ",       '" + errorDescription + "' as " + errorDescriptionColumn );
      }

      String errorFieldColumn = uniqueRowsAelMeta.getStepErrorMeta().getErrorFieldsValuename();
      if ( ( errorFieldColumn != null ) && ( !errorFieldColumn.isEmpty() ) ) {
        String errorField = uniqueRowsAelMeta.getCompareFields().stream().map( o -> o.getCompareField().getFieldName() )
          .collect( Collectors.joining( "," ) );
        queryStringBuilder.append( ",       '" + errorField + "' as " + errorFieldColumn );
      }

      String modifiedErrorFieldColumn = uniqueRowsAelMeta.getStepErrorMeta().getErrorCodesValuename();
      if ( ( modifiedErrorFieldColumn != null ) && ( !modifiedErrorFieldColumn.isEmpty() ) ) {
        // Setting error code based on classic Kettle.
        String modifiedErrorField = "UNR001";
        queryStringBuilder.append( ",       '" + modifiedErrorField + "' as " + modifiedErrorFieldColumn );
      }

    }

    return queryStringBuilder;
  }

  private StringBuilder buildIgnoreCaseFields() {
    StringBuilder queryStringBuilder = new StringBuilder();

    uniqueRowsAelMeta
      .getCompareFields()
      .stream()
      .filter( UniqueRowsCompareField::isIgnoreCase )
      .forEach( compareField -> queryStringBuilder
        .append( TEXT_FIELD_SEPARATOR )
        .append( TEXT_NEWLINE_CHAR )
        .append( FORMATTING_LEADING_SPACES_SQL_FIELD )
        .append( compareField.getFieldNameCase() ) );

    return queryStringBuilder;
  }

  private StringBuilder buildCounterField() {
    StringBuilder queryStringBuilder = new StringBuilder();
    StringBuilder partitionFields = this.buildPartitionFields();

    queryStringBuilder
      .append( TEXT_FIELD_SEPARATOR )
      .append( TEXT_NEWLINE_CHAR )
      .append( FORMATTING_LEADING_SPACES_SQL_FIELD )
      .append( SQL_CLAUSE_COUNT )
      .append( TEXT_OPEN_PAREN )
      .append( SQL_CLAUSE_ALL_COLUMNS )
      .append( TEXT_CLOSE_PAREN )
      .append( " " )
      .append( SQL_CLAUSE_OVER )
      .append( " " )

      .append( TEXT_OPEN_PAREN )
      .append( " " )
      .append( SQL_CLAUSE_PARTITION_BY )
      .append( " " )
      .append( partitionFields )
      .append( " " )
      .append( SQL_CLAUSE_ORDER_BY )
      .append( " " )
      .append( partitionFields )
      .append( TEXT_CLOSE_PAREN )

      .append( " " )
      .append( uniqueRowsAelMeta.getCounterField() );

    return queryStringBuilder;
  }

  private StringBuilder buildSubSelectString() {
    StringBuilder queryStringBuilder = new StringBuilder();

    queryStringBuilder
      .append( FORMATTING_LEADING_SPACES_SQL_CLAUSE )
      .append( TEXT_OPEN_PAREN + " " )
      .append( " " )
      .append( this.buildSelectString( false, false ) )

      // build the row number window function field and add it to the sub select statement.
      .append( this.buildRowNumberField() )

      .append( TEXT_NEWLINE_CHAR )
      .append( FORMATTING_LEADING_SPACES_SQL_CLAUSE_JOIN )
      .append( SQL_CLAUSE_FROM + " " + inputTableName )
      .append( " " )
      .append( TEXT_CLOSE_PAREN )
      .append( " " )
      .append( TABLE_ALIAS );

    return queryStringBuilder;
  }

  private StringBuilder buildRowNumberField() {
    StringBuilder queryStringBuilder = new StringBuilder();
    StringBuilder partitionFields = this.buildPartitionFields();

    queryStringBuilder
      .append( TEXT_FIELD_SEPARATOR )
      .append( TEXT_NEWLINE_CHAR )
      .append( FORMATTING_LEADING_SPACES_SQL_FIELD )
      .append( SQL_CLAUSE_ROW_NUMBER )
      .append( TEXT_OPEN_PAREN )
      .append( TEXT_CLOSE_PAREN )
      .append( " " )
      .append( SQL_CLAUSE_OVER )
      .append( " " )
      .append( TEXT_OPEN_PAREN )
      .append( " " )
      .append( SQL_CLAUSE_PARTITION_BY )
      .append( " " )
      .append( partitionFields )
      .append( " " )
      .append( SQL_CLAUSE_ORDER_BY )
      .append( " " )
      .append( partitionFields )
      .append( " " )
      .append( TEXT_CLOSE_PAREN )
      .append( " " )
      .append( SQL_FIELD_NAME_ROW_NUMBER );

    return queryStringBuilder;
  }

  private StringBuilder buildPartitionFields() {
    if ( uniqueRowsAelMeta.hasCompareFields() ) {
      return this.buildCompareFields( true );
    } else {
      return this.buildAllInputFields( true, false );
    }
  }

  private StringBuilder buildCompareFields( boolean singleLine ) {
    StringBuilder queryStringBuilder = new StringBuilder();

    // if there are no compare fields, return empty string builder
    if ( !uniqueRowsAelMeta.hasCompareFields() ) {
      return queryStringBuilder;
    }

    // Loop through
    IntStream
      .range( 0, uniqueRowsAelMeta.getCompareFields().size() )
      .forEach( i -> {
        UniqueRowsCompareField compareField = uniqueRowsAelMeta.getCompareFields().get( i );

        queryStringBuilder
          .append( i == 0 ? "" : TEXT_FIELD_SEPARATOR )
          .append( singleLine ? "" : TEXT_NEWLINE_CHAR )
          .append( singleLine ? "" : FORMATTING_LEADING_SPACES_SQL_FIELD )
          .append( compareField.getFieldNameCase() );
      } );

    return queryStringBuilder;
  }

  private StringBuilder buildWhereString( boolean isSqlForRejectedRows ) {
    StringBuilder queryStringBuilder = new StringBuilder();
    String rowNumberWhereExpression = null;

    // The rownumber field will contain a counter for duplicate rows.  We will use the row where the counter is "1" as
    // the unique row to keep.  Any rows that have a counter greater than 1 are considered duplicates.
    if ( !isSqlForRejectedRows ) {
      rowNumberWhereExpression = " = 1";
    } else {
      rowNumberWhereExpression = " > 1";
    }

    queryStringBuilder
      .append( FORMATTING_LEADING_SPACES_SQL_CLAUSE )
      .append( SQL_CLAUSE_WHERE )
      .append( " " )
      .append( TABLE_ALIAS + "." + SQL_FIELD_NAME_ROW_NUMBER )
      .append( rowNumberWhereExpression );

    return queryStringBuilder;
  }

  /**
   * Return an array of column names of temporary columns created fof the purpose of droping duplicate records.
   * <p>
   * These tempoarary columns will be dropped from the resulting data frame.
   *
   * @return an array of temporary column names that can be dropped.  Return null, if no temporary columns were created.
   */
  private List<UniqueRowsCompareField> buildIgnoreCaseColumnNames() {
    if ( !uniqueRowsAelMeta.hasIgnoreCaseFields() ) {
      return null;
    }

    return uniqueRowsAelMeta
      .getCompareFields()
      .stream()
      .filter( UniqueRowsCompareField::isIgnoreCase )
      .collect( Collectors.toList() );
  }

}
