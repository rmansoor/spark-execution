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

package com.pentaho.di.engine.spark.impl.functions.sql.functions;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.MutableAggregationBuffer;
import org.apache.spark.sql.expressions.UserDefinedAggregateFunction;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.List;

/**
 * User Defined Aggregate Function that return the "First Value" within an Aggregrate Group for a particular column.
 * <p>
 * This function will be registered with a DataFrame and used in Spark SQL Queries
 * <p>
 * Created by Joe Rice 2/9/2018
 */
public class FirstUDAggregateFunction extends UserDefinedAggregateFunction {
  private static final String NULL_VALUE = "null";
  private static final Boolean DEFAULT_VALUE_IGNORE_NULLS = Boolean.TRUE;

  private StructType inputSchema;
  private StructType bufferSchema;
  private DataType returnValueDataType;

  /**
   * Constructor - Initialize the function.  Set up the input and output schemas and return data types.
   */
  public FirstUDAggregateFunction() {
    // Create schema for the parameter input fields..
    // In this case, there can be 2 parameters:  1) the input column to find the last value for - required
    // and 2) Ignore Nulls boolean - if set to true to ignore nulls - set to false to include nulls as possible first
    // values.
    List<StructField> inputFields = new ArrayList<>();

    inputFields.add( DataTypes.createStructField( "inputColumn",
      DataTypes.StringType,
      false ) );

    inputFields.add( DataTypes.createStructField( "ignoreNulls",
      DataTypes.StringType,
      true ) );

    inputSchema = DataTypes.createStructType( inputFields );

    // Create schema for the types of values in the aggregation buffer.  In this case, we have 1 - a string to hold
    // the first value
    List<StructField> bufferFields = new ArrayList<>();
    bufferFields.add( DataTypes.createStructField( "firstValue",
      DataTypes.StringType,
      true ) );

    bufferSchema = DataTypes.createStructType( bufferFields );

    // Set the datatype of the returned value;
    returnValueDataType = DataTypes.StringType;
  }

  @Override
  public StructType inputSchema() {
    return inputSchema;
  }

  @Override
  public StructType bufferSchema() {
    return bufferSchema;
  }

  @Override
  public DataType dataType() {
    return returnValueDataType;
  }

  @Override
  public boolean deterministic() {
    return true;
  }

  @Override
  public void initialize( MutableAggregationBuffer buffer ) {
    buffer.update( 0, "" );
  }

  /**
   * Updates the given aggregation buffer with new input.  This is called once per input row.
   * <p>
   * Checks the buffer if a "FirstValue" has been found.  Updates the buffer with the current row value if it has not.
   *
   * @param buffer - the in-memory buffer passed to each row being processed.
   * @param input  - the input for the current row being processed.
   */
  @Override
  public void update( MutableAggregationBuffer buffer, Row input ) {
    String newValue = input.getString( 0 );
    Boolean ignoreNulls = input.getString( 1 ) == null
      ? DEFAULT_VALUE_IGNORE_NULLS
      : Boolean.valueOf( input.getString( 1 ) );

    String bufferValue = buffer.getString( 0 );

    // if the buffer value is set already, then the first value has already been found for this aggregation group.
    // Keept it.  Nothing to do here:
    if ( bufferValue != null && !bufferValue.isEmpty() ) {
      return;
    }

    // if the buffer is null or empty, then either this is  the first row in the aggregate group, or the previous rows
    // were Null and ignoreNulls flag was set to true.  Set the new vlaue as the first if it's not null.
    if ( newValue != null && !newValue.isEmpty() ) {
      buffer.update( 0, newValue );

      return;
    }

    // if the new value IS null and ignoreNulls flag is false, then set null as the first value."Null" is the first
    // value.
    // NOTE:  we are setting buffer to NULL_VALUE string to explicitly indicate that "Null" is the chosen "First value".
    if ( !ignoreNulls ) {
      buffer.update( 0, NULL_VALUE );

      return;
    }

    // If we got this far, the value for this row is null, the ignoreNulls flag is true, and we have not found a
    // "firstValue" yet.  Ignore this row and keep loooking
  }

  @Override
  public void merge( MutableAggregationBuffer buffer1, Row buffer2 ) {
    StringBuffer newBufferValue = new StringBuffer();
    String buffer1Value = buffer1.getString( 0 );
    String buffer2Value = buffer2.getString( 0 );

    // Assume that buffer 1 has higher priority.  If buffer 1 is set, it has the value we want for "firstValue" .  Keep
    // buffer 1 and ignore buffer 2 during this merge.
    if ( buffer1Value != null && !buffer1Value.isEmpty() ) {
      return;
    }

    // othrwise, use buffer 2 if it's not null
    buffer1.update( 0, buffer2Value );
  }

  /**
   * Calculates the final result of this UDAFunction.  Returns the "FirstValue".
   *
   * @param buffer - the in-memory buffer passed to each row being processed  Contains the final result
   * @return - The final result.  The "FirstValue"
   */
  @Override
  public String evaluate( Row buffer ) {
    String bufferValue = buffer.getString( 0 );

    // if there's a buffre value and it's set to the NULL_VALUE string, then return null as the
    // legitimate "firstValue".  Otherwise, return the final buffer value.
    // If Buffer value is null, then all row values for that column must have been null.
    bufferValue = ( NULL_VALUE.equals( bufferValue ) )
      ? null
      : bufferValue;

    return bufferValue;
  }
}
