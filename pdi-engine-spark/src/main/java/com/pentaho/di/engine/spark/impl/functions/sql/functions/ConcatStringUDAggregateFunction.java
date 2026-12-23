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
 * User DefinedAggregate Function that will perform the Concatenate Strings Aggregate operation for the Spark Native
 * Group By Step
 * <p>
 * For a given group by combination, will concatenate all values for a single column.
 * <p>
 * This function will be registered with a DataFrame and used in Spark SQL Queries
 * <p>
 * Created by Joe Rice 2/9/2018
 */
public class ConcatStringUDAggregateFunction extends UserDefinedAggregateFunction {
  private static final String DEFAULT_CONCAT_DELIMETER = ", ";

  private StructType inputSchema;
  private StructType bufferSchema;
  private DataType returnValueDataType;

  /**
   * Constructor - Initialize the function.  Set up the input and output schemas and return data types.
   */
  public ConcatStringUDAggregateFunction() {
    // Create schema for the parameter input fields (i.e., # of parameters, data type for each parameter)
    List<StructField> inputFields = new ArrayList<>();
    inputFields.add( DataTypes.createStructField( "inputColumn",
      DataTypes.StringType,
      false ) );

    inputFields.add( DataTypes.createStructField( "delimeter",
      DataTypes.StringType,
      true ) );

    inputSchema = DataTypes.createStructType( inputFields );

    // Create schema for the types of values in the aggregation buffer
    List<StructField> bufferFields = new ArrayList<>();

    bufferFields.add( DataTypes.createStructField( "concatString",
      DataTypes.StringType,
      true ) );

    bufferFields.add( DataTypes.createStructField( "concatDelimeter",
      DataTypes.StringType,
      true ) );

    bufferFields.add( DataTypes.createStructField( "counter",
      DataTypes.IntegerType,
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
    buffer.update( 1, "" );
    buffer.update( 2, 0 );
  }

  /**
   * Updates the given aggregation buffer with new input.  This is called once per input row.
   * <p>
   * Gets the value of hte current field and appends it to the Buffer, along with a delimeter. Each time a new row is
   * processed within the group, a new value will be added to the buffer.
   *
   * @param buffer - the in-memory buffer passed to each row being processed.
   * @param input  - the input for the current row being processed.
   */
  @Override
  public void update( MutableAggregationBuffer buffer, Row input ) {
    String newRowValue = input.getString( 0 );
    String newRowDelimeter = input.getString( 1 );
    String existingBufferValue = buffer.getString( 0 );
    int counter = buffer.getInt( 2 );
    StringBuffer newBufferValue = new StringBuffer();
    String delimeter = this.getDelimeter( input );

    if ( newRowValue == null ) {
      return;
    }

    if ( existingBufferValue == null || existingBufferValue.trim().isEmpty() ) {
      newBufferValue.append( newRowValue );
    } else {
      newBufferValue
        .append( existingBufferValue )
        .append( delimeter )
        .append( newRowValue );
    }


    buffer.update( 0, newBufferValue.toString() );
    buffer.update( 1, delimeter );
    buffer.update( 2, counter++ );
  }

  protected String getDelimeter() {
    return getDelimeter( null );
  }

  protected String getDelimeter( Row input ) {
    String delimeter;

    if ( input == null ) {
      return DEFAULT_CONCAT_DELIMETER;
    }

    try {
      delimeter = input.getString( 1 );
    } catch ( Exception e ) {
      return DEFAULT_CONCAT_DELIMETER;
    }

    if ( delimeter == null || delimeter.isEmpty() ) {
      return DEFAULT_CONCAT_DELIMETER;
    }

    return delimeter;
  }

  protected String getDelimeter( MutableAggregationBuffer buffer ) {
    String delimeter;

    if ( buffer == null ) {
      return null;
    }

    try {
      delimeter = buffer.getString( 1 );
    } catch ( Exception e ) {
      return null;
    }

    if ( delimeter == null || delimeter.isEmpty() ) {
      return null;
    }

    return delimeter;
  }

  @Override
  public void merge( MutableAggregationBuffer buffer1, Row buffer2 ) {
    StringBuffer newBufferValue = new StringBuffer();
    String buffer1Value = buffer1.getString( 0 );
    String buffer2Value = buffer2.getString( 0 );
    String buffer1Delim = buffer1.getString( 1 );
    String buffer2Delim = buffer2.getString( 1 );
    String buffer1Delimeter = this.getDelimeter( buffer1 );
    String buffer2Delimeter = this.getDelimeter( buffer2 );
    int counter1 = buffer1.getInt( 2 );
    int counter2 = buffer2.getInt( 2 );

    String delimeter = buffer1Delimeter != null ? buffer1Delimeter : buffer2Delimeter;

    newBufferValue
      .append( buffer1Value != null ? buffer1Value : "" )
      .append( ( buffer1Value != null && !buffer1Value.trim().isEmpty() ) ? delimeter : "" )
      .append( buffer2Value );

    buffer1.update( 0, newBufferValue.toString() );
  }

  @Override
  public String evaluate( Row buffer ) {
    return buffer.getString( 0 );
  }
}
