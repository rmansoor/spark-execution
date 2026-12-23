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

package com.pentaho.di.engine.spark.api;

public interface IFormatDataType {
  /**
   * @return The integer associated with this format dataType
   */
  int getId();

  /**
   * @return A string representing the primary datatype for the format.  For instance, a data in avro is stored as a
   * "long" datatype.
   */
  String getBaseType();

  /**
   * @return A string that represents the sub-descriptor for the primitive typelogicalType that represents this
   * datatype.  The logical type contains any string that provides
   * additional information about the datatype not covered in other methods.  In the case avro it actually sends the
   * logical type in the avro schema for this particular data type.
   */
  String getLogicalType();

  /**
   * @return A String representing a user freindly name for the field type.
   * This name should be unique for each type entry.
   */
  String getName();

  /**
   * @return the ValueMetaInterface type guarenteed to be convertable to the format data type.  For example, the avro
   * date field will convert ValueMetaInterface.TYPE_DATE values to avro dates.
   */
  int getPdiType();

  /**
   * @return A String representing the Spark StructType representing this datatype.  In AEL, a formatted file will be
   * written by 1) converting the incoming ValueMetaInterface to the type defined by the pdiType. 2) Converting that
   * field type to the StructType defined here, and then passing that Struct to the library responsible for processing
   * in spark.
   */
  int getSparkSqlType();

  /**
   * @return A Functional Interface that defines any additional conversion necessary to perform on the pdi staging
   * value to get the Spark value.
   */
  IObjectConverter getSparkOutputConverter();

}
