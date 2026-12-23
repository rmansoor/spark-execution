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

import com.pentaho.di.engine.spark.util.StructTypeMapper;

import java.io.Serializable;


/**
 * TypeMapper implementations handle conversion of objects
 * to and from Kettle types to a target schema type.
 * {@link StructTypeMapper} implementation
 * maps for {@link org.apache.spark.sql.types.StructType}.
 */
public interface TypeMapper<T> extends Serializable {


  /**
   * Converts typeTvals to an appropriate type based on kettleType
   */
  Object[] mapValuesTo( Object[] typeTvals );

  /**
   * Reverse of the previous.  Converts kettleVals to appropriate
   * types based on schema of type T
   */
  Object[] mapValuesFrom( T schema, Object[] kettleValues );

  /**
   * Generates a schema of type T based on
   * the column types present in meta.
   */
  T schema();

  /**
   * Schema used for reading in files.  Needed in cases where
   * formats may not match those expected for the schema type
   * and need to be treated as strings (e.g. DATE)
   */
  T schemaForRead();

}
