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

package com.pentaho.di.engine.spark.impl.typehandling;

import com.pentaho.di.engine.spark.api.IFormatDataType;
import com.pentaho.di.engine.spark.api.IFormatDataTypeProvider;

import java.io.Serializable;
import java.util.ArrayList;

/**
 * This class exposes the field description enumeration as an interface so that different enumerations can be
 * injected for different file formats.
 */
public class FormatDataTypeProvider implements Serializable, IFormatDataTypeProvider {
  Class<? extends IFormatDataType> iFormatDataType;
  ArrayList<IFormatDataType> enumValues = new ArrayList<>();

  public FormatDataTypeProvider( Class<? extends IFormatDataType> iFormatDataType ) {
    this.iFormatDataType = iFormatDataType;
    for ( IFormatDataType formatDataType : iFormatDataType.getEnumConstants() ) {
      enumValues.add( formatDataType.getId(), formatDataType );
    }
    //Cache the enum for performance
  }

  public Class<? extends IFormatDataType> getFormatDataType() {
    return iFormatDataType;
  }

  /**
   * Return the enum constant for a particlur enum id value
   *
   * @param id the id associated with the enum constant
   */
  @Override
  public IFormatDataType getDataType( int id ) {
    return enumValues.get( id );
  }

}
