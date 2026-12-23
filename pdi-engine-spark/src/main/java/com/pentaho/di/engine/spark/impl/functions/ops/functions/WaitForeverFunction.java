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

package com.pentaho.di.engine.spark.impl.functions.ops.functions;

import com.pentaho.di.engine.spark.spi.ConfigurableFunction;
import org.apache.spark.sql.Row;

import java.io.Serializable;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/*
 *  This function should be used in streaming operations.  Since the real work happens in each RDD of the DStream,
 *  we need to give the appearance that the parent streaming step is running forever.
 */
public class WaitForeverFunction extends ConfigurableFunction<Row, Boolean> {
  public WaitForeverFunction() {
    super( "" );
  }

  @Override
  protected Boolean callFunction( Row row ) throws Exception {
    new CountDownLatch( 1 ).await();
    return false;
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    return Collections.emptyMap();
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    //do nothing
  }
}
