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

package com.pentaho.di.engine.spark.spi;

import com.pentaho.di.engine.spark.api.SparkMapFunctionException;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class FunctionIteratorTest {
  private static String UUID = "uuid1234";
  private static String NEXT_OBJECT = "value";
  private static String EXCEPTION_MESSAGE = "Something went wrong";

  @Test
  public void iterate() {
    Object nextValue = new FunctionIterator( UUID ) {
      @Override public boolean hasNext() {
        return false;
      }

      @Override protected Object nextObject() throws Exception {
        return NEXT_OBJECT;
      }
    }.next();
    assertEquals( NEXT_OBJECT, nextValue );
  }

  @Test
  public void handleException() {
    try {
      new FunctionIterator( UUID ) {
        @Override public boolean hasNext() {
          return false;
        }

        @Override protected Object nextObject() throws Exception {
          throw new Exception( EXCEPTION_MESSAGE );
        }
      }.next();
      fail( "Exception should of been thrown" );
    } catch ( SparkMapFunctionException e ) {
      assertEquals( UUID, e.getUuid() );
      Throwable cause = e.getCause();
      assertTrue( cause instanceof Exception );
      assertEquals( EXCEPTION_MESSAGE, cause.getMessage() );
    }
  }
}
