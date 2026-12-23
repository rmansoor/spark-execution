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

package com.pentaho.di.engine.spark.driver;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * Created by rfellows on 4/17/17.
 */
public class MessagesTest {
  @Test
  public void getString() throws Exception {
    assertEquals( "Plugins Excluded", Messages.getString( "INFO.PluginsExcluded" ) );

    assertEquals( "1 = one",
      Messages.getString( "TEST.1param", "one" ) );

    assertEquals( "1 = one, 2 = two",
      Messages.getString( "TEST.2param", "one", "two" ) );

    assertEquals( "1 = one, 2 = two, 3 = three",
      Messages.getString( "TEST.3param", "one", "two", "three" ) );

    assertEquals( "1 = one, 2 = two, 3 = three, 4 = four",
      Messages.getString( "TEST.4param", "one", "two", "three", "four" ) );

    assertEquals( "1 = one, 2 = two, 3 = three, 4 = four, 5 = five",
      Messages.getString( "TEST.5param", "one", "two", "three", "four", "five" ) );

    assertEquals( "1 = one, 2 = two, 3 = three, 4 = four, 5 = five, 6 = six",
      Messages.getString( "TEST.6param", "one", "two", "three", "four", "five", "six" ) );
  }

}
