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

package com.pentaho.di.engine.spark.impl.ops.util;

import org.junit.Test;
import org.pentaho.di.core.database.DatabaseInterface;
import org.pentaho.di.core.exception.KettleDatabaseException;
import org.pentaho.di.trans.TransMeta;

import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ImpalaTableOutputActionImplTest {

  private String hostVariable = "${MYSQL_HOST}";
  private String portVariable = "${MYSQL_PORT}";
  private String databaseVariable = "${MYSQL_DATABASE}";

  @Test
  public void createImpalaJdbcUrl() throws KettleDatabaseException {
    DatabaseInterface mockDatabase = mock( DatabaseInterface.class );
    String hostName = "fakehost.ru";
    String portNumber = "1252";
    String databaseName = "faketest";

    TransMeta transMeta = mock( TransMeta.class );
    when( transMeta.environmentSubstitute( hostVariable ) ).thenReturn( hostName );
    when( transMeta.environmentSubstitute( portVariable ) ).thenReturn( portNumber );
    when( transMeta.environmentSubstitute( databaseVariable ) ).thenReturn( databaseName );

    when( mockDatabase.getHostname() ).thenReturn( hostVariable );
    when( mockDatabase.getDatabasePortNumberString() ).thenReturn( portVariable );
    when( mockDatabase.getDatabaseName() ).thenReturn( databaseVariable );

    when( mockDatabase.getURL( anyString(), anyString(), anyString() ) )
      .thenAnswer( invocation -> {
        String aHostName = invocation.getArgument( 0 );
        String aPortNumber = invocation.getArgument( 1 );
        String aDatabaseName = invocation.getArgument( 2 );
        return "jdbc:postgresql://" + aHostName + ":" + aPortNumber  + "/" + aDatabaseName;
      } );

    Properties props = new Properties();
    props.setProperty( "EXTRA_OPTION_IMPALA.UseSasl", "0" );
    props.setProperty( "EXTRA_OPTION_IMPALA.KrbHostFQDN", hostName );
    props.setProperty( "EXTRA_OPTION_IMPALA.KrbServiceName", "impala" );
    String jdbcUrl = ImpalaTableOutputActionImpl.createJdbcUrl( transMeta, mockDatabase );
    String impalaUrl = ImpalaTableOutputActionImpl.createImpalaJdbcUrl( jdbcUrl, props );

    String expected = "jdbc:postgresql://" + hostName + ":" + portNumber + "/" + databaseName + ";KrbHostFQDN="
      + hostName + ";UseSasl=0;KrbServiceName=impala";

    assertEquals( expected, impalaUrl );
  }
}
