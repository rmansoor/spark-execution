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

package com.pentaho.di.engine.spark.driver.app.builder;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.File;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.when;

/**
 * Created by rfellows on 5/8/17.
 */
@RunWith( MockitoJUnitRunner.class )
public class ArchiveBuilderFileVisitorTest {
  ArchiveBuilderFileVisitor visitor;

  @Mock Path mockPath;
  @Mock File mockFile;

  @Before
  public void setUp() throws Exception {
    visitor = new ArchiveBuilderFileVisitor( new AppBuilderContext(), null );
  }

  @Test
  public void testGetUnixMode_executable() throws Exception {
    when( mockPath.toFile() ).thenReturn( mockFile );

    when( mockFile.canExecute() ).thenReturn( Boolean.TRUE );
    int mode = visitor.getUnixMode( mockPath );

    assertEquals( 0755, mode );
  }

  @Test
  public void testGetUnixMode_notExecutable() throws Exception {
    when( mockPath.toFile() ).thenReturn( mockFile );

    when( mockFile.canExecute() ).thenReturn( Boolean.FALSE );
    int mode = visitor.getUnixMode( mockPath );

    assertEquals( 0664, mode );
  }
}
