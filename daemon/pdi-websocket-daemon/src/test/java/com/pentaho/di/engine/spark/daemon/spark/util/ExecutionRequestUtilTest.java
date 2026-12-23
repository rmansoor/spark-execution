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

package com.pentaho.di.engine.spark.daemon.spark.util;

import com.pentaho.di.engine.spark.daemon.spark.ExecutionRequestUtil;
import org.junit.Before;
import org.junit.Test;
import org.pentaho.di.core.Const;
import org.pentaho.di.engine.api.remote.ExecutionRequest;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for ExecutionRequestUtil class.
 */
public class ExecutionRequestUtilTest {

  private ExecutionRequest executionRequest;
  private Map<String, Object> environment;
  private ExecutionRequestUtil executionRequestUtil;

  @Before
  public void setUp() {
    executionRequest = mock( ExecutionRequest.class );
    environment = new HashMap<>();
    executionRequestUtil = new ExecutionRequestUtil();
  }

  /**
   * Test that getTransformationName returns the transformation name when it exists in the environment.
   */
  @Test
  public void testGetTransformationName_WithValidName() {
    String expectedName = "MyTransformation";
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, expectedName );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( expectedName ) );
  }

  /**
   * Test that getTransformationName returns null when transformation name is not in the environment.
   */
  @Test
  public void testGetTransformationName_WithoutTransformationName() {
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( nullValue() ) );
  }

  /**
   * Test that getTransformationName returns null when environment is empty.
   */
  @Test
  public void testGetTransformationName_WithEmptyEnvironment() {
    Map<String, Object> emptyEnvironment = new HashMap<>();
    when( executionRequest.getEnvironment() ).thenReturn( emptyEnvironment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( nullValue() ) );
  }

  /**
   * Test that getTransformationName handles transformation name with special characters.
   */
  @Test
  public void testGetTransformationName_WithSpecialCharacters() {
    String expectedName = "My-Transformation_With.Special@Chars";
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, expectedName );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( expectedName ) );
  }

  /**
   * Test that getTransformationName handles transformation name with spaces.
   */
  @Test
  public void testGetTransformationName_WithSpaces() {
    String expectedName = "My Transformation Name";
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, expectedName );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( expectedName ) );
  }

  /**
   * Test that getTransformationName handles empty string transformation name.
   */
  @Test
  public void testGetTransformationName_WithEmptyString() {
    String expectedName = "";
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, expectedName );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( expectedName ) );
  }

  /**
   * Test that getTransformationName handles environment with multiple entries.
   */
  @Test
  public void testGetTransformationName_WithMultipleEnvironmentEntries() {
    String expectedName = "MyTransformation";
    environment.put( "spark.app.name", "test-app" );
    environment.put( "spark.executor.memory", "4g" );
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, expectedName );
    environment.put( "custom.property", "custom-value" );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( expectedName ) );
  }

  /**
   * Test that getTransformationName handles null value in environment.
   */
  @Test
  public void testGetTransformationName_WithNullValue() {
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, null );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( nullValue() ) );
  }

  /**
   * Test that getTransformationName handles long transformation name.
   */
  @Test
  public void testGetTransformationName_WithLongName() {
    String expectedName = "This_is_a_very_long_transformation_name_" +
        "with_multiple_segments_and_special_characters_!@#$%^&*()";
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, expectedName );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( expectedName ) );
  }

  /**
   * Test that getTransformationName handles transformation name with unicode characters.
   */
  @Test
  public void testGetTransformationName_WithUnicodeCharacters() {
    String expectedName = "Transformation_日本語_Ñoño_🔥";
    environment.put( Const.INTERNAL_VARIABLE_TRANSFORMATION_NAME, expectedName );
    when( executionRequest.getEnvironment() ).thenReturn( environment );

    String result = executionRequestUtil.getTransformationName( executionRequest );

    assertThat( result, is( expectedName ) );
  }
}

