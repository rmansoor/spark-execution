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

package com.pentaho.di.engine.spark.impl.ops.mapping;

import com.pentaho.di.engine.spark.impl.BaseSparkTest;
import com.pentaho.di.engine.spark.impl.SparkEngineContext;
import com.pentaho.di.engine.spark.impl.events.OperationErrorEvent;
import com.pentaho.di.engine.spark.impl.repository.TransformationRepository;
import com.pentaho.di.engine.spark.trans.adapters.TransMetaConverter;
import com.pentaho.di.engine.spark.util.MetaHelper;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.scheduler.LiveListenerBus;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.pentaho.di.core.ObjectLocationSpecificationMethod;
import org.pentaho.di.engine.api.model.Transformation;
import org.pentaho.di.repository.StringObjectId;
import org.pentaho.di.trans.StepWithMappingMeta;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.steps.mapping.MappingIODefinition;
import org.pentaho.di.trans.steps.mappinginput.MappingInput;
import org.pentaho.di.trans.steps.mappinginput.MappingInputMeta;
import org.pentaho.di.trans.steps.mappingoutput.MappingOutput;
import org.pentaho.di.trans.steps.simplemapping.SimpleMappingMeta;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith( MockitoJUnitRunner.class )
public class MappingHelperTest extends BaseSparkTest {

  private static final String SUBTRANSFORMATION_KEY = "SubTransformations";
  private static final String SIMPLE_MAP_STEP_NAME = "Simple Mapping (sub-transformation)";

  private static final String FILENAME = "${Internal.Entry.Current.Directory}/Mapping - simple mapping.ktr";
  private static final String TRANSNAME = "Mapping - simple mapping.ktr";
  private static final String DIRNAME = "/user/ktrs";
  private static final String CHG_FILENAME = "/user/ktrs/Mapping - simple mapping.ktr";

  @Mock private TransMeta transMeta;
  @Mock private StepWithMappingMeta stepWithMappingMeta;
  @Mock private SparkEngineContext sparkEngineContext;
  @Mock private StepMeta stepMeta;
  @Mock private Transformation transformation;
  @Mock private JavaSparkContext javaSparkContext;
  @Mock private SparkContext sparkContext;
  @Mock private LiveListenerBus liveListenerBus;
  @Mock private MappingInput mappingInput;
  @Mock private MappingOutput mappingOutput;

  @Test
  public void testTransformationPathFromFileName() {
    when( stepWithMappingMeta.getFileName() ).thenReturn( FILENAME );
    when( transMeta.environmentSubstitute( FILENAME ) ).thenReturn( CHG_FILENAME );

    assertEquals( CHG_FILENAME, MappingHelper.getTransformationPath( transMeta, stepWithMappingMeta ) );
  }

  @Test
  public void testTransformationPathFromTransName() {
    when( stepWithMappingMeta.getTransName() ).thenReturn( TRANSNAME );
    when( stepWithMappingMeta.getDirectoryPath() ).thenReturn( DIRNAME );
    when( transMeta.environmentSubstitute( TRANSNAME ) ).thenReturn( TRANSNAME );
    when( transMeta.environmentSubstitute( DIRNAME ) ).thenReturn( DIRNAME );

    assertEquals( CHG_FILENAME,
      MappingHelper.getTransformationPath( transMeta, stepWithMappingMeta ).replace( '\\', '/' ) );
  }

  @Test
  public void testSetRepository() {
    HashMap<String, Serializable> configs = new HashMap<>();
    HashMap<String, Transformation> transformations = new HashMap<>();
    transformations.put( "SimpleMappingParentTrans", transformation );
    configs.put( SUBTRANSFORMATION_KEY, transformations );

    when( sparkEngineContext.getTransformation() ).thenReturn( transformation );
    when( transformation.getConfig() ).thenReturn( configs );
    when( stepWithMappingMeta.getParentStepMeta() ).thenReturn( stepMeta );
    when( stepMeta.getParentTransMeta() ).thenReturn( transMeta );


    MappingHelper.setTransformationRepository( sparkEngineContext, stepWithMappingMeta );
    verify( transMeta ).setRepository( any( TransformationRepository.class ) );
    verify( stepWithMappingMeta ).setSpecificationMethod( ObjectLocationSpecificationMethod.REPOSITORY_BY_REFERENCE );
    verify( stepWithMappingMeta ).setTransObjectId( any( StringObjectId.class ) );
  }

  @Test
  public void testLoadMappingTransMetaWinheritingAllVariables() throws Exception {
    StepMeta mappingStepMeta = setTestLoadMappingTransMetaScenario( null, true );

    assertEquals( 2,
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getInputMapping().getValueRenames().size() );
    assertEquals( 1,
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getOutputMapping().getValueRenames().size() );
    assertArrayEquals( new String[] { "var1", "var2" },
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getMappingParameters().getInputField() );
    assertArrayEquals( new String[] { "value1", "value2" },
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getMappingParameters().getVariable() );

    assertEquals( "valueParentVariable", mappingStepMeta.getParentTransMeta().getVariable( "parentVariable" ) );
  }

  @Test
  public void testLoadMappingTransMetaNoInheritingAllVariables() throws Exception {
    StepMeta mappingStepMeta = setTestLoadMappingTransMetaScenario( null, false );

    assertEquals( 2,
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getInputMapping().getValueRenames().size() );
    assertEquals( 1,
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getOutputMapping().getValueRenames().size() );
    assertArrayEquals( new String[] { "var1", "var2" },
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getMappingParameters().getInputField() );
    assertArrayEquals( new String[] { "value1", "value2" },
      ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getMappingParameters().getVariable() );

    assertNull( mappingStepMeta.getParentTransMeta().getVariable( "parentVariable" ) );
  }

  @Test
  public void testErrorOnLoadMappingTransMeta() throws Exception {
    TransMeta transMeta = getTransMeta( "SimpleMappingParentTrans.ktr" );
    StepMeta realStepMeta = transMeta.findStep( SIMPLE_MAP_STEP_NAME );
    when( stepMeta.getParentTransMeta() ).thenReturn( realStepMeta.getParentTransMeta() );
    when( stepMeta.getName() ).thenReturn( "WrongStepName" );

    when( javaSparkContext.sc() ).thenReturn( sparkContext );
    when( sparkContext.listenerBus() ).thenReturn( liveListenerBus );
    StepMeta mappingStepMeta = setTestLoadMappingTransMetaScenario( stepMeta, false );

    assertNull( mappingStepMeta );
    verify( liveListenerBus ).post( any( OperationErrorEvent.class ) );
  }

  @Test
  public void testExceptionOnLoadMappingTransMeta() throws Exception {
    when( stepMeta.getParentTransMeta() ).thenThrow( new RuntimeException( "Exception" ) );

    when( javaSparkContext.sc() ).thenReturn( sparkContext );
    when( sparkContext.listenerBus() ).thenReturn( liveListenerBus );
    StepMeta mappingStepMeta = setTestLoadMappingTransMetaScenario( stepMeta, false );

    assertNull( mappingStepMeta );
    verify( liveListenerBus ).post( any( OperationErrorEvent.class ) );
  }

  @Test
  public void testGetMappings() throws Exception {
    StepMeta mappingStepMeta = setTestLoadMappingTransMetaScenario( null, false );

    MappingIODefinition mapDef = ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getInputMapping();
    Map<String, String> inputMappings = MappingHelper.getMappings( mapDef );

    assertNotNull( inputMappings );
    assertEquals( "leftValue", inputMappings.get( "C" ) );
    assertEquals( "rightValue", inputMappings.get( "D" ) );

    mapDef = ( (SimpleMappingMeta) mappingStepMeta.getStepMetaInterface() ).getOutputMapping();
    Map<String, String> outputMappings = MappingHelper.getMappings( mapDef );

    assertNotNull( outputMappings );
    assertEquals( "Y", outputMappings.get( "res" ) );

  }

  @Test
  public void testBuildTransMeta() throws Exception {
    HashMap<String, Serializable> configs = new HashMap<>();
    HashMap<String, Transformation> transformations = new HashMap<>();
    configs.put( SUBTRANSFORMATION_KEY, transformations );

    when( sparkEngineContext.getTransformation() ).thenReturn( transformation );
    when( transformation.getConfig() ).thenReturn( configs );
    TransMeta transMeta = getTransMeta( "SimpleMappingParentTrans.ktr" );
    SimpleMappingMeta mappingMeta =
      (SimpleMappingMeta) transMeta.findStep( SIMPLE_MAP_STEP_NAME ).getStepMetaInterface();
    String path = MappingHelper.getTransformationPath( transMeta, mappingMeta );
    TransMeta subTransMeta = getTransMeta( "SimpleMappingSubtrans.ktr" );
    Transformation subTransformation = TransMetaConverter.convert( subTransMeta );
    transformations.put( path, subTransformation );

    subTransMeta = MappingHelper.buildSubTransMeta( sparkEngineContext, transMeta, mappingMeta );

    assertNotNull( subTransMeta );
    assertEquals( "Simple concat mapping", subTransMeta.getName() );

  }

  @Test
  public void testValidateMappingsForSimpleMapping() {
    validateMappings( true );
  }

  @Test
  public void testValidateMappingsForMapping() {
    validateMappings( false );
  }

  private void validateMappings( boolean simpleMapping ) {
    MappingInput[] mappingInputs;
    MappingOutput[] mappingOutputs;
    String operationUUID = "operationName";
    int errorTimes = 1;
    boolean result;

    when( javaSparkContext.sc() ).thenReturn( sparkContext );
    when( sparkContext.listenerBus() ).thenReturn( liveListenerBus );

    result =
      MappingHelper.validateMappings( javaSparkContext, null, null, operationUUID, simpleMapping );
    assertFalse( result );
    verify( liveListenerBus, times( errorTimes ) ).post( any( OperationErrorEvent.class ) );
    errorTimes++;

    mappingInputs = new MappingInput[ 0 ];
    result =
      MappingHelper.validateMappings( javaSparkContext, mappingInputs, null, operationUUID, simpleMapping );
    assertFalse( result );
    verify( liveListenerBus, times( errorTimes ) ).post( any( OperationErrorEvent.class ) );
    errorTimes++;

    mappingInputs = new MappingInput[] { mappingInput };

    result =
      MappingHelper.validateMappings( javaSparkContext, mappingInputs, null, operationUUID, simpleMapping );
    assertFalse( result );
    verify( liveListenerBus, times( errorTimes ) ).post( any( OperationErrorEvent.class ) );
    errorTimes++;

    mappingOutputs = new MappingOutput[ 0 ];
    result =
      MappingHelper.validateMappings( javaSparkContext, mappingInputs, mappingOutputs, operationUUID, simpleMapping );
    assertFalse( result );
    verify( liveListenerBus, times( errorTimes ) ).post( any( OperationErrorEvent.class ) );

    mappingOutputs = new MappingOutput[] { mappingOutput };
    result =
      MappingHelper.validateMappings( javaSparkContext, mappingInputs, mappingOutputs, operationUUID, simpleMapping );
    assertTrue( result );

    mappingInputs = new MappingInput[] { mappingInput, mappingInput };
    result =
      MappingHelper.validateMappings( javaSparkContext, mappingInputs, mappingOutputs, operationUUID, simpleMapping );
    if ( simpleMapping ) {
      assertFalse( result );
      errorTimes++;
    } else {
      assertTrue( result );
    }
    verify( liveListenerBus, times( errorTimes ) ).post( any( OperationErrorEvent.class ) );

    mappingInputs = new MappingInput[] { mappingInput };
    mappingOutputs = new MappingOutput[] { mappingOutput, mappingOutput };
    result =
      MappingHelper.validateMappings( javaSparkContext, mappingInputs, mappingOutputs, operationUUID, simpleMapping );
    if ( simpleMapping ) {
      assertFalse( result );
      errorTimes++;
    } else {
      assertTrue( result );
    }
    verify( liveListenerBus, times( errorTimes ) ).post( any( OperationErrorEvent.class ) );

    mappingInputs = new MappingInput[] { mappingInput, mappingInput };
    mappingOutputs = new MappingOutput[] { mappingOutput, mappingOutput };
    result =
      MappingHelper.validateMappings( javaSparkContext, mappingInputs, mappingOutputs, operationUUID, simpleMapping );
    if ( simpleMapping ) {
      assertFalse( result );
      errorTimes++;
    } else {
      assertTrue( result );
    }
    verify( liveListenerBus, times( errorTimes ) ).post( any( OperationErrorEvent.class ) );
  }

  @Test
  public void testGetPos() {
    String[] fieldsName = new String[] { "fieldName1", "fieldName2", "fieldName3" };
    assertEquals( 0, MappingHelper.getPos( fieldsName, "fieldName1" ) );
    assertEquals( 1, MappingHelper.getPos( fieldsName, "fieldName2" ) );
    assertEquals( 2, MappingHelper.getPos( fieldsName, "fieldName3" ) );
    assertEquals( -1, MappingHelper.getPos( fieldsName, "field" ) );
    assertEquals( -1, MappingHelper.getPos( fieldsName, null ) );

    assertEquals( -1, MappingHelper.getPos( null, null ) );
    assertEquals( -1, MappingHelper.getPos( null, "field" ) );
    assertEquals( -1, MappingHelper.getPos( new String[ 0 ], "field" ) );
  }

  @Test
  public void testGetMappingStepName() throws Exception {
    TransMeta transMeta = getTransMeta( "SimpleMappingSubtrans.ktr" );
    assertEquals( "Mapping input specification", MappingHelper.getMappingStepName( transMeta, true ) );
    assertEquals( "Mapping output specification", MappingHelper.getMappingStepName( transMeta, false ) );
  }

  @Test
  public void testFailedGetMappingStepName() throws Exception {
    TransMeta transMeta = getTransMeta( "SimpleMappingParentTrans.ktr" );
    assertNull( MappingHelper.getMappingStepName( transMeta, true ) );
    assertNull( MappingHelper.getMappingStepName( transMeta, false ) );

    assertNull( MappingHelper.getMappingStepName( null, true ) );
    assertNull( MappingHelper.getMappingStepName( null, false ) );
  }

  @Test
  public void testInjectDataStructureInSubTransformation() throws Exception {
    TransMeta transMeta = getTransMeta( "SimpleMappingParentTrans.ktr" );
    StepMeta stepMeta = transMeta.findStep( SIMPLE_MAP_STEP_NAME );

    TransMeta subTransMeta = getTransMeta( "SimpleMappingSubtrans.ktr" );
    StepMeta mappingInputStepMeta = subTransMeta.findStep( "Mapping input specification" );

    MappingInputMeta mappingInputMeta = (MappingInputMeta) mappingInputStepMeta.getStepMetaInterface();
    assertArrayEquals( new String[] { "leftValue", "rightValue" }, mappingInputMeta.getFieldName() );
    assertArrayEquals( new int[] { 2, 2 }, mappingInputMeta.getFieldType() );
    assertArrayEquals( new int[] { -1, -1 }, mappingInputMeta.getFieldLength() );
    assertArrayEquals( new int[] { -1, -1 }, mappingInputMeta.getFieldPrecision() );

    HashMap<String, String> mappings = new HashMap<>();
    mappings.put( "C", "leftValue" );
    mappings.put( "D", "rightValue" );

    MappingHelper.injectDataStructureInSubTransformation( stepMeta, mappingInputStepMeta, MetaHelper
      .getPrevStepFields( stepMeta.getParentTransMeta(), stepMeta.getName() ), mappings );

    mappingInputMeta = (MappingInputMeta) mappingInputStepMeta.getStepMetaInterface();
    assertArrayEquals( new String[] { "A", "B", "leftValue", "rightValue" }, mappingInputMeta.getFieldName() );
    assertArrayEquals( new int[] { 2, 2, 2, 2 }, mappingInputMeta.getFieldType() );
    assertArrayEquals( new int[] { -1, -1, -1, -1 }, mappingInputMeta.getFieldLength() );
    assertArrayEquals( new int[] { -1, -1, -1, -1 }, mappingInputMeta.getFieldPrecision() );
  }

  private StepMeta setTestLoadMappingTransMetaScenario( StepMeta stepMetaToUse,
                                                        boolean inheritingAllVariables )
    throws Exception {
    TransMeta transMeta = getTransMeta( "SimpleMappingParentTrans.ktr" );
    addMappingVariables( transMeta );
    Transformation transformation = TransMetaConverter.convert( transMeta );
    if ( stepMetaToUse == null ) {
      stepMetaToUse = transMeta.findStep( SIMPLE_MAP_STEP_NAME );
    }

    transMeta.setVariable( "parentVariable", "valueParentVariable" );
    return MappingHelper
      .loadMappingTransMeta( javaSparkContext, SIMPLE_MAP_STEP_NAME, transformation, stepMetaToUse,
        inheritingAllVariables );
  }

  private void addMappingVariables( TransMeta transMeta ) {
    StepMeta simpleMapStep = transMeta.findStep( SIMPLE_MAP_STEP_NAME );
    SimpleMappingMeta simpleMappingMeta = (SimpleMappingMeta) simpleMapStep.getStepMetaInterface();
    simpleMappingMeta.getMappingParameters().setInputField( new String[] { "var1", "var2" } );
    simpleMappingMeta.getMappingParameters().setVariable( new String[] { "value1", "value2" } );
  }

}
