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

package com.pentaho.di.trans.steps.textfileoutput;

import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.value.ValueMetaFactory;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputData;
import org.pentaho.di.trans.steps.textfileoutput.TextFileOutputMeta;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * <p> As {@link #calcMetaWithFieldOptions(TextFileOutputData)} is a protected method, this class was created to be a
 * substitute of {@link TextFileOutputMeta}, adding an extra method that could be easily invoked during a test.</p>
 *
 * @see TextFileOutputMetaDelegatorForTesting
 */
public class TextFileOutputMetaForTesting extends TextFileOutputMeta {

  public void initForTesting() {
    TextFileOutputData outputData = new TextFileOutputData();
    int outFieldsNr = getOutputFields().length;

    outputData.fieldnrs = new int[ outFieldsNr ];

    // Initialization and mocking only when there are output fields declared (to avoid UnnecessaryStubbingException)
    if ( 0 < outFieldsNr ) {
      for ( int i = 0; i < outFieldsNr; ++i ) {
        outputData.fieldnrs[ i ] = i;
      }

      outputData.outputRowMeta = mock( RowMeta.class );
      when( outputData.outputRowMeta.getValueMeta( anyInt() ) ).thenAnswer(
        invocationOnMock -> ValueMetaFactory.createValueMeta(
          getOutputFields()[ (int) invocationOnMock.getArgument( 0 ) ].getType() ) );
    }

    calcMetaWithFieldOptions( outputData );
  }
}
