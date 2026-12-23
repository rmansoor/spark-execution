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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * <p> This class was created for when a simple substitution with {@link TextFileOutputMetaForTesting} is not
 * possible: it's a simple delegator to the original {@link TextFileOutputMeta}.</p>
 *
 * @see TextFileOutputMetaForTesting
 */
public class TextFileOutputMetaDelegatorForTesting extends TextFileOutputMeta {
  private final TextFileOutputMeta delegate;

  public TextFileOutputMetaDelegatorForTesting( TextFileOutputMeta delegate ) {
    this.delegate = delegate;
  }

  public void initForTesting() {
    TextFileOutputData outputData = new TextFileOutputData();
    int outFieldsNr = delegate.getOutputFields().length;

    outputData.fieldnrs = new int[ outFieldsNr ];

    // Initialization and mocking only when there are output fields declared (to avoid UnnecessaryStubbingException)
    if ( 0 < outFieldsNr ) {
      for ( int i = 0; i < outFieldsNr; ++i ) {
        outputData.fieldnrs[ i ] = i;
      }

      outputData.outputRowMeta = mock( RowMeta.class );
      doAnswer(
        invocationOnMock -> ValueMetaFactory.createValueMeta(
          delegate.getOutputFields()[ (int) invocationOnMock.getArgument( 0 ) ].getType() ) ).when(
        outputData.outputRowMeta ).getValueMeta( anyInt() );
    }

    //TODO fix this... the method under test is protected and we are in a different package now that we have moved
    // delegate.calcMetaWithFieldOptions( outputData );
  }
}
