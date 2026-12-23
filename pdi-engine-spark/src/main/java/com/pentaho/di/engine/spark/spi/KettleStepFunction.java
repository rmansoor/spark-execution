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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterators;
import com.google.common.collect.PeekingIterator;
import com.pentaho.di.engine.spark.api.SparkEngineException;
import com.pentaho.di.engine.spark.impl.accumulators.MetricsAccumulator;
import com.pentaho.di.engine.spark.impl.listeners.LoggingToAccumAdapter;
import com.pentaho.di.engine.spark.impl.logger.FunctionLogger;
import com.pentaho.di.engine.spark.util.MetaHelper;
import com.pentaho.di.engine.spark.util.SerializableStepMeta;
import com.pentaho.di.engine.spark.util.StructTypeMapper;
import com.pentaho.di.engine.spark.util.Util;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.RowHandler;
import org.pentaho.di.trans.step.StepMeta;

import java.io.Serializable;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

/**
 * Run a step's processRows function over a partition
 * <p>
 * Created by hudak on 4/3/17.
 */
public class KettleStepFunction extends ConfigurableFunction<Iterator<Row>, Iterator<Row>>
  implements MapPartitionsFunction<Row, Row> {
  private static final long serialVersionUID = 7177117844030482527L;
  private static AtomicInteger copyNr = new AtomicInteger( 0 );
  private final AtomicBoolean disposed = new AtomicBoolean();
  protected transient StepMeta stepMeta;
  protected transient MetricsAccumulator metricsAccumulator = null;
  protected transient FunctionLogger transLogger = FunctionLogger.empty();
  protected transient FunctionLogger operationLogger = FunctionLogger.empty();
  protected transient StructTypeMapper structTypeMapper;
  protected transient StructType structType;


  /**
   * Default constructor for SparkOperationFactory, subclasses.
   */
  public KettleStepFunction() {
    super( null );
  }

  public KettleStepFunction( String operationUuid, StepMeta stepMeta ) {
    super( operationUuid );
    this.stepMeta = stepMeta;
  }

  public StepMeta getStepMeta() {
    return stepMeta;
  }

  public void setStepMeta( StepMeta stepMeta ) {
    this.stepMeta = stepMeta;
  }

  protected String getInputRowMetaFromStep() {
    return null;
  }

  @Override
  protected Iterator<Row> callFunction( Iterator<Row> input ) throws Exception {
    Objects.requireNonNull( stepMeta, "Missing stepMeta" );

    BaseStep step = createStep();
    String channelId = step.getLogChannelId();
    // when running on the executor the LoggingToAcumAdapter accumulator will not be set up-front.
    LoggingToAccumAdapter logAdapter =
      Util.setLogAccumulators( channelId, stepMeta.getName(), transLogger, operationLogger );

    // Load row meta from first row
    PeekingIterator<? extends Row> lookAheadInput = Iterators.peekingIterator( input );
    boolean lookAheadInputHasNext = lookAheadInput.hasNext();
    if ( lookAheadInputHasNext ) {
      step.setInputRowMeta(
        getInputRowMetaFromStep() == null
          ? MetaHelper.getPrevStepFields( stepMeta.getParentTransMeta(), stepMeta.getName() )
          : MetaHelper.getRowMeta( stepMeta.getParentTransMeta(), getInputRowMetaFromStep() )
      );
    }

    Queue<Row> outputQueue = new LinkedList<>();
    // Cache these so they are not created for ever singe row
    if ( null == structTypeMapper ) {
      structTypeMapper = new StructTypeMapper( MetaHelper.getRowMeta( stepMeta ) );
    }
    if ( null == structType ) {
      structType = structTypeMapper.schema();
    }

    step.setRowHandler( new RowIterator( lookAheadInput, outputQueue, structTypeMapper, structType ) );

    //avoid basic log if a empty iterator
    if ( lookAheadInputHasNext ) {
      operationLogger.basic( "KettleStepFunction has initialized for processing" );
    }

    return new FunctionIterator<Row>( getOperationUuid() ) {

      private boolean continueProcessing = true;

      @Override public boolean hasNext() {
        // Check the queue for more rows
        while ( outputQueue.isEmpty() && continueProcessing ) {
          continueProcessing = processRow( step );
        }

        if ( outputQueue.isEmpty() && disposed.compareAndSet( false, true ) ) {
          dispose( step );

          //avoid basic log if a empty iterator
          if ( lookAheadInputHasNext ) {
            operationLogger.basic( "KettleStepFunction has completed" );
          }
          //function finalized, let's remove the kettle log listener
          Util.removeLogAccumulatores( logAdapter );
        }
        return !outputQueue.isEmpty();
      }

      @Override
      protected Row nextObject() {
        return outputQueue.remove();
      }
    };
  }

  /**
   * Create and init a new instance of a step, given a step meta. May be overridden. By default creates a new Trans from
   * the parent transMeta and locates the correct step
   *
   * @return a step that extends BaseStep
   */
  protected BaseStep createStep() {
    // if we have more than one thread we need to increment copyNr so we have
    // different log channels for each thread - see LoggingRegistry.registerLoggingSource() and
    // LoggingObject.equals( Object obj ) from pentaho-kettle core project
    final BaseStep step = Util.getTypedStep( stepMeta, BaseStep.class, copyNr.getAndIncrement() );
    // Init kettle step
    boolean init = step.init( step.getStepMetaInterface(), step.getStepDataInterface() );
    if ( !init ) {
      throw new SparkEngineException(
        BaseMessages.getString( "org.pentaho.di.trans", "Trans.Log.StepFailedToInit", step.getStepname() ) );
    }
    return step;
  }

  /**
   * Run step processing once.
   *
   * @param step
   * @return true if processing should continue (more rows)
   */
  protected boolean processRow( BaseStep step ) {
    try {
      boolean toRet = step.processRow( step.getStepMetaInterface(), step.getStepDataInterface() );
      IntStream.range( 0, (int) step.getErrors() ).forEach( i -> metricsAccumulator.addRowError() );
      return toRet && !step.isStopped();
    } catch ( KettleException e ) {
      throw new SparkEngineException( e );
    }
  }

  protected void dispose( BaseStep step ) {
    step.dispose( step.getStepMetaInterface(), step.getStepDataInterface() );
  }

  public List<Row> runOnDriver() {
    return ImmutableList.copyOf( call( Collections.emptyIterator() ) );
  }

  public void setOperationLogger( FunctionLogger logger ) {
    operationLogger = logger;
  }

  public void setTransLogger( FunctionLogger logger ) {
    this.transLogger = logger;
  }

  public void setMetricsAccumulator( MetricsAccumulator metricsAccumulator ) {
    this.metricsAccumulator = metricsAccumulator;
  }

  @Override
  protected Map<String, Serializable> getFunctionConfig() {
    return ImmutableMap.of( "KettleStepFunction-stepMeta", new SerializableStepMeta( stepMeta ),
      "KettleStepFunction-metricsAccumulator", metricsAccumulator,
      "KettleStepFunction-transLogger", transLogger,
      "KettleStepFunction-operationLogger", operationLogger );
  }

  @Override
  protected void setFunctionConfig( String key, Serializable value ) {
    switch ( key ) {
      case "KettleStepFunction-stepMeta":
        stepMeta = ( (SerializableStepMeta) value ).getStepMeta();
        break;
      case "KettleStepFunction-metricsAccumulator":
        metricsAccumulator = (MetricsAccumulator) value;
        break;
      case "KettleStepFunction-transLogger":
        transLogger = (FunctionLogger) value;
        break;
      case "KettleStepFunction-operationLogger":
        operationLogger = (FunctionLogger) value;
        break;
      default:
        // No Op
        break;
    }
  }

  private class RowIterator implements RowHandler {
    private final Iterator<? extends Row> input;
    private final Queue<Row> outputQueue;
    private StructTypeMapper structTypeMapper;
    private StructType structType;

    public RowIterator( Iterator<? extends Row> input, Queue<Row> outputQueue, StructTypeMapper structTypeMapper,
                        StructType structType ) {
      this.input = input;
      this.outputQueue = outputQueue;
      this.structTypeMapper = structTypeMapper;
      this.structType = structType;
    }

    @Override public Object[] getRow() {
      //metric - rowIn
      if ( metricsAccumulator != null && input.hasNext() ) {
        metricsAccumulator.addRowIn();
      }
      // Pull next row off of the input iterator
      return input.hasNext() ? RowUtil.getObjects( input.next() ) : null;
    }

    @Override public void putRow( RowMetaInterface rowMeta, Object[] row ) {
      //metric - rowOut
      if ( metricsAccumulator != null ) {
        metricsAccumulator.addRowOut();
      }

      Object[] updatedValues = structTypeMapper.mapValuesTo( row );
      outputQueue.add( new GenericRowWithSchema( updatedValues, structType ) );
    }

    @Override public void putError( RowMetaInterface rowMeta, Object[] row, long nrErrors, String errorDescriptions,
                                    String fieldNames, String errorCodes ) throws KettleStepException {
      // TODO need to accumulate errors on driver, cancel job if error count exceeds threshold
      throw new KettleStepException( "Error handling is not supported from Spark: " + errorDescriptions );
    }
  }
}
