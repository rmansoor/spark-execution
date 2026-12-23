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

package com.pentaho.di.engine.spark.daemon.rest.v1.response;

import org.apache.spark.launcher.SparkAppHandle;

import java.util.Objects;

/**
 * POJO representing Spark application information used in API responses.
 * Contains only the application id and state that are needed for serialization.
 *
 * @author Hoth Team
 */
public class SparkAppInfo {

  private String appId;
  private State state;

  /**
   * Default constructor for serialization/deserialization
   */
  public SparkAppInfo() {
  }

  /**
   * Constructor with parameters
   *
   * @param appId the Spark application ID
   * @param state the current state of the Spark application
   */
  public SparkAppInfo( String appId, SparkAppHandle.State state ) {
    this.appId = appId;
    this.state = state != null ? new State( state ) : null;
  }

  /**
   * Constructor with SparkAppInfo.State parameter
   *
   * @param appId the Spark application ID
   * @param state the current state of the Spark application as State object
   */
  public SparkAppInfo( String appId, State state ) {
    this.appId = appId;
    this.state = state;
  }

  /**
   * Constructor from a SparkAppHandle
   *
   * @param sparkAppHandle the SparkAppHandle to extract data from
   */
  public SparkAppInfo( SparkAppHandle sparkAppHandle ) {
    if ( sparkAppHandle != null ) {
      this.appId = sparkAppHandle.getAppId();
      this.state = sparkAppHandle.getState() != null ? new State( sparkAppHandle.getState() ) : null;
    }
  }

  public String getAppId() {
    return appId;
  }

  public void setAppId( String appId ) {
    this.appId = appId;
  }

  public State getState() {
    return state;
  }

  public void setState( SparkAppHandle.State state ) {
    this.state = state != null ? new State( state ) : null;
  }

  @Override
  public String toString() {
    return "SparkAppInfo{" +
      "appId='" + appId + '\'' +
      ", state=" + state +
      '}';
  }

  @Override
  public boolean equals( Object o ) {
    if ( this == o ) {
      return true;
    }
    if ( o == null || getClass() != o.getClass() ) {
      return false;
    }

    SparkAppInfo that = (SparkAppInfo) o;

    return Objects.equals( appId, that.appId ) && Objects.equals( state, that.state );
  }

  @Override
  public int hashCode() {
    return Objects.hash( appId, state );
  }

  /**
   * Inner class representing the state of a Spark application.
   * Wraps SparkAppHandle.State and provides additional information like whether the state is final.
   * Can't directly create SparkAppInfo.State from SparkAppHandle.State because the latter is an enum and we want
   * to be 1:1 with the actual state values for easier serialization and to avoid issues
   * if SparkAppHandle.State changes in the future.
   *
   * @author Hoth Team
   */
  public static class State {
    private String name;
    private boolean isFinal;

    /**
     * Default constructor for serialization/deserialization.
     * Package-private to prevent unintended usage outside of this class.
     */
    State() {
    }

    /**
     * Constructor from SparkAppHandle.State.
     * Package-private to prevent unintended usage outside of this class.
     *
     * @param sparkState the SparkAppHandle.State to wrap
     */
    State( SparkAppHandle.State sparkState ) {
      if ( sparkState != null ) {
        setName( sparkState.name() );
        setIsFinal( sparkState.isFinal() );
      }
    }

    public String getName() {
      return name;
    }

    /**
     * Package-private setter for name to allow setting the name during deserialization while preventing
     * unintended usage outside of this class.
     *
     * @param name the name of the state to set
     */
    void setName( String name ) {
      this.name = name;
    }

    public boolean getIsFinal() {
      return isFinal;
    }

    /**
     * Package-private setter for isFinal to allow setting the value during deserialization while preventing
     * unintended usage outside of this class.
     *
     * @param isFinal whether this state is a final state or not
     */
    void setIsFinal( boolean isFinal ) {
      this.isFinal = isFinal;
    }

    @Override
    public String toString() {
      return "State{" +
        "name='" + name + '\'' +
        ", isFinal=" + isFinal +
        '}';
    }

    @Override
    public boolean equals( Object o ) {
      if ( this == o ) {
        return true;
      }
      if ( o == null || getClass() != o.getClass() ) {
        return false;
      }

      State state = (State) o;

      return isFinal == state.isFinal && Objects.equals( name, state.name );
    }

    @Override
    public int hashCode() {
      return Objects.hash( name, isFinal );
    }
  }

  /**
   * Implements {@link SparkAppHandle.Listener} to keep {@link SparkAppInfo} synchronized
   * with the actual SparkAppHandle state and info changes.
   * <p>
   * This default implementation applies state and info changes directly from the
   * {@code SparkAppHandle}, which is accurate for local, YARN, and Spark standalone
   * resource managers.
   * </p>
   * <p>
   * For Kubernetes, where {@code SparkAppHandle.getAppId()} returns {@code null}
   * (see <a href="https://issues.apache.org/jira/browse/SPARK-27426">SPARK-27426</a>),
   * a dedicated subclass overrides this behaviour.
   * </p>
   */
  public static class SparkAppInfoListener implements SparkAppHandle.Listener {

    private final SparkAppInfo sparkAppInfo;

    /**
     * Creates a listener that synchronises the given {@link SparkAppInfo} with the
     * {@code SparkAppHandle}.
     *
     * @param sparkAppInfo the SparkAppInfo instance to keep up to date
     */
    public SparkAppInfoListener( SparkAppInfo sparkAppInfo ) {
      this.sparkAppInfo = sparkAppInfo;
    }

    /**
     * Returns the {@link SparkAppInfo} managed by this listener.
     * Visible for subclasses (e.g. the Kubernetes-specific listener).
     *
     * @return the SparkAppInfo instance
     */
    protected SparkAppInfo getSparkAppInfo() {
      return sparkAppInfo;
    }

    /**
     * Called when the Spark application's state changes.
     * Updates the SparkAppInfo state to match the new state.
     *
     * @param appHandle the SparkAppHandle with the updated state
     */
    @Override
    public void stateChanged( SparkAppHandle appHandle ) {
      if ( sparkAppInfo != null && appHandle != null ) {
        sparkAppInfo.setState( appHandle.getState() );
      }
    }

    /**
     * Called when the Spark application's info changes (e.g., appId becomes available).
     * Updates the SparkAppInfo with the new application information.
     *
     * @param appHandle the SparkAppHandle with the updated info
     */
    @Override
    public void infoChanged( SparkAppHandle appHandle ) {
      if ( sparkAppInfo != null && appHandle != null ) {
        if ( appHandle.getAppId() != null ) {
          sparkAppInfo.setAppId( appHandle.getAppId() );
        }
        if ( appHandle.getState() != null ) {
          sparkAppInfo.setState( appHandle.getState() );
        }
      }
    }
  }
}


