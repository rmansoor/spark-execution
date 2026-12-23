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

package com.pentaho.di.engine.spark.daemon.spark;

/**
 * Checked base class for daemon-level failures, parallel to the unchecked {@link DaemonException}.
 * <p>
 * Subtypes represent distinct failure modes (e.g. {@code CancelRequestException}) and should be
 * thrown at subsystem boundaries. Callers that do not need to distinguish between failure types
 * can catch this single type rather than maintaining a growing list in their {@code throws}
 * clause or catch blocks.
 *
 * @author Hoth Team
 * @see DaemonException
 */
public class CheckedDaemonException extends Exception {

  /**
   * Constructs a {@code CheckedDaemonException} with the given detail message.
   *
   * @param message a human-readable description of the failure
   */
  public CheckedDaemonException( String message ) {
    super( message );
  }

  /**
   * Constructs a {@code CheckedDaemonException} with a detail message and a root cause.
   *
   * @param message a human-readable description of the failure
   * @param cause   the underlying exception that triggered this failure
   */
  public CheckedDaemonException( String message, Throwable cause ) {
    super( message, cause );
  }
}
