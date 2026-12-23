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

package com.pentaho.di.engine.spark.daemon.resourcemanager.service;

/**
 * Thrown by a {@link SparkResourceManagerService} implementation when a cancel attempt finds no
 * resources to act on (e.g. no Kubernetes pods matched the label selector).
 * <p>
 * This is a normal, non-error outcome for completed or previously-cancelled jobs.
 * Callers should map this to {@code ALREADY_TERMINAL} rather than an error response when
 * the request is known to have left the active tracker (history path).
 * <p>
 * For active requests (PDI client still connected), the cancel may still be effective via
 * out-of-band mechanisms such as the {@code pendingCancels} set used by the Kubernetes
 * resource manager to handle the pod-creation race condition — callers should treat this
 * as a successful cancel submission in that case.
 *
 * @author Hoth Team
 */
public class NoResourcesToCancelException extends CancelRequestException {

  /**
   * Constructs a {@code NoResourcesToCancelException} with the given detail message.
   *
   * @param message a human-readable description (e.g. "No K8s pods found for requestId")
   */
  public NoResourcesToCancelException( String message ) {
    super( message );
  }
}
