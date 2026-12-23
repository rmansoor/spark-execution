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

package jakarta.servlet;

/**
 * Compatibility interface for Jakarta EE migration compatibility.
 *
 * This interface existed in earlier versions of the Servlet API but was
 * deprecated in Servlet 2.4 and removed from Jakarta Servlet API 5.0+
 * because it was an ineffective way to ensure thread safety.
 *
 * This compatibility stub is provided to support legacy code (like Apache Spark 4.0.0)
 * that still references this interface during the Jakarta EE migration period.
 *
 * NOTE: This interface should NOT be implemented in new code. Use proper thread-safe
 * servlet design patterns instead.
 *
 * @deprecated This interface was deprecated in Servlet 2.4 and removed in Jakarta Servlet 5.0+.
 *            It is provided here only for migration compatibility with legacy frameworks.
 */
@Deprecated(since = "Servlet 2.4", forRemoval = true)
public interface SingleThreadModel {
  //TODO this is deprecated and needs to be replaced.

  // This interface is intentionally empty as it was a marker interface.
  // The Servlet container was supposed to serialize access to servlets
  // implementing this interface, but this approach was ineffective and
  // caused performance problems.
}
