package com.databricks.jdbc.api.impl;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.AllPurposeCluster;
import com.databricks.jdbc.common.DatabricksClientType;

/** Parameter capabilities negotiated when an APC SEA session is created. */
public final class ApcParameterCapabilities {
  public static final long NATIVE_PARAMETERS_VERSION = 42248L;
  public static final long NATIVE_BATCH_VERSION = 42250L;

  private ApcParameterCapabilities() {}

  public static boolean isApcSea(IDatabricksSession session) {
    ImmutableSessionInfo info = session == null ? null : session.getSessionInfo();
    return info != null
        && info.clientType() == DatabricksClientType.SEA
        && info.computeResource() instanceof AllPurposeCluster;
  }

  public static boolean supportsNativeParameters(IDatabricksSession session) {
    return !isInterpolationRequested(session)
        && supportsVersion(session, NATIVE_PARAMETERS_VERSION);
  }

  public static boolean supportsNativeBatch(IDatabricksSession session) {
    return !isInterpolationRequested(session) && supportsVersion(session, NATIVE_BATCH_VERSION);
  }

  public static boolean isParameterDowngrade(IDatabricksSession session) {
    return isApcSea(session)
        && !isInterpolationRequested(session)
        && !supportsVersion(session, NATIVE_PARAMETERS_VERSION);
  }

  public static String downgradeReason(IDatabricksSession session) {
    ImmutableSessionInfo info = session == null ? null : session.getSessionInfo();
    return info == null || info.negotiatedProtocolVersion() == null
        ? "missing version"
        : "below V8";
  }

  private static boolean isInterpolationRequested(IDatabricksSession session) {
    IDatabricksConnectionContext context = session == null ? null : session.getConnectionContext();
    return context != null && context.supportManyParameters();
  }

  private static boolean supportsVersion(IDatabricksSession session, long minimum) {
    ImmutableSessionInfo info = session == null ? null : session.getSessionInfo();
    Long version = info == null ? null : info.negotiatedProtocolVersion();
    return isApcSea(session) && version != null && version >= minimum;
  }
}
