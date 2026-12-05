package com.databricks.jdbc.api.impl;

import com.databricks.jdbc.common.DatabricksClientType;
import com.databricks.jdbc.common.IDatabricksComputeResource;
import com.databricks.jdbc.model.client.thrift.generated.TSessionHandle;
import javax.annotation.Nullable;
import org.immutables.value.Value;

@Value.Immutable
public interface SessionInfo {

  String sessionId();

  IDatabricksComputeResource computeResource();

  /** Set only from the CreateSession response; never serialized into a session identifier. */
  @Nullable
  Long negotiatedProtocolVersion();

  @Nullable
  Long sessionVersionId();

  @Value.Default
  default boolean realtimeSession() {
    return false;
  }

  @Nullable
  TSessionHandle sessionHandle(); // This field is set only for Thrift sessions.

  @Value.Derived
  default DatabricksClientType clientType() {
    return sessionHandle() == null ? DatabricksClientType.SEA : DatabricksClientType.THRIFT;
  }
}
