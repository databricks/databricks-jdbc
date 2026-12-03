package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.AllPurposeCluster;
import com.databricks.jdbc.common.Warehouse;
import org.junit.jupiter.api.Test;

class ApcParameterCapabilitiesTest {
  private static final AllPurposeCluster CLUSTER = new AllPurposeCluster("org", "cluster");

  @Test
  void protocolVersionControlsNativeParameterCapabilities() {
    IDatabricksSession v7 = session(42247L, false);
    IDatabricksSession v8 = session(42248L, false);
    IDatabricksSession v9 = session(42249L, false);
    IDatabricksSession v10 = session(42250L, false);

    assertFalse(ApcParameterCapabilities.supportsNativeParameters(v7));
    assertTrue(ApcParameterCapabilities.isParameterDowngrade(v7));
    assertTrue(ApcParameterCapabilities.supportsNativeParameters(v8));
    assertFalse(ApcParameterCapabilities.supportsNativeBatch(v8));
    assertTrue(ApcParameterCapabilities.supportsNativeParameters(v9));
    assertFalse(ApcParameterCapabilities.supportsNativeBatch(v9));
    assertTrue(ApcParameterCapabilities.supportsNativeBatch(v10));
  }

  @Test
  void missingVersionUsesConservativeDowngrade() {
    IDatabricksSession session = session(null, false);

    assertFalse(ApcParameterCapabilities.supportsNativeParameters(session));
    assertFalse(ApcParameterCapabilities.supportsNativeBatch(session));
    assertTrue(ApcParameterCapabilities.isParameterDowngrade(session));
    assertEquals("missing version", ApcParameterCapabilities.downgradeReason(session));
  }

  @Test
  void explicitInterpolationDisablesNativeCapabilitiesWithoutDowngrade() {
    IDatabricksSession session = session(42250L, true);

    assertFalse(ApcParameterCapabilities.supportsNativeParameters(session));
    assertFalse(ApcParameterCapabilities.supportsNativeBatch(session));
    assertFalse(ApcParameterCapabilities.isParameterDowngrade(session));
  }

  @Test
  void warehouseSeaSessionIsNotApc() {
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionInfo())
        .thenReturn(
            ImmutableSessionInfo.builder()
                .sessionId("session")
                .computeResource(new Warehouse("warehouse"))
                .negotiatedProtocolVersion(42250L)
                .build());

    assertFalse(ApcParameterCapabilities.isApcSea(session));
    assertFalse(ApcParameterCapabilities.supportsNativeParameters(session));
  }

  private static IDatabricksSession session(Long version, boolean supportManyParameters) {
    IDatabricksSession session = mock(IDatabricksSession.class);
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    ImmutableSessionInfo.Builder info =
        ImmutableSessionInfo.builder().sessionId("session").computeResource(CLUSTER);
    if (version != null) {
      info.negotiatedProtocolVersion(version);
    }
    when(session.getSessionInfo()).thenReturn(info.build());
    when(session.getConnectionContext()).thenReturn(context);
    when(context.supportManyParameters()).thenReturn(supportManyParameters);
    return session;
  }
}
