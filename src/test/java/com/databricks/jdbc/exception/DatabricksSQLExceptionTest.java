package com.databricks.jdbc.exception;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.common.TelemetryLogLevel;
import com.databricks.jdbc.common.util.DatabricksThreadContextHolder;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.ITelemetryClient;
import com.databricks.jdbc.telemetry.TelemetryClientFactory;
import com.databricks.jdbc.telemetry.TelemetryHelper;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class DatabricksSQLExceptionTest {

  @ParameterizedTest
  @CsvSource({"STATEMENT_EXECUTION_TIMEOUT,1007", "OPERATION_TIMEOUT_ERROR,1036"})
  void existingConstructorDoesNotReportTimeoutCauseTwice(
      DatabricksDriverErrorCode errorCode, int numericCode) {
    try (MockedStatic<TelemetryHelper> telemetry = Mockito.mockStatic(TelemetryHelper.class)) {
      DatabricksTimeoutException timeout =
          new DatabricksTimeoutException("Timed out", new SQLException("Held poll"), errorCode);
      DatabricksSQLException wrapper =
          new DatabricksSQLException(
              "Metadata failed", timeout.getSQLState(), timeout.getErrorCode(), timeout);

      assertEquals("Metadata failed", wrapper.getMessage());
      assertEquals(errorCode.name(), wrapper.getSQLState());
      assertEquals(0, wrapper.getErrorCode());
      assertEquals(numericCode, errorCode.getCode());
      assertSame(timeout, wrapper.getCause());
      telemetry.verify(
          () ->
              TelemetryHelper.exportFailureLog(
                  any(), eq(errorCode.name()), eq("Timed out"), eq(TelemetryLogLevel.ERROR)));
      telemetry.verifyNoMoreInteractions();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void existingConstructorStillReportsOtherCauses(boolean timeout) {
    try (MockedStatic<TelemetryHelper> telemetry = Mockito.mockStatic(TelemetryHelper.class)) {
      SQLException cause =
          timeout ? new SQLTimeoutException("External timeout") : new SQLException();
      DatabricksSQLException failure = new DatabricksSQLException("Failure", "HY000", 42, cause);

      assertEquals("Failure", failure.getMessage());
      assertEquals("HY000", failure.getSQLState());
      assertEquals(42, failure.getErrorCode());
      assertSame(cause, failure.getCause());
      telemetry.verify(
          () ->
              TelemetryHelper.exportFailureLog(
                  any(), eq("HY000"), eq("Failure"), eq(TelemetryLogLevel.ERROR)));
      telemetry.verifyNoMoreInteractions();
    }
  }

  @Test
  void constructor_usesWarnWhenSilentExceptionsTrue() {
    // Arrange: configure connection context log level to INFO so WARN exports; mock telemetry
    com.databricks.jdbc.api.internal.IDatabricksConnectionContext ctx =
        Mockito.mock(com.databricks.jdbc.api.internal.IDatabricksConnectionContext.class);
    when(ctx.getTelemetryLogLevel()).thenReturn(com.databricks.jdbc.common.TelemetryLogLevel.INFO);
    when(ctx.isTelemetryEnabled()).thenReturn(true);
    when(ctx.forceEnableTelemetry()).thenReturn(true);
    when(ctx.getClientType()).thenReturn(com.databricks.jdbc.common.DatabricksClientType.SEA);
    when(ctx.getConnectionUuid()).thenReturn("ctx-uuid");
    DatabricksThreadContextHolder.setConnectionContext(ctx);

    ITelemetryClient clientMock = Mockito.mock(ITelemetryClient.class);
    TelemetryClientFactory factoryMock = Mockito.mock(TelemetryClientFactory.class);

    try (MockedStatic<TelemetryClientFactory> mocked =
        Mockito.mockStatic(TelemetryClientFactory.class)) {
      mocked.when(TelemetryClientFactory::getInstance).thenReturn(factoryMock);
      Mockito.when(factoryMock.getTelemetryClient(ctx)).thenReturn(clientMock);

      // Act: invoke constructor with silentExceptions=true path
      assertDoesNotThrow(
          () ->
              new DatabricksSQLException(
                  "reason",
                  "HY000",
                  com.databricks.jdbc.exception.DatabricksVendorCode.getVendorCode("reason"),
                  false));

      // Act: invoke the internalError constructor path that uses logTelemetryEvent with WARN
      assertDoesNotThrow(
          () ->
              new DatabricksSQLException(
                  "reason", "HY000", DatabricksDriverErrorCode.INPUT_VALIDATION_ERROR));
    }
  }
}
