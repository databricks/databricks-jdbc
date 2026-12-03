package com.databricks.jdbc.dbclient.impl.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.databricks.client.jdbc.Driver;
import com.databricks.jdbc.api.impl.DatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.dbclient.impl.http.DatabricksHttpRetryHandler;
import com.databricks.jdbc.dbclient.impl.sqlexec.DatabricksSdkClient;
import com.databricks.jdbc.log.LogCapture;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.logging.Level;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Malformed retry settings fail the connection on both backends before any request is sent. */
class RetryParameterValidationTest {
  private static final String URL =
      "jdbc:databricks://sample-host.cloud.databricks.com:443/default;transportMode=http;ssl=1;"
          + "AuthMech=3;UID=token;PWD=token;httpPath=/sql/1.0/warehouses/99999999;";

  static Stream<Arguments> malformedSettings() {
    List<Arguments> cases = new ArrayList<>();
    for (String useThrift : new String[] {"1", "0"}) {
      cases.add(
          Arguments.of(
              useThrift,
              "TemporarilyUnavailableRetryTimeout",
              "TemporarilyUnavailableRetryTimeout=15m"));
      cases.add(Arguments.of(useThrift, "RateLimitRetryTimeout", "RateLimitRetryTimeout=2m"));
      cases.add(
          Arguments.of(
              useThrift, "ApiRetryTimeout", "ApiRetriableHttpCodes=500;ApiRetryTimeout=5m"));
      cases.add(
          Arguments.of(useThrift, "ApiRetriableHttpCodes", "ApiRetriableHttpCodes=99999999999"));
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "UseThriftClient={0}: {2}")
  @MethodSource("malformedSettings")
  void malformedRetrySettingFailsTheConnection(String useThrift, String parameter, String setting) {
    String url = URL + "UseThriftClient=" + useThrift + ";" + setting;

    SQLException error =
        assertThrows(SQLException.class, () -> Driver.getInstance().connect(url, new Properties()));

    assertEquals(DatabricksDriverErrorCode.INPUT_VALIDATION_ERROR.name(), error.getSQLState());
    assertEquals(1015, DatabricksDriverErrorCode.valueOf(error.getSQLState()).getCode());
    assertTrue(error.getMessage().contains(parameter), error.getMessage());
  }

  @ParameterizedTest(name = "UseThriftClient={0}")
  @ValueSource(strings = {"1", "0"})
  void nonNumericCustomCodesAreStillIgnored(String useThrift) throws Exception {
    try (LogCapture logs = new LogCapture()) {
      IDatabricksConnectionContext context =
          DatabricksConnectionContext.parse(
              URL + "UseThriftClient=" + useThrift + ";ApiRetriableHttpCodes=502, typo",
              new Properties());

      SqlRetryPolicy policy = SqlRetryPolicy.from(context);
      // 502 is retryable for ExecuteStatement only as a custom code.
      assertTrue(policy.isRetryableStatus(SqlRequestType.EXECUTE_STATEMENT, 502, false));
      // The ignored token is reported, so a typo in the URL is visible.
      assertTrue(logs.getOutput().contains("ApiRetriableHttpCodes"), logs.getOutput());
      assertTrue(logs.getOutput().contains("'typo'"), logs.getOutput());
      // The ignored entry is logged as a warning, not at debug.
      assertTrue(
          logs.getRecords().stream()
              .anyMatch(
                  r ->
                      r.getLevel() == Level.WARNING
                          && r.getMessage() != null
                          && r.getMessage().contains("typo")),
          logs.getOutput());
    }
  }

  @ParameterizedTest(name = "UseThriftClient={0}")
  @ValueSource(strings = {"1", "0"})
  void timeoutsOfDisabledRetriesStayUnread(String useThrift) throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(
            URL
                + "UseThriftClient="
                + useThrift
                + ";RateLimitRetry=0;RateLimitRetryTimeout=2m;ApiRetryTimeout=5m",
            new Properties());

    SqlRetryPolicy policy = SqlRetryPolicy.from(context);
    assertFalse(policy.isRetryableStatus(SqlRequestType.OPEN_SESSION, 429, true));
    // Both backends build their policy when the client is created.
    new DatabricksHttpRetryHandler(context);
    new DatabricksSdkClient(context);
  }
}
