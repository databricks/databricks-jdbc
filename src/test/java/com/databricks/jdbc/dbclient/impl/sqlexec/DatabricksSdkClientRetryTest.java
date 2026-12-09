package com.databricks.jdbc.dbclient.impl.sqlexec;

import static com.databricks.jdbc.dbclient.impl.sqlexec.PathConstants.STATEMENT_PATH;
import static org.junit.jupiter.api.Assertions.*;

import com.databricks.jdbc.api.impl.DatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.exception.DatabricksRateLimitException;
import com.databricks.jdbc.model.client.sqlexec.ExecuteStatementResponse;
import com.databricks.sdk.core.ApiClient;
import com.databricks.sdk.core.CredentialsProvider;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.core.DatabricksException;
import com.databricks.sdk.core.HeaderFactory;
import com.databricks.sdk.core.http.HttpClient;
import com.databricks.sdk.core.http.Request;
import com.databricks.sdk.core.http.Response;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** SEA statement traffic follows the driver's retry properties, as the Thrift client does. */
public class DatabricksSdkClientRetryTest {

  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;"
          + "AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;UseThriftClient=0;";
  private static final String SESSION_BODY = "{\"session_id\":\"session_id\"}";
  private static final String STATEMENT_BODY =
      "{\"statement_id\":\"s1\",\"status\":{\"state\":\"SUCCEEDED\"}}";
  private static final DatabricksSdkClient.RetrySleeper NO_SLEEP = millis -> {};

  /** Stub transport that returns the scripted responses in order and records each request. */
  private static final class ScriptedTransport implements HttpClient {
    private final List<Object> script;
    final List<Request> sent = new ArrayList<>();
    // Authorization header as it was when each request was sent (the Request object is reused).
    final List<String> authorizations = new ArrayList<>();

    ScriptedTransport(Object... script) {
      this.script = new ArrayList<>(List.of(script));
    }

    @Override
    public Response execute(Request request) throws IOException {
      if (request.getUri().getPath().startsWith("/oidc/")) {
        return new Response(request, 200, "OK", Map.of(), "{}");
      }
      sent.add(request);
      authorizations.add(request.getHeaders().get("Authorization"));
      Object next = script.size() > 1 ? script.remove(0) : script.get(0);
      if (next instanceof IOException) {
        throw (IOException) next;
      }
      Object[] status = (Object[]) next;
      int code = (int) status[0];
      String retryAfter = (String) status[1];
      String body = code == 200 ? (String) status[2] : "{\"error_code\":\"ERR\",\"message\":\"m\"}";
      return new Response(
          request,
          code,
          "status " + code,
          retryAfter == null ? Map.of() : Map.of("Retry-After", List.of(retryAfter)),
          body);
    }
  }

  private static Object[] status(int code, String retryAfter) {
    return new Object[] {code, retryAfter, null};
  }

  private static Object[] ok(String body) {
    return new Object[] {200, null, body};
  }

  private static IDatabricksConnectionContext context(String... keyValues) throws Exception {
    Properties properties = new Properties();
    for (int i = 0; i < keyValues.length; i += 2) {
      properties.setProperty(keyValues[i], keyValues[i + 1]);
    }
    return DatabricksConnectionContext.parse(JDBC_URL, properties);
  }

  private static ApiClient apiClient(HttpClient transport, IDatabricksConnectionContext context) {
    return apiClient(transport, context, NO_SLEEP);
  }

  private static ApiClient apiClient(
      HttpClient transport,
      IDatabricksConnectionContext context,
      DatabricksSdkClient.RetrySleeper sleeper) {
    DatabricksConfig config =
        new DatabricksConfig()
            .setHost("https://example.com")
            .setAuthType("pat")
            .setToken("test-token")
            .setHttpClient(transport);
    return DatabricksSdkClient.buildApiClient(config, null, true, context, sleeper);
  }

  private static DatabricksSdkClient sdkClient(
      HttpClient transport, IDatabricksConnectionContext context) throws Exception {
    return new DatabricksSdkClient(context, null, apiClient(transport, context));
  }

  private static ExecuteStatementResponse executeStatement(
      HttpClient transport, IDatabricksConnectionContext context) throws IOException {
    return apiClient(transport, context)
        .execute(new Request(Request.POST, STATEMENT_PATH, "{}"), ExecuteStatementResponse.class);
  }

  @Test
  void retryRequestDescriptionContainsOnlyStatusMethodAndPath() {
    Request request =
        new Request(
            Request.POST, "https://example.com/sql/execute?token=private-query", "private-body");

    assertEquals(
        "HTTP 503 POST /sql/execute", DatabricksSdkClient.retryRequestDescription(request, 503));
  }

  @Test
  void rateLimitWithRetryAfterIsRetriedOnCreateSession() throws Exception {
    ScriptedTransport transport =
        new ScriptedTransport(status(429, "0"), status(429, "0"), ok(SESSION_BODY));
    sdkClient(transport, context()).createSession(new Warehouse("99999999"), null, null, null);
    assertEquals(3, transport.sent.size());
  }

  @Test
  void rateLimitRetryDisabledMakesOneRequest() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(429, "0"), ok(SESSION_BODY));
    DatabricksSdkClient client = sdkClient(transport, context("RateLimitRetry", "0"));
    assertThrows(
        DatabricksRateLimitException.class,
        () -> client.createSession(new Warehouse("99999999"), null, null, null));
    assertEquals(1, transport.sent.size());
  }

  @Test
  void retryAfterWaitIsHonored() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(429, "1"), ok(STATEMENT_BODY));
    List<Long> waits = new ArrayList<>();
    ApiClient client = apiClient(transport, context(), millis -> waits.add(millis));
    assertEquals(
        "s1",
        client
            .execute(
                new Request(Request.POST, STATEMENT_PATH, "{}"), ExecuteStatementResponse.class)
            .getStatementId());
    assertEquals(2, transport.sent.size());
    assertEquals(List.of(1000L), waits);
  }

  @Test
  void retryResendCarriesFreshAuthorizationHeader() throws Exception {
    // Each authenticate() call issues a new token, as an expiring OAuth token would be refreshed.
    AtomicInteger tokenCount = new AtomicInteger();
    ScriptedTransport transport = new ScriptedTransport(status(429, "1"), ok(STATEMENT_BODY));
    DatabricksConfig config =
        new DatabricksConfig().setHost("https://example.com").setHttpClient(transport);
    config.setCredentialsProvider(
        new CredentialsProvider() {
          @Override
          public String authType() {
            return "test-rotating-token";
          }

          @Override
          public HeaderFactory configure(DatabricksConfig ignored) {
            return () -> Map.of("Authorization", "Bearer token-" + tokenCount.incrementAndGet());
          }
        });
    ApiClient client = DatabricksSdkClient.buildApiClient(config, null, true, context(), NO_SLEEP);
    client.execute(new Request(Request.POST, STATEMENT_PATH, "{}"), ExecuteStatementResponse.class);
    assertEquals(2, transport.authorizations.size());
    String first = transport.authorizations.get(0);
    String resend = transport.authorizations.get(1);
    assertNotNull(first);
    assertTrue(resend.startsWith("Bearer token-"), resend);
    assertNotEquals(first, resend);
  }

  @Test
  void rateLimitBudgetExceededFailsWithoutRetry() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(429, "2"), ok(STATEMENT_BODY));
    DatabricksError error =
        assertThrows(
            DatabricksError.class,
            () -> executeStatement(transport, context("RateLimitRetryTimeout", "1")));
    assertEquals(429, error.getStatusCode());
    assertEquals(1, transport.sent.size());
  }

  @Test
  void persistent429WithZeroRetryAfterStopsAtRateLimitTimeout() throws Exception {
    // Retry-After: 0 must still charge the budget (it is treated as 1 s), or the loop never ends.
    ScriptedTransport transport = new ScriptedTransport(status(429, "0"), status(429, "0"));
    DatabricksError error =
        assertThrows(
            DatabricksError.class,
            () -> executeStatement(transport, context("RateLimitRetryTimeout", "2")));
    assertEquals(429, error.getStatusCode());
    // Two retries of 1 s exhaust the 2 s budget; the third response is returned unretried.
    assertEquals(3, transport.sent.size());
  }

  @Test
  void persistent503WithZeroRetryAfterStopsAtTemporarilyUnavailableTimeout() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(503, "0"), status(503, "0"));
    DatabricksError error =
        assertThrows(
            DatabricksError.class,
            () -> executeStatement(transport, context("TemporarilyUnavailableRetryTimeout", "2")));
    assertEquals(503, error.getStatusCode());
    assertEquals(3, transport.sent.size());
  }

  @Test
  void temporarilyUnavailableFollowsItsSwitchAndBudget() throws Exception {
    ScriptedTransport retried = new ScriptedTransport(status(503, "0"), ok(STATEMENT_BODY));
    executeStatement(retried, context());
    assertEquals(2, retried.sent.size());

    ScriptedTransport disabled = new ScriptedTransport(status(503, "0"), ok(STATEMENT_BODY));
    assertThrows(
        DatabricksError.class,
        () -> executeStatement(disabled, context("TemporarilyUnavailableRetry", "0")));
    assertEquals(1, disabled.sent.size());

    ScriptedTransport overBudget = new ScriptedTransport(status(503, "5"), ok(STATEMENT_BODY));
    assertThrows(
        DatabricksError.class,
        () -> executeStatement(overBudget, context("TemporarilyUnavailableRetryTimeout", "4")));
    assertEquals(1, overBudget.sent.size());
  }

  @Test
  void serviceUnavailableWithoutRetryAfterIsNotResent() throws Exception {
    // The SDK used to resend ExecuteStatement on 503 without Retry-After; Thrift does not.
    ScriptedTransport transport = new ScriptedTransport(status(503, null), ok(STATEMENT_BODY));
    DatabricksError error =
        assertThrows(DatabricksError.class, () -> executeStatement(transport, context()));
    assertEquals(503, error.getStatusCode());
    assertEquals(1, transport.sent.size());
  }

  @Test
  void apiRetriableHttpCodesAreRetriedWithBackoff() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(500, null), ok(STATEMENT_BODY));
    executeStatement(transport, context("ApiRetriableHttpCodes", "500"));
    assertEquals(2, transport.sent.size());
  }

  @Test
  void apiRetryTimeoutBoundsCustomCodes() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(500, "3"), ok(STATEMENT_BODY));
    assertThrows(
        DatabricksError.class,
        () ->
            executeStatement(
                transport, context("ApiRetriableHttpCodes", "500", "ApiRetryTimeout", "2")));
    assertEquals(1, transport.sent.size());
  }

  @Test
  void sdkNoLongerRetriesStatusCodesOnPolls() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(500, null), ok(STATEMENT_BODY));
    ApiClient client = apiClient(transport, context());
    assertThrows(
        DatabricksError.class,
        () ->
            client.execute(
                new Request(Request.GET, STATEMENT_PATH + "s1"), ExecuteStatementResponse.class));
    assertEquals(1, transport.sent.size());
  }

  @Test
  void deleteIsNotRetried() throws Exception {
    ScriptedTransport transport = new ScriptedTransport(status(429, "0"), ok("{}"));
    ApiClient client = apiClient(transport, context());
    assertThrows(
        DatabricksError.class,
        () -> client.execute(new Request(Request.DELETE, STATEMENT_PATH + "s1"), Void.class));
    assertEquals(1, transport.sent.size());
  }

  @Test
  void connectFailureIsStillRetriedButReadTimeoutIsNot() throws Exception {
    ScriptedTransport connect =
        new ScriptedTransport(new ConnectException("refused"), ok(STATEMENT_BODY));
    executeStatement(connect, context());
    assertEquals(2, connect.sent.size());

    ScriptedTransport timeout =
        new ScriptedTransport(new SocketTimeoutException("read timed out"), ok(STATEMENT_BODY));
    assertThrows(DatabricksException.class, () -> executeStatement(timeout, context()));
    assertEquals(1, timeout.sent.size());
  }

  @ParameterizedTest
  @CsvSource({
    "429,RateLimitRetryTimeout",
    "503,TemporarilyUnavailableRetryTimeout",
    "500,ApiRetryTimeout"
  })
  void statusBudgetSurvivesSdkConnectionRetry(int code, String timeoutProperty) throws Exception {
    ScriptedTransport transport =
        new ScriptedTransport(
            status(code, "1"),
            new ConnectException("refused"),
            status(code, "1"),
            ok(STATEMENT_BODY));
    DatabricksError error =
        assertThrows(
            DatabricksError.class,
            () ->
                executeStatement(
                    transport, context(timeoutProperty, "1", "ApiRetriableHttpCodes", "500")));
    assertEquals(code, error.getStatusCode());
    // The first wait uses the entire budget. A connection retry must not allow another wait/send.
    assertEquals(3, transport.sent.size());
  }

  @Test
  void customCodeBackoffSurvivesSdkConnectionRetry() throws Exception {
    ScriptedTransport transport =
        new ScriptedTransport(
            status(500, null),
            new ConnectException("refused"),
            status(500, null),
            ok(STATEMENT_BODY));
    DatabricksError error =
        assertThrows(
            DatabricksError.class,
            () ->
                executeStatement(
                    transport, context("ApiRetriableHttpCodes", "500", "ApiRetryTimeout", "5")));
    assertEquals(500, error.getStatusCode());
    // Backoff stays at attempt 2 (4 s), so the prior 2 s plus 4 s exceeds the 5 s budget.
    // Resetting either the budget or the attempt counter incorrectly permits a fourth send.
    assertEquals(3, transport.sent.size());
  }

  @Test
  void separateLogicalCallsWithReusedRequestHaveFreshStatusBudgets() throws Exception {
    ScriptedTransport transport =
        new ScriptedTransport(
            status(429, "1"), ok(STATEMENT_BODY), status(429, "1"), ok(STATEMENT_BODY));
    ApiClient client = apiClient(transport, context("RateLimitRetryTimeout", "1"));
    Request request = new Request(Request.POST, STATEMENT_PATH, "{}");
    assertEquals("s1", client.execute(request, ExecuteStatementResponse.class).getStatementId());
    // ApiClient prepends the host in place; restore the path for another logical execution.
    request.withUrl(STATEMENT_PATH);
    assertEquals("s1", client.execute(request, ExecuteStatementResponse.class).getStatementId());
    assertEquals(4, transport.sent.size());
  }

  @Test
  void isRequestNotSentMatchesOnlyConnectClassCauses() {
    assertTrue(
        DatabricksSdkClient.isRequestNotSent(
            new DatabricksError("IO_ERROR", 523, new IOException(new ConnectException("x")))));
    // A connect timeout (thrown by the SDK's Apache client) is also before the request is sent.
    assertTrue(
        DatabricksSdkClient.isRequestNotSent(
            new DatabricksError(
                "IO_ERROR", 523, new org.apache.http.conn.ConnectTimeoutException("x"))));
    assertFalse(
        DatabricksSdkClient.isRequestNotSent(
            new DatabricksError("IO_ERROR", 523, new SocketTimeoutException("x"))));
    assertFalse(DatabricksSdkClient.isRequestNotSent(new DatabricksError("ERR", "m", 503)));
  }
}
