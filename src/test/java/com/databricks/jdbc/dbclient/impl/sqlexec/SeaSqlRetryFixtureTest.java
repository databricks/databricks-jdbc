package com.databricks.jdbc.dbclient.impl.sqlexec;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.databricks.jdbc.api.impl.DatabricksConnection;
import com.databricks.jdbc.api.impl.DatabricksConnectionContext;
import com.databricks.jdbc.api.impl.ImmutableSessionInfo;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.AllPurposeCluster;
import com.databricks.jdbc.common.IDatabricksComputeResource;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.core.ApiClient;
import com.databricks.sdk.core.CredentialsProvider;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.core.DatabricksException;
import com.databricks.sdk.core.HeaderFactory;
import com.databricks.sdk.core.commons.CommonsHttpClient;
import com.databricks.sdk.core.http.Request;
import com.databricks.sdk.service.sql.StatementResponse;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** SEA requests through the production ApiClient wiring against a local HTTP server. */
class SeaSqlRetryFixtureTest {
  private static final String WAREHOUSE_ID = "99999999";
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;"
          + "ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/"
          + WAREHOUSE_ID
          + ";";
  private static final String CREATE_SESSION =
      "/api/2.0/sql/warehouses/" + WAREHOUSE_ID + "/sessions";
  private static final String STATEMENTS = "/api/2.0/sql/statements/";
  private static final String STATUS = "/api/2.0/sql/statements/stmt/status";
  private static final IDatabricksComputeResource WAREHOUSE = new Warehouse(WAREHOUSE_ID);

  private final List<Long> sleeps = new ArrayList<>();
  private WireMockServer server;
  private DatabricksConfig config;

  @BeforeEach
  void setUp() {
    server = new WireMockServer(wireMockConfig().dynamicPort());
    server.start();
    config =
        new DatabricksConfig()
            .setHost(server.baseUrl())
            .setAuthType("pat")
            .setToken("token")
            .setHttpClient(new CommonsHttpClient.Builder().withTimeoutSeconds(30).build());
  }

  @AfterEach
  void tearDown() {
    server.stop();
  }

  private static IDatabricksConnectionContext context(String parameters) throws Exception {
    return DatabricksConnectionContext.parse(JDBC_URL + parameters, new Properties());
  }

  private DatabricksSdkClient client(
      IDatabricksConnectionContext context, SeaRetryingHttpClient.Sleeper sleeper)
      throws Exception {
    ApiClient apiClient =
        DatabricksSdkClient.buildApiClient(
            config, null, true, SqlRetryPolicy.from(context), sleeper);
    return new DatabricksSdkClient(context, null, apiClient);
  }

  private DatabricksSdkClient client(String parameters) throws Exception {
    return client(context(parameters), sleeps::add);
  }

  private void respondInOrder(String path, ResponseDefinitionBuilder... responses) {
    String state = STARTED;
    for (int i = 0; i < responses.length; i++) {
      String next = i == responses.length - 1 ? state : "step-" + (i + 1);
      server.stubFor(
          any(urlPathEqualTo(path))
              .inScenario(path)
              .whenScenarioStateIs(state)
              .willReturn(responses[i])
              .willSetStateTo(next));
      state = next;
    }
  }

  private int requests(String path) {
    return server.findAll(anyRequestedFor(urlPathEqualTo(path))).size();
  }

  private static ResponseDefinitionBuilder status(int status) {
    return aResponse()
        .withStatus(status)
        .withHeader("Content-Type", "application/json")
        .withBody(
            "{\"error_code\":\"TEMPORARILY_UNAVAILABLE\",\"message\":\"HTTP " + status + "\"}");
  }

  private static ResponseDefinitionBuilder json(String body) {
    return aResponse()
        .withStatus(200)
        .withHeader("Content-Type", "application/json")
        .withBody(body);
  }

  private static ResponseDefinitionBuilder sessionCreated() {
    return json("{\"session_id\":\"s1\"}");
  }

  private void assertExponentialSleeps(int count) {
    assertEquals(count, sleeps.size(), "sleeps " + sleeps);
    for (int i = 0; i < count; i++) {
      long base = 1000L << (i + 1);
      long sleep = sleeps.get(i);
      assertTrue(sleep >= base * 105 / 100 && sleep <= base * 125 / 100, "sleeps " + sleeps);
    }
  }

  @Test
  void statusPollRetries502And503WithoutRetryAfter() throws Exception {
    respondInOrder(STATUS, status(502), status(503), json("{\"state\":\"RUNNING\"}"));

    assertTrue(client("").checkStatementAlive(StatementId.deserialize("stmt")));

    assertEquals(3, requests(STATUS));
    assertExponentialSleeps(2);
  }

  @Test
  void sdkRetriesAreDisabledForTaggedRequests() throws Exception {
    server.stubFor(any(urlPathEqualTo(STATUS)).willReturn(status(502)));

    assertThrows(
        DatabricksSQLException.class,
        () -> client("").checkStatementAlive(StatementId.deserialize("stmt")));

    // One policy: 1 attempt + 5 retries, not multiplied by the SDK's 4 attempts.
    assertEquals(6, requests(STATUS));
    assertExponentialSleeps(5);
  }

  @Test
  void createSessionRetriesGatewayErrors() throws Exception {
    for (int status : new int[] {408, 502, 504, 503, 429}) {
      server.resetAll();
      sleeps.clear();
      respondInOrder(CREATE_SESSION, status(status), sessionCreated());

      ImmutableSessionInfo session = client("").createSession(WAREHOUSE, null, null, null);

      assertEquals("s1", session.sessionId());
      assertEquals(2, requests(CREATE_SESSION), "HTTP " + status);
      assertExponentialSleeps(1);
    }
  }

  @Test
  void executeStatementDoesNotRetry503WithoutRetryAfter() throws Exception {
    respondInOrder(CREATE_SESSION, sessionCreated());
    respondInOrder(STATEMENTS, status(503), json("{\"statement_id\":\"st1\"}"));
    DatabricksSdkClient client = client("");
    DatabricksConnection connection = new DatabricksConnection(context(""), client);
    connection.open();

    DatabricksException error =
        assertThrows(
            DatabricksException.class,
            () ->
                client.executeStatement(
                    "SELECT 1",
                    WAREHOUSE,
                    new HashMap<>(),
                    StatementType.QUERY,
                    connection.getSession(),
                    null,
                    null));

    assertEquals(1, requests(STATEMENTS));
    assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
    // Main's SDK raised DatabricksException after its 503 retries; the type is kept.
    assertEquals(503, assertInstanceOf(DatabricksError.class, error.getCause()).getStatusCode());
  }

  @Test
  void executeStatementRetries503WithRetryAfter() throws Exception {
    respondInOrder(CREATE_SESSION, sessionCreated());
    respondInOrder(
        STATEMENTS,
        status(503).withHeader("Retry-After", "2"),
        json("{\"statement_id\":\"st1\",\"status\":{\"state\":\"SUCCEEDED\"}}"));
    DatabricksSdkClient client = client("");
    DatabricksConnection connection = new DatabricksConnection(context(""), client);
    connection.open();

    client.executeStatement(
        "SELECT 1",
        WAREHOUSE,
        new HashMap<>(),
        StatementType.QUERY,
        connection.getSession(),
        null,
        null);

    assertEquals(2, requests(STATEMENTS));
    assertEquals(1, sleeps.size());
    assertTrue(sleeps.get(0) >= 2_100 && sleeps.get(0) <= 2_500, "sleeps " + sleeps);
  }

  @Test
  void metadataQueriesRetryAsIdempotentRequests() throws Exception {
    respondInOrder(CREATE_SESSION, sessionCreated());
    respondInOrder(
        STATEMENTS,
        status(502),
        json("{\"statement_id\":\"st1\",\"status\":{\"state\":\"SUCCEEDED\"}}"));
    DatabricksSdkClient client = client("");
    DatabricksConnection connection = new DatabricksConnection(context(""), client);
    connection.open();

    client.executeStatement(
        "SHOW CATALOGS",
        WAREHOUSE,
        new HashMap<>(),
        StatementType.METADATA,
        connection.getSession(),
        null,
        null);

    assertEquals(2, requests(STATEMENTS));
    assertExponentialSleeps(1);
  }

  @Test
  void executeStatementDoesNotRetryAnIoErrorAfterTheRequestWasSent() throws Exception {
    respondInOrder(CREATE_SESSION, sessionCreated());
    respondInOrder(STATEMENTS, aResponse().withFault(Fault.EMPTY_RESPONSE), json("{}"));
    DatabricksSdkClient client = client("");
    DatabricksConnection connection = new DatabricksConnection(context(""), client);
    connection.open();

    DatabricksError error =
        assertThrows(
            DatabricksError.class,
            () ->
                client.executeStatement(
                    "INSERT INTO t VALUES (1)",
                    WAREHOUSE,
                    new HashMap<>(),
                    StatementType.UPDATE,
                    connection.getSession(),
                    null,
                    null));

    assertEquals(1, requests(STATEMENTS));
    assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
    // Same as main: the SDK maps the I/O failure to IO_ERROR 523 without retrying it.
    assertEquals(523, error.getStatusCode());
  }

  private static ResponseDefinitionBuilder errorWithMessage(int status, String message) {
    return aResponse()
        .withStatus(status)
        .withHeader("Content-Type", "application/json")
        .withBody("{\"error_code\":\"TEMPORARILY_UNAVAILABLE\",\"message\":\"" + message + "\"}");
  }

  @Test
  void executeStatementDoesNotRetryATransientSdkErrorMessage() throws Exception {
    respondInOrder(CREATE_SESSION, sessionCreated());
    respondInOrder(
        STATEMENTS,
        errorWithMessage(500, "Job aborted while the cluster started: ClusterNotReadyException"));
    DatabricksSdkClient client = client("");
    DatabricksConnection connection = new DatabricksConnection(context(""), client);
    connection.open();

    DatabricksError error =
        assertThrows(
            DatabricksError.class,
            () ->
                client.executeStatement(
                    "SELECT 1",
                    WAREHOUSE,
                    new HashMap<>(),
                    StatementType.QUERY,
                    connection.getSession(),
                    null,
                    null));

    // Main's SDK retried this message match up to 4 times; the policy retries statuses only.
    assertEquals(1, requests(STATEMENTS));
    assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
    assertEquals(500, error.getStatusCode());
    assertTrue(error.getMessage().contains("ClusterNotReadyException"), error.getMessage());
  }

  @Test
  void statusPollDoesNotRetryATransientSdkErrorMessage() throws Exception {
    server.stubFor(
        any(urlPathEqualTo(STATUS))
            .willReturn(errorWithMessage(400, "Unknown worker environment for cluster")));

    DatabricksSQLException error =
        assertThrows(
            DatabricksSQLException.class,
            () -> client("").checkStatementAlive(StatementId.deserialize("stmt")));

    // Main's SDK retried this message match up to 4 times; the policy retries statuses only.
    assertEquals(1, requests(STATUS));
    assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
    DatabricksError cause = assertInstanceOf(DatabricksError.class, error.getCause());
    assertEquals(400, cause.getStatusCode());
    assertTrue(cause.getMessage().contains("Unknown worker environment"), cause.getMessage());
  }

  @Test
  void longerRateLimitBudgetAllowsMoreCreateSessionAttempts() throws Exception {
    server.stubFor(any(urlPathEqualTo(CREATE_SESSION)).willReturn(status(429)));
    int[] attempts = new int[2];
    int[] budgets = {1, 5};
    for (int i = 0; i < budgets.length; i++) {
      server.resetRequests();
      DatabricksSdkClient client =
          client(context("RateLimitRetryTimeout=" + budgets[i]), Thread::sleep);
      DatabricksException error =
          assertThrows(
              DatabricksException.class, () -> client.createSession(WAREHOUSE, null, null, null));
      // Main's SDK raised DatabricksException once its 429 retries ran out; the type is kept.
      assertEquals(429, assertInstanceOf(DatabricksError.class, error.getCause()).getStatusCode());
      attempts[i] = requests(CREATE_SESSION);
    }
    assertEquals(1, attempts[0], "1 s cannot fit the first 2 s backoff");
    assertEquals(2, attempts[1], "5 s fits one retry");
  }

  @Test
  void rateLimitAfterUnavailableWaitsGetsItsOwnBudget() throws Exception {
    respondInOrder(
        CREATE_SESSION,
        status(503).withHeader("Retry-After", "1"),
        status(503).withHeader("Retry-After", "1"),
        status(429).withHeader("Retry-After", "1"),
        sessionCreated());
    DatabricksSdkClient client = client(context("RateLimitRetryTimeout=2"), Thread::sleep);

    assertEquals("s1", client.createSession(WAREHOUSE, null, null, null).sessionId());

    // About 2.2 s of 503 waits do not count against the 2 s rate-limit budget.
    assertEquals(4, requests(CREATE_SESSION));
  }

  @Test
  void exhaustedGatewayRetriesKeepMainsCreateSessionError() throws Exception {
    server.stubFor(any(urlPathEqualTo(CREATE_SESSION)).willReturn(status(502)));

    DatabricksSQLException error =
        assertThrows(
            DatabricksSQLException.class,
            () -> client("").createSession(WAREHOUSE, null, null, null));

    assertEquals(6, requests(CREATE_SESSION), "1 attempt + 5 retries");
    assertExponentialSleeps(5);
    assertEquals("CONNECTION_ERROR", error.getSQLState());
    assertEquals(1001, DatabricksDriverErrorCode.valueOf(error.getSQLState()).getCode());
    assertEquals(502, assertInstanceOf(DatabricksError.class, error.getCause()).getStatusCode());
  }

  @Test
  void disableRetriesTurnsOffThePolicy() throws Exception {
    config.setDisableRetries(true);
    server.stubFor(any(urlPathEqualTo(CREATE_SESSION)).willReturn(status(503)));

    assertThrows(
        DatabricksSQLException.class, () -> client("").createSession(WAREHOUSE, null, null, null));

    assertEquals(1, requests(CREATE_SESSION));
    assertTrue(sleeps.isEmpty());
  }

  @Test
  void closeStatementGivesUpWithinTheCleanupBudget() throws Exception {
    String statement = "/api/2.0/sql/statements/stmt";
    server.stubFor(any(urlPathEqualTo(statement)).willReturn(status(503)));
    DatabricksSdkClient client = client(context(""), Thread::sleep);

    long start = System.nanoTime();
    DatabricksException error =
        assertThrows(
            DatabricksException.class,
            () -> client.closeStatement(StatementId.deserialize("stmt")));
    double elapsedSeconds = (System.nanoTime() - start) / 1e9;

    int requests = requests(statement);
    assertTrue(requests >= 2 && requests <= 3, "at most 2 retries: " + requests);
    assertTrue(elapsedSeconds < 6, "about 5 s budget, took " + elapsedSeconds + " s");
    // Main's SDK raised DatabricksException once its 503 retries ran out; the type is kept.
    assertEquals(503, assertInstanceOf(DatabricksError.class, error.getCause()).getStatusCode());
  }

  @Test
  void closeStatementWaitsOutARetryAfterThatFitsTheCleanupBudget() throws Exception {
    String statement = "/api/2.0/sql/statements/stmt";
    respondInOrder(statement, status(429).withHeader("Retry-After", "3"), json("{}"));
    SeaRetryingHttpClient.Sleeper recordAndSleep =
        millis -> {
          sleeps.add(millis);
          Thread.sleep(millis);
        };

    client(context(""), recordAndSleep).closeStatement(StatementId.deserialize("stmt"));

    assertEquals(2, requests(statement));
    assertEquals(1, sleeps.size());
    assertTrue(sleeps.get(0) >= 3_000, "no resend before Retry-After: " + sleeps);
  }

  @Test
  void closeStatementStopsWhenRetryAfterExceedsTheCleanupBudget() throws Exception {
    String statement = "/api/2.0/sql/statements/stmt";
    server.stubFor(
        any(urlPathEqualTo(statement)).willReturn(status(503).withHeader("Retry-After", "10")));
    DatabricksSdkClient client = client("");

    DatabricksException error =
        assertThrows(
            DatabricksException.class,
            () -> client.closeStatement(StatementId.deserialize("stmt")));

    assertEquals(1, requests(statement), "no early resend");
    assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
    assertEquals(503, assertInstanceOf(DatabricksError.class, error.getCause()).getStatusCode());
  }

  @Test
  void allPurposeClusterRequestsAreClassified() throws Exception {
    StatementId apcStatement =
        StatementId.forAllPurposeCluster(
            "stmt", new AllPurposeCluster("9999999999999999", "0101-000000-abcdefgh"));
    String chunk = "/api/2.0/sql/statements/stmt/result/chunks/0";
    String statement = "/api/2.0/sql/statements/stmt";
    respondInOrder(chunk, status(502), json("{}"));
    server.stubFor(any(urlPathEqualTo(statement)).willReturn(status(502)));
    DatabricksSdkClient client = client("");

    client.getResultChunksData(apcStatement, 0, 0);
    assertEquals(2, requests(chunk), "APC chunk fetch retries as GET_RESULT_CHUNKS");

    sleeps.clear();
    assertThrows(DatabricksException.class, () -> client.closeStatement(apcStatement));
    int closes = requests(statement);
    assertTrue(
        closes >= 2 && closes <= 3, "APC close is CLOSE_STATEMENT, at most 2 retries: " + closes);
    assertTrue(sleeps.stream().mapToLong(Long::longValue).sum() <= 5_000, "sleeps " + sleeps);
  }

  @Test
  void interruptedBackoffKeepsTheSdkException() throws Exception {
    String statement = "/api/2.0/sql/statements/stmt";
    server.stubFor(any(urlPathEqualTo(statement)).willReturn(status(502)));
    DatabricksSdkClient client =
        client(
            context(""),
            millis -> {
              throw new InterruptedException("interrupted");
            });
    try {
      DatabricksException error =
          assertThrows(
              DatabricksException.class,
              () -> client.closeStatement(StatementId.deserialize("stmt")));

      // Same exception as main's SDK backoff.
      assertEquals("Current thread was interrupted", error.getMessage());
      assertInstanceOf(InterruptedException.class, error.getCause());
      assertTrue(Thread.currentThread().isInterrupted(), "interrupt status is kept");
      assertEquals(1, requests(statement));
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void exhaustedNetworkRetriesKeepTheSdkException() throws Exception {
    server.stubFor(
        any(urlPathEqualTo(STATUS)).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));

    DatabricksSQLException error =
        assertThrows(
            DatabricksSQLException.class,
            () -> client("").checkStatementAlive(StatementId.deserialize("stmt")));

    assertExponentialSleeps(5);
    // Main's SDK raised DatabricksException once its I/O retries ran out; the type is kept.
    DatabricksException exhausted = assertInstanceOf(DatabricksException.class, error.getCause());
    assertTrue(exhausted.getMessage().contains("failed after 6 attempts"), exhausted.getMessage());
    assertEquals(
        523, assertInstanceOf(DatabricksError.class, exhausted.getCause()).getStatusCode());
  }

  @Test
  void untaggedRequestsKeepSdkRetries() throws Exception {
    respondInOrder(STATUS, status(503), json("{\"statement_id\":\"stmt\"}"));
    ApiClient apiClient =
        DatabricksSdkClient.buildApiClient(
            config, null, true, SqlRetryPolicy.from(context("")), sleeps::add);

    StatementResponse response =
        apiClient.execute(new Request(Request.GET, STATUS), StatementResponse.class);

    assertEquals("stmt", response.getStatementId());
    assertEquals(2, requests(STATUS), "the SDK retried its own request");
    assertTrue(sleeps.isEmpty(), "the SQL policy did not handle it");
  }

  @Test
  void retriedRequestsAreReauthenticated() throws Exception {
    AtomicInteger tokens = new AtomicInteger();
    config =
        new DatabricksConfig()
            .setHost(server.baseUrl())
            .setCredentialsProvider(
                new CredentialsProvider() {
                  @Override
                  public String authType() {
                    return "rotating-test-token";
                  }

                  @Override
                  public HeaderFactory configure(DatabricksConfig unused) {
                    return () ->
                        Collections.singletonMap(
                            "Authorization", "Bearer token-" + tokens.incrementAndGet());
                  }
                })
            .setHttpClient(new CommonsHttpClient.Builder().withTimeoutSeconds(30).build());
    respondInOrder(STATUS, status(503), json("{\"state\":\"RUNNING\"}"));

    client("").checkStatementAlive(StatementId.deserialize("stmt"));

    assertEquals(2, requests(STATUS));
    // The attempt that got the 503 came first; the one that got 200 is the retry.
    Map<Integer, String> tokenByStatus = new HashMap<>();
    for (ServeEvent event : server.getAllServeEvents()) {
      tokenByStatus.put(
          event.getResponse().getStatus(), event.getRequest().getHeader("Authorization"));
    }
    String first = tokenByStatus.get(503);
    String retried = tokenByStatus.get(200);
    assertNotEquals(first, retried, "the retry asked for a new token");
    assertEquals("Bearer token-" + tokens.get(), retried, "the retry carries the newest token");
  }
}
