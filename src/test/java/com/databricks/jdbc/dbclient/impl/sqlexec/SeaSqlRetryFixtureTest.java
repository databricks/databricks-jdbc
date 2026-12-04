package com.databricks.jdbc.dbclient.impl.sqlexec;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.request;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.impl.DatabricksConnection;
import com.databricks.jdbc.api.impl.DatabricksConnectionContext;
import com.databricks.jdbc.api.impl.ImmutableSessionInfo;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.AllPurposeCluster;
import com.databricks.jdbc.common.IDatabricksComputeResource;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.dbclient.impl.PlaintextHttpServer;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.retry.SqlRequestType;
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
import com.databricks.sdk.core.http.HttpClient;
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
import java.util.stream.Stream;
import javax.net.ssl.SSLException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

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
  private static final String APC_CREATE_SESSION = "/api/2.0/sql/sessions/";
  private static final String SESSION = "/api/2.0/sql/sessions/s1";
  private static final String REALTIME_SESSION =
      "/api/2.0/sql/warehouses/" + WAREHOUSE_ID + "/sessions/s1";
  private static final String STATEMENTS = "/api/2.0/sql/statements/";
  private static final String STATEMENT = "/api/2.0/sql/statements/stmt";
  private static final String STATUS = "/api/2.0/sql/statements/stmt/status";
  private static final String CHUNK = "/api/2.0/sql/statements/stmt/result/chunks/0";
  private static final String CANCEL = "/api/2.0/sql/statements/stmt/cancel";
  private static final String POLLED_STATEMENT = "/api/2.0/sql/statements/st1";
  private static final String SUCCEEDED =
      "{\"statement_id\":\"st1\",\"status\":{\"state\":\"SUCCEEDED\"}}";
  private static final IDatabricksComputeResource WAREHOUSE = new Warehouse(WAREHOUSE_ID);
  private static final AllPurposeCluster APC =
      new AllPurposeCluster("9999999999999999", "0101-000000-abcdefgh");

  private final List<Long> sleeps = new ArrayList<>();
  private final List<Request> sent = new ArrayList<>();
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
            .setHttpClient(
                recording(new CommonsHttpClient.Builder().withTimeoutSeconds(30).build()));
  }

  @AfterEach
  void tearDown() {
    server.stop();
  }

  /** Records every request that reaches the SDK transport, as the SDK passed it on. */
  private HttpClient recording(HttpClient delegate) {
    return request -> {
      sent.add(request);
      return delegate.execute(request);
    };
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

  @ParameterizedTest(name = "HTTP {0}")
  @ValueSource(ints = {408, 502, 504, 503, 429})
  void createSessionRetriesGatewayErrors(int status) throws Exception {
    respondInOrder(CREATE_SESSION, status(status), sessionCreated());

    ImmutableSessionInfo session = client("").createSession(WAREHOUSE, null, null, null);

    assertEquals("s1", session.sessionId());
    assertEquals(2, requests(CREATE_SESSION), "HTTP " + status);
    assertExponentialSleeps(1);
  }

  static Stream<Arguments> createSessionRetrySettings() {
    return Stream.of(
        // URL parameters, HTTP status, Retry-After, requests sent
        Arguments.of("RateLimitRetry=0", 429, null, 1),
        Arguments.of("TemporarilyUnavailableRetry=0", 503, "1", 1),
        Arguments.of("TemporarilyUnavailableRetry=0", 503, null, 1),
        Arguments.of("TemporarilyUnavailableRetryTimeout=1", 502, null, 1),
        Arguments.of("", 502, null, 6));
  }

  @ParameterizedTest(name = "[{0}] HTTP {1} -> {3} request(s)")
  @MethodSource("createSessionRetrySettings")
  void createSessionFollowsTheUrlRetrySettings(
      String parameters, int status, String retryAfter, int expectedRequests) throws Exception {
    ResponseDefinitionBuilder response = status(status);
    if (retryAfter != null) {
      response = response.withHeader("Retry-After", retryAfter);
    }
    server.stubFor(any(urlPathEqualTo(CREATE_SESSION)).willReturn(response));
    DatabricksSdkClient client = client(context(parameters), sleeps::add);

    assertThrows(Exception.class, () -> client.createSession(WAREHOUSE, null, null, null));

    assertEquals(expectedRequests, requests(CREATE_SESSION));
  }

  static Stream<Arguments> executeStatementRetrySettings() {
    return Stream.of(
        // URL parameters, requests sent, whether the INSERT succeeds
        Arguments.of("", 1, false),
        Arguments.of("ApiRetriableHttpCodes=500;ApiRetryTimeout=1", 1, false),
        Arguments.of("ApiRetriableHttpCodes=500;ApiRetryTimeout=5", 2, true),
        Arguments.of("ApiRetriableHttpCodes=500", 2, true));
  }

  @ParameterizedTest(name = "[{0}] -> {1} request(s)")
  @MethodSource("executeStatementRetrySettings")
  void nonIdempotentExecuteStatementRetriesOnlyTheConfiguredCodes(
      String parameters, int expectedRequests, boolean succeeds) throws Exception {
    respondInOrder(CREATE_SESSION, sessionCreated());
    respondInOrder(STATEMENTS, status(500), json(SUCCEEDED));
    DatabricksSdkClient client = client(parameters);
    DatabricksConnection connection = new DatabricksConnection(context(parameters), client);
    connection.open();
    Executable insert =
        () ->
            client.executeStatement(
                "INSERT INTO t VALUES (1)",
                WAREHOUSE,
                new HashMap<>(),
                StatementType.UPDATE,
                connection.getSession(),
                null,
                null);

    if (succeeds) {
      assertDoesNotThrow(insert);
    } else {
      assertThrows(Exception.class, insert);
    }
    assertEquals(expectedRequests, requests(STATEMENTS));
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

  @ParameterizedTest(name = "RateLimitRetryTimeout={0} s")
  @CsvSource({"1, 1", "5, 2"})
  void longerRateLimitBudgetAllowsMoreCreateSessionAttempts(int budget, int expectedRequests)
      throws Exception {
    server.stubFor(any(urlPathEqualTo(CREATE_SESSION)).willReturn(status(429)));
    DatabricksSdkClient client = client(context("RateLimitRetryTimeout=" + budget), Thread::sleep);

    DatabricksException error =
        assertThrows(
            DatabricksException.class, () -> client.createSession(WAREHOUSE, null, null, null));
    // Main's SDK raised DatabricksException once its 429 retries ran out; the type is kept.
    assertEquals(429, assertInstanceOf(DatabricksError.class, error.getCause()).getStatusCode());
    assertEquals(
        expectedRequests,
        requests(CREATE_SESSION),
        budget == 1 ? "1 s cannot fit the first 2 s backoff" : "5 s fits one retry");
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
  void tlsToAPlaintextPortFailsOnTheFirstAttempt() throws Exception {
    try (PlaintextHttpServer plaintext = new PlaintextHttpServer()) {
      config =
          new DatabricksConfig()
              .setHost(plaintext.httpsBaseUrl())
              .setAuthType("pat")
              .setToken("token")
              .setHttpClient(
                  recording(new CommonsHttpClient.Builder().withTimeoutSeconds(30).build()));

      DatabricksSQLException error =
          assertThrows(
              DatabricksSQLException.class,
              () -> client("").checkStatementAlive(StatementId.deserialize("stmt")));

      assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
      // The status poll is sent once. The SDK's own OIDC discovery request also reaches the port;
      // each send is one connection, so nothing below the policy re-sent either.
      assertEquals(
          1, sent.stream().filter(r -> r instanceof SeaRetryingHttpClient.SqlRequest).count());
      assertEquals(sent.size(), plaintext.connections());
      Throwable cause = error;
      while (cause != null && !(cause instanceof SSLException)) {
        cause = cause.getCause();
      }
      assertInstanceOf(SSLException.class, cause, "no SSLException in " + error);
    }
  }

  @Test
  void slowFailedAttemptCountsTowardTheUnavailableBudget() throws Exception {
    // The 2 s attempt plus a wait of about 2.1 s exceeds the 3 s budget.
    server.stubFor(
        any(urlPathEqualTo(CREATE_SESSION)).willReturn(status(502).withFixedDelay(2_000)));
    DatabricksSdkClient client =
        client(context("TemporarilyUnavailableRetryTimeout=3"), sleeps::add);

    assertThrows(
        DatabricksSQLException.class, () -> client.createSession(WAREHOUSE, null, null, null));

    assertEquals(1, requests(CREATE_SESSION));
    assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
  }

  @Test
  void exhaustedGatewayRetriesRaiseConnectionError() throws Exception {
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

  /** SDK call site, its stubs, the request it sends and the type the request must carry. */
  @FunctionalInterface
  private interface SqlCall {
    void run(WireMockServer server, DatabricksSdkClient client) throws Exception;
  }

  private static void stub(WireMockServer server, String method, String path, String body) {
    server.stubFor(request(method, urlPathEqualTo(path)).willReturn(json(body)));
  }

  private static ImmutableSessionInfo sessionInfo(
      IDatabricksComputeResource compute, boolean realtime) {
    return ImmutableSessionInfo.builder()
        .computeResource(compute)
        .sessionId("s1")
        .realtimeSession(realtime)
        .build();
  }

  private static IDatabricksSession session(IDatabricksComputeResource compute) throws Exception {
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn("s1");
    when(session.getSessionInfo()).thenReturn(sessionInfo(compute, false));
    when(session.getComputeResource()).thenReturn(compute);
    // The result set built after the call reads the connection's settings.
    when(session.getConnectionContext()).thenReturn(context(""));
    return session;
  }

  private static Arguments callSite(
      String name, String method, String path, SqlRequestType type, SqlCall call) {
    return Arguments.of(name, method, path, type, call);
  }

  static Stream<Arguments> sqlCallSites() {
    return Stream.of(
        callSite(
            "createSession on a warehouse",
            "POST",
            CREATE_SESSION,
            SqlRequestType.CREATE_SESSION,
            (server, client) -> {
              stub(server, "POST", CREATE_SESSION, "{\"session_id\":\"s1\"}");
              client.createSession(WAREHOUSE, null, null, null);
            }),
        callSite(
            "createSession on an all-purpose cluster",
            "POST",
            APC_CREATE_SESSION,
            SqlRequestType.CREATE_SESSION,
            (server, client) -> {
              stub(server, "POST", APC_CREATE_SESSION, "{\"session_id\":\"s1\"}");
              client.createSession(APC, null, null, null);
            }),
        callSite(
            "deleteSession on a warehouse",
            "DELETE",
            SESSION,
            SqlRequestType.CLOSE_SESSION,
            (server, client) -> {
              stub(server, "DELETE", SESSION, "{}");
              client.deleteSession(sessionInfo(WAREHOUSE, false));
            }),
        callSite(
            "deleteSession on an all-purpose cluster",
            "DELETE",
            SESSION,
            SqlRequestType.CLOSE_SESSION,
            (server, client) -> {
              stub(server, "DELETE", SESSION, "{}");
              client.deleteSession(sessionInfo(APC, false));
            }),
        callSite(
            "deleteSession on a realtime warehouse session",
            "DELETE",
            REALTIME_SESSION,
            SqlRequestType.CLOSE_SESSION,
            (server, client) -> {
              stub(server, "DELETE", REALTIME_SESSION, "{}");
              client.deleteSession(sessionInfo(WAREHOUSE, true));
            }),
        callSite(
            "sync executeStatement on a warehouse",
            "POST",
            STATEMENTS,
            SqlRequestType.EXECUTE_STATEMENT,
            (server, client) -> {
              stub(server, "POST", STATEMENTS, SUCCEEDED);
              client.executeStatement(
                  "SELECT 1",
                  WAREHOUSE,
                  new HashMap<>(),
                  StatementType.QUERY,
                  session(WAREHOUSE),
                  null,
                  null);
            }),
        callSite(
            "sync metadata query on a warehouse",
            "POST",
            STATEMENTS,
            SqlRequestType.EXECUTE_METADATA_QUERY,
            (server, client) -> {
              stub(server, "POST", STATEMENTS, SUCCEEDED);
              client.executeStatement(
                  "SHOW CATALOGS",
                  WAREHOUSE,
                  new HashMap<>(),
                  StatementType.METADATA,
                  session(WAREHOUSE),
                  null,
                  null);
            }),
        callSite(
            "sync executeStatement on an all-purpose cluster",
            "POST",
            STATEMENTS,
            SqlRequestType.EXECUTE_STATEMENT,
            (server, client) -> {
              stub(server, "POST", STATEMENTS, SUCCEEDED);
              client.executeStatement(
                  "SELECT 1", APC, new HashMap<>(), StatementType.QUERY, session(APC), null, null);
            }),
        callSite(
            "sync metadata query on an all-purpose cluster",
            "POST",
            STATEMENTS,
            SqlRequestType.EXECUTE_METADATA_QUERY,
            (server, client) -> {
              stub(server, "POST", STATEMENTS, SUCCEEDED);
              client.executeStatement(
                  "SHOW CATALOGS",
                  APC,
                  new HashMap<>(),
                  StatementType.METADATA,
                  session(APC),
                  null,
                  null);
            }),
        callSite(
            "async executeStatement on a warehouse",
            "POST",
            STATEMENTS,
            SqlRequestType.EXECUTE_STATEMENT,
            (server, client) -> {
              stub(
                  server,
                  "POST",
                  STATEMENTS,
                  "{\"statement_id\":\"st1\",\"status\":{\"state\":\"PENDING\"}}");
              client.executeStatementAsync(
                  "SELECT 1", WAREHOUSE, new HashMap<>(), session(WAREHOUSE), null);
            }),
        callSite(
            "async executeStatement on an all-purpose cluster",
            "POST",
            STATEMENTS,
            SqlRequestType.EXECUTE_STATEMENT,
            (server, client) -> {
              stub(
                  server,
                  "POST",
                  STATEMENTS,
                  "{\"statement_id\":\"st1\",\"status\":{\"state\":\"PENDING\"}}");
              client.executeStatementAsync("SELECT 1", APC, new HashMap<>(), session(APC), null);
            }),
        callSite(
            "execute poll on a warehouse",
            "GET",
            POLLED_STATEMENT,
            SqlRequestType.GET_STATEMENT_STATUS,
            (server, client) -> {
              stub(
                  server,
                  "POST",
                  STATEMENTS,
                  "{\"statement_id\":\"st1\",\"status\":{\"state\":\"RUNNING\"}}");
              stub(server, "GET", POLLED_STATEMENT, SUCCEEDED);
              client.executeStatement(
                  "SELECT 1",
                  WAREHOUSE,
                  new HashMap<>(),
                  StatementType.QUERY,
                  session(WAREHOUSE),
                  null,
                  null);
            }),
        callSite(
            "execute poll on an all-purpose cluster",
            "GET",
            POLLED_STATEMENT,
            SqlRequestType.GET_STATEMENT_STATUS,
            (server, client) -> {
              stub(
                  server,
                  "POST",
                  STATEMENTS,
                  "{\"statement_id\":\"st1\",\"status\":{\"state\":\"RUNNING\"}}");
              stub(server, "GET", POLLED_STATEMENT, SUCCEEDED);
              client.executeStatement(
                  "SELECT 1", APC, new HashMap<>(), StatementType.QUERY, session(APC), null, null);
            }),
        callSite(
            "getStatementResult on a warehouse",
            "GET",
            STATEMENT,
            SqlRequestType.GET_STATEMENT_STATUS,
            (server, client) -> {
              stub(server, "GET", STATEMENT, SUCCEEDED);
              client.getStatementResult(StatementId.deserialize("stmt"), session(WAREHOUSE), null);
            }),
        callSite(
            "getStatementResult on an all-purpose cluster",
            "GET",
            STATEMENT,
            SqlRequestType.GET_STATEMENT_STATUS,
            (server, client) -> {
              stub(server, "GET", STATEMENT, SUCCEEDED);
              client.getStatementResult(
                  StatementId.forAllPurposeCluster("stmt", APC), session(APC), null);
            }),
        callSite(
            "checkStatementAlive on a warehouse",
            "GET",
            STATUS,
            SqlRequestType.GET_STATEMENT_STATUS,
            (server, client) -> {
              stub(server, "GET", STATUS, "{\"state\":\"RUNNING\"}");
              client.checkStatementAlive(StatementId.deserialize("stmt"));
            }),
        callSite(
            "checkStatementAlive on an all-purpose cluster",
            "GET",
            STATUS,
            SqlRequestType.GET_STATEMENT_STATUS,
            (server, client) -> {
              stub(server, "GET", STATUS, "{\"state\":\"RUNNING\"}");
              client.checkStatementAlive(StatementId.forAllPurposeCluster("stmt", APC));
            }),
        callSite(
            "getResultChunks on a warehouse",
            "GET",
            CHUNK,
            SqlRequestType.GET_RESULT_CHUNKS,
            (server, client) -> {
              stub(server, "GET", CHUNK, "{}");
              client.getResultChunks(StatementId.deserialize("stmt"), 0, 0);
            }),
        callSite(
            "getResultChunks on an all-purpose cluster",
            "GET",
            CHUNK,
            SqlRequestType.GET_RESULT_CHUNKS,
            (server, client) -> {
              stub(server, "GET", CHUNK, "{}");
              client.getResultChunks(StatementId.forAllPurposeCluster("stmt", APC), 0, 0);
            }),
        callSite(
            "chunk data fetch on a warehouse",
            "GET",
            CHUNK,
            SqlRequestType.GET_RESULT_CHUNKS,
            (server, client) -> {
              stub(server, "GET", CHUNK, "{}");
              client.getResultChunksData(StatementId.deserialize("stmt"), 0);
            }),
        callSite(
            "chunk data fetch on an all-purpose cluster",
            "GET",
            CHUNK,
            SqlRequestType.GET_RESULT_CHUNKS,
            (server, client) -> {
              stub(server, "GET", CHUNK, "{}");
              client.getResultChunksData(StatementId.forAllPurposeCluster("stmt", APC), 0);
            }),
        callSite(
            "closeStatement on a warehouse",
            "DELETE",
            STATEMENT,
            SqlRequestType.CLOSE_STATEMENT,
            (server, client) -> {
              stub(server, "DELETE", STATEMENT, "{}");
              client.closeStatement(StatementId.deserialize("stmt"));
            }),
        callSite(
            "closeStatement on an all-purpose cluster",
            "DELETE",
            STATEMENT,
            SqlRequestType.CLOSE_STATEMENT,
            (server, client) -> {
              stub(server, "DELETE", STATEMENT, "{}");
              client.closeStatement(StatementId.forAllPurposeCluster("stmt", APC));
            }),
        callSite(
            "cancelStatement on a warehouse",
            "POST",
            CANCEL,
            SqlRequestType.CANCEL_STATEMENT,
            (server, client) -> {
              stub(server, "POST", CANCEL, "{}");
              client.cancelStatement(StatementId.deserialize("stmt"));
            }),
        callSite(
            "cancelStatement on an all-purpose cluster",
            "POST",
            CANCEL,
            SqlRequestType.CANCEL_STATEMENT,
            (server, client) -> {
              stub(server, "POST", CANCEL, "{}");
              client.cancelStatement(StatementId.forAllPurposeCluster("stmt", APC));
            }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("sqlCallSites")
  void everySqlCallSiteTagsItsRequestType(
      String name, String method, String path, SqlRequestType type, SqlCall call) throws Exception {
    call.run(server, client(""));

    Request request =
        sent.stream()
            .filter(r -> method.equals(r.getMethod()) && path.equals(r.getUri().getPath()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no " + method + " " + path + " was sent"));
    assertEquals(type, assertInstanceOf(SeaRetryingHttpClient.SqlRequest.class, request).type);
  }

  @Test
  void persistentEmptyResponsesOnAStatusPollAreSentUpToTwentyFourTimes() throws Exception {
    server.stubFor(
        any(urlPathEqualTo(STATUS)).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));

    assertThrows(
        DatabricksSQLException.class,
        () -> client("").checkStatementAlive(StatementId.deserialize("stmt")));

    // 6 policy attempts; Apache's default I/O retry re-sends each GET up to 3 times.
    assertEquals(24, requests(STATUS));
    assertEquals(5, sleeps.size());
  }

  @Test
  void persistentEmptyResponsesOnACloseAreSentAtMostTwelveTimes() throws Exception {
    server.stubFor(
        any(urlPathEqualTo(STATEMENT)).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));

    assertThrows(Exception.class, () -> client("").closeStatement(StatementId.deserialize("stmt")));

    // At most 2 retries, so at most 3 policy attempts; the second retry runs only if both jittered
    // waits fit the 5 s cleanup budget. Apache sends each DELETE attempt 4 times.
    int sends = requests(STATEMENT);
    assertTrue(sleeps.size() >= 1 && sleeps.size() <= 2, "sleeps " + sleeps);
    assertEquals(4 * (sleeps.size() + 1), sends, "sleeps " + sleeps);
    assertTrue(sends <= 12, "sent " + sends);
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
