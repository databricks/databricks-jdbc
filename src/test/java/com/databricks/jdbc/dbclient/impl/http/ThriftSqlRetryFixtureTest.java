package com.databricks.jdbc.dbclient.impl.http;

import static com.databricks.jdbc.TestConstants.WAREHOUSE_JDBC_URL;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.DEFAULT_HTTP_EXCEPTION_SQLSTATE;
import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.impl.DatabricksConnectionContextFactory;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.dbclient.impl.PlaintextHttpServer;
import com.databricks.jdbc.dbclient.impl.thrift.DatabricksHttpTTransport;
import com.databricks.jdbc.exception.DatabricksHttpException;
import com.databricks.jdbc.exception.DatabricksRetryHandlerException;
import com.databricks.jdbc.model.client.thrift.generated.TCLIService;
import com.databricks.jdbc.model.client.thrift.generated.TCloseOperationReq;
import com.databricks.jdbc.model.client.thrift.generated.TCloseOperationResp;
import com.databricks.jdbc.model.client.thrift.generated.TCloseSessionReq;
import com.databricks.jdbc.model.client.thrift.generated.TExecuteStatementReq;
import com.databricks.jdbc.model.client.thrift.generated.TExecuteStatementResp;
import com.databricks.jdbc.model.client.thrift.generated.TFetchOrientation;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsReq;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TGetOperationStatusReq;
import com.databricks.jdbc.model.client.thrift.generated.TGetOperationStatusResp;
import com.databricks.jdbc.model.client.thrift.generated.THandleIdentifier;
import com.databricks.jdbc.model.client.thrift.generated.TOpenSessionReq;
import com.databricks.jdbc.model.client.thrift.generated.TOpenSessionResp;
import com.databricks.jdbc.model.client.thrift.generated.TOperationHandle;
import com.databricks.jdbc.model.client.thrift.generated.TOperationState;
import com.databricks.jdbc.model.client.thrift.generated.TOperationType;
import com.databricks.jdbc.model.client.thrift.generated.TProtocolVersion;
import com.databricks.jdbc.model.client.thrift.generated.TSessionHandle;
import com.databricks.jdbc.model.client.thrift.generated.TStatus;
import com.databricks.jdbc.model.client.thrift.generated.TStatusCode;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.core.DatabricksConfig;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.http.Fault;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLException;
import org.apache.http.HttpRequestInterceptor;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.thrift.TBase;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TMessage;
import org.apache.thrift.protocol.TMessageType;
import org.apache.thrift.transport.TMemoryBuffer;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Thrift calls through the production retry handler wiring against a local HTTP server. */
class ThriftSqlRetryFixtureTest {
  private static final String PATH = "/cliservice";

  private final List<Long> sleeps = new ArrayList<>();
  // Transport failures thrown before a send reaches the server, one per attempt, in order.
  private final Deque<IOException> injectedFailures = new ArrayDeque<>();
  private final AtomicInteger sendAttempts = new AtomicInteger();
  private int socketTimeoutMillis;
  private boolean realSleeps;
  private boolean interruptSleeps;
  private WireMockServer server;
  private IDatabricksConnectionContext context;
  private DatabricksHttpClient httpClient;

  @BeforeEach
  void setUp() {
    server = new WireMockServer(wireMockConfig().dynamicPort());
    server.start();
    context = mock(IDatabricksConnectionContext.class);
    when(context.shouldRetryRateLimitError()).thenReturn(true);
    when(context.shouldRetryTemporarilyUnavailableError()).thenReturn(true);
    when(context.getRateLimitRetryTimeout()).thenReturn(120);
    when(context.getTemporarilyUnavailableRetryTimeout()).thenReturn(900);
    when(context.getApiRetryTimeout()).thenReturn(300);
    when(context.getApiRetriableHttpCodes()).thenReturn(Collections.emptySet());
    when(context.getCustomHeaders()).thenReturn(Collections.emptyMap());
    when(context.getConnectionUuid()).thenReturn("connection");
    httpClient = newHttpClient();
  }

  @AfterEach
  void tearDown() throws Exception {
    httpClient.close();
    server.stop();
  }

  /** Same handler wiring as DatabricksHttpClient#makeClosableHttpClient, minus real sleeps. */
  private DatabricksHttpClient newHttpClient() {
    DatabricksHttpRetryHandler handler =
        new DatabricksHttpRetryHandler(context) {
          @Override
          protected void sleepBeforeSqlRetry(long delayMillis) throws InterruptedException {
            sleeps.add(delayMillis);
            if (interruptSleeps) {
              Thread.currentThread().interrupt();
            }
            if (realSleeps || interruptSleeps) {
              super.sleepBeforeSqlRetry(delayMillis);
            }
          }
        };
    HttpClientBuilder builder =
        HttpClientBuilder.create()
            .setRetryHandler(handler)
            .addInterceptorFirst(handler)
            .addInterceptorLast(
                (HttpRequestInterceptor)
                    (request, httpContext) -> {
                      sendAttempts.incrementAndGet();
                      IOException failure = injectedFailures.poll();
                      if (failure != null) {
                        throw failure;
                      }
                    });
    if (socketTimeoutMillis > 0) {
      builder.setDefaultRequestConfig(
          RequestConfig.custom().setSocketTimeout(socketTimeoutMillis).build());
    }
    return new DatabricksHttpClient(builder.build(), null);
  }

  /** The handler builds its policy once, so a re-stubbed context needs a new client. */
  private void rebuildHttpClient() throws Exception {
    httpClient.close();
    httpClient = newHttpClient();
  }

  private TCLIService.Client thriftClient(String url) {
    DatabricksConfig config = mock(DatabricksConfig.class);
    when(config.authenticate()).thenReturn(Collections.emptyMap());
    DatabricksHttpTTransport transport =
        new DatabricksHttpTTransport(httpClient, url, config, context);
    return new TCLIService.Client(DatabricksHttpTTransport.newProtocol(transport));
  }

  private TCLIService.Client thriftClient() {
    return thriftClient(server.baseUrl() + PATH);
  }

  private void respondInOrder(ResponseDefinitionBuilder... responses) {
    String state = STARTED;
    for (int i = 0; i < responses.length; i++) {
      String next = i == responses.length - 1 ? state : "step-" + (i + 1);
      server.stubFor(
          post(urlEqualTo(PATH))
              .inScenario("sequence")
              .whenScenarioStateIs(state)
              .willReturn(responses[i])
              .willSetStateTo(next));
      state = next;
    }
  }

  private int requestCount() {
    return server.findAll(postRequestedFor(urlEqualTo(PATH))).size();
  }

  private static ResponseDefinitionBuilder status(int status) {
    return aResponse().withStatus(status);
  }

  private static ResponseDefinitionBuilder reply(String method, TBase<?, ?> result)
      throws Exception {
    TMemoryBuffer buffer = new TMemoryBuffer(256);
    TBinaryProtocol protocol = new TBinaryProtocol(buffer);
    protocol.writeMessageBegin(new TMessage(method, TMessageType.REPLY, 1));
    result.write(protocol);
    protocol.writeMessageEnd();
    return aResponse()
        .withStatus(200)
        .withHeader("Content-Type", "application/x-thrift")
        .withBody(Arrays.copyOf(buffer.getArray(), buffer.length()));
  }

  private static TStatus success() {
    return new TStatus(TStatusCode.SUCCESS_STATUS);
  }

  private static ResponseDefinitionBuilder executeStatementReply() throws Exception {
    return reply(
        "ExecuteStatement",
        new TCLIService.ExecuteStatement_result().setSuccess(new TExecuteStatementResp(success())));
  }

  /** An HTTP-date Retry-After about 10 s ahead; RFC 1123 has whole seconds, so 9-10 s remain. */
  private static String retryAfterInTenSeconds() {
    return ZonedDateTime.now(ZoneOffset.UTC)
        .plusSeconds(10)
        .format(DateTimeFormatter.RFC_1123_DATE_TIME);
  }

  private static THandleIdentifier handleId() {
    return new THandleIdentifier(ByteBuffer.wrap(new byte[16]), ByteBuffer.wrap(new byte[16]));
  }

  private static TOperationHandle operation() {
    return new TOperationHandle(handleId(), TOperationType.EXECUTE_STATEMENT, true);
  }

  private static TGetOperationStatusReq statusRequest() {
    return new TGetOperationStatusReq(operation());
  }

  private static TFetchResultsReq fetchRequest() {
    return new TFetchResultsReq(operation(), TFetchOrientation.FETCH_NEXT, 100);
  }

  private static TExecuteStatementReq executeRequest() {
    return new TExecuteStatementReq(new TSessionHandle(handleId()), "SELECT 1");
  }

  private static ResponseDefinitionBuilder statusReply() throws Exception {
    return reply(
        "GetOperationStatus",
        new TCLIService.GetOperationStatus_result()
            .setSuccess(
                new TGetOperationStatusResp(success())
                    .setOperationState(TOperationState.FINISHED_STATE)));
  }

  private static ResponseDefinitionBuilder openSessionReply() throws Exception {
    return reply(
        "OpenSession",
        new TCLIService.OpenSession_result()
            .setSuccess(
                new TOpenSessionResp(success(), TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V8)));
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
    respondInOrder(status(502), status(503), statusReply());

    TGetOperationStatusResp response = thriftClient().GetOperationStatus(statusRequest());

    assertEquals(TOperationState.FINISHED_STATE, response.getOperationState());
    assertEquals(3, requestCount());
    assertExponentialSleeps(2);
  }

  @ParameterizedTest(name = "HTTP {0}")
  @ValueSource(ints = {408, 429, 502, 503, 504})
  void openSessionRetriesGatewayAndRateLimitErrorsWithoutRetryAfter(int status) throws Exception {
    respondInOrder(status(status), openSessionReply());

    thriftClient().OpenSession(new TOpenSessionReq());

    assertEquals(2, requestCount(), "HTTP " + status);
    assertExponentialSleeps(1);
  }

  @Test
  void openSessionHonorsAnHttpDateRetryAfter() throws Exception {
    respondInOrder(
        status(503).withHeader("Retry-After", retryAfterInTenSeconds()), openSessionReply());

    thriftClient().OpenSession(new TOpenSessionReq());

    assertEquals(2, requestCount());
    assertEquals(1, sleeps.size());
    // The fallback backoff for a first retry is 2.1-2.5 s, so a wait of 8 s or more came from
    // the date: 9-10 s plus 5-25% jitter.
    assertTrue(sleeps.get(0) >= 8_000 && sleeps.get(0) <= 12_500, "sleeps " + sleeps);
  }

  @Test
  void executeStatementRetries503WithAnHttpDateRetryAfter() throws Exception {
    respondInOrder(
        status(503).withHeader("Retry-After", retryAfterInTenSeconds()), executeStatementReply());

    thriftClient().ExecuteStatement(executeRequest());

    assertEquals(2, requestCount());
    assertEquals(1, sleeps.size());
    assertTrue(sleeps.get(0) >= 8_000 && sleeps.get(0) <= 12_500, "sleeps " + sleeps);
  }

  @Test
  void executeStatementDoesNotRetry503WithoutRetryAfter() {
    respondInOrder(status(503), status(200));

    TTransportException error =
        assertThrows(
            TTransportException.class, () -> thriftClient().ExecuteStatement(executeRequest()));

    assertEquals(1, requestCount());
    assertEquals(Collections.emptyList(), sleeps);
    // Same error as main, which also intercepted the 503 without retrying it.
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), cause.getSQLState());
    assertEquals(1019, DatabricksDriverErrorCode.valueOf(cause.getSQLState()).getCode());
    assertEquals(
        503,
        assertInstanceOf(DatabricksRetryHandlerException.class, cause.getCause()).getErrCode());
  }

  @Test
  void executeStatementRetries503WithRetryAfterAnd429() throws Exception {
    respondInOrder(
        status(503).withHeader("Retry-After", "1"),
        status(429),
        reply(
            "ExecuteStatement",
            new TCLIService.ExecuteStatement_result()
                .setSuccess(new TExecuteStatementResp(success()))));

    thriftClient().ExecuteStatement(executeRequest());

    assertEquals(3, requestCount());
    assertEquals(2, sleeps.size());
    assertTrue(sleeps.get(0) >= 1_050 && sleeps.get(0) <= 1_250, "Retry-After 1 s: " + sleeps);
    assertTrue(sleeps.get(1) >= 4_200 && sleeps.get(1) <= 5_000, "second backoff: " + sleeps);
  }

  @Test
  void fetchResultsDoesNotRetryAnIoErrorAfterTheRequestWasSent() {
    respondInOrder(aResponse().withFault(Fault.EMPTY_RESPONSE), status(200));

    TTransportException error =
        assertThrows(TTransportException.class, () -> thriftClient().FetchResults(fetchRequest()));

    assertEquals(1, requestCount());
    assertEquals(Collections.emptyList(), sleeps);
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DEFAULT_HTTP_EXCEPTION_SQLSTATE, cause.getSQLState());
  }

  @Test
  void statusPollRetriesAnEmptyResponse() throws Exception {
    respondInOrder(aResponse().withFault(Fault.EMPTY_RESPONSE), statusReply());

    thriftClient().GetOperationStatus(statusRequest());

    assertEquals(2, requestCount());
    assertExponentialSleeps(1);
  }

  @Test
  void fetchResultsRetriesConnectFailures() throws Exception {
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      closedPort = socket.getLocalPort();
    }
    TTransportException error =
        assertThrows(
            TTransportException.class,
            () ->
                thriftClient("http://localhost:" + closedPort + PATH).FetchResults(fetchRequest()));

    assertExponentialSleeps(5);
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DEFAULT_HTTP_EXCEPTION_SQLSTATE, cause.getSQLState());
  }

  @Test
  void exhaustedGatewayRetriesSurfaceTheHttpError() {
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(502)));

    TTransportException error =
        assertThrows(
            TTransportException.class, () -> thriftClient().OpenSession(new TOpenSessionReq()));

    assertEquals(6, requestCount(), "1 attempt + 5 retries");
    assertExponentialSleeps(5);
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DEFAULT_HTTP_EXCEPTION_SQLSTATE, cause.getSQLState());
    assertTrue(cause.getMessage().contains("502"), cause.getMessage());
  }

  @Test
  void exhaustedUnavailableBudgetRaisesRetryFailure() throws Exception {
    when(context.getTemporarilyUnavailableRetryTimeout()).thenReturn(1);
    rebuildHttpClient();
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(503).withHeader("Retry-After", "1")));

    TTransportException error =
        assertThrows(
            TTransportException.class, () -> thriftClient().OpenSession(new TOpenSessionReq()));

    // Retry-After 1 s plus jitter does not fit a 1 s budget.
    assertEquals(1, requestCount());
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), cause.getSQLState());
    assertEquals(
        503,
        assertInstanceOf(DatabricksRetryHandlerException.class, cause.getCause()).getErrCode());
  }

  @Test
  void unclassifiedRequestsKeepTheLegacyPolicy() throws Exception {
    // CloudFetch, auth and feature-flag requests share this client without a SQL request type.
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(502)));
    try (CloseableHttpResponse response =
        httpClient.execute(new HttpPost(server.baseUrl() + PATH))) {
      assertEquals(502, response.getStatusLine().getStatusCode());
    }
    server.resetAll();
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(503)));
    assertThrows(
        DatabricksHttpException.class,
        () -> httpClient.execute(new HttpPost(server.baseUrl() + PATH)));
    assertEquals(1, requestCount());
    assertEquals(Collections.emptyList(), sleeps);
  }

  @Test
  void fetchResponseIsReadAfterRetry() throws Exception {
    respondInOrder(
        status(429),
        reply(
            "FetchResults",
            new TCLIService.FetchResults_result()
                .setSuccess(new TFetchResultsResp(success()).setHasMoreRows(false))));

    TFetchResultsResp response = thriftClient().FetchResults(fetchRequest());

    assertEquals(TStatusCode.SUCCESS_STATUS, response.getStatus().getStatusCode());
    assertEquals(2, requestCount());
  }

  @Test
  void rateLimitAfterUnavailableWaitsGetsItsOwnBudget() throws Exception {
    realSleeps = true;
    when(context.getRateLimitRetryTimeout()).thenReturn(2);
    rebuildHttpClient();
    respondInOrder(
        status(503).withHeader("Retry-After", "1"),
        status(503).withHeader("Retry-After", "1"),
        status(429).withHeader("Retry-After", "1"),
        openSessionReply());

    thriftClient().OpenSession(new TOpenSessionReq());

    // About 2.2 s of 503 waits do not count against the 2 s rate-limit budget.
    assertEquals(4, requestCount());
  }

  @Test
  void closeOperationGivesUpWithinTheCleanupBudget() {
    realSleeps = true;
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(503)));

    long start = System.nanoTime();
    TTransportException error =
        assertThrows(
            TTransportException.class,
            () -> thriftClient().CloseOperation(new TCloseOperationReq(operation())));
    double elapsedSeconds = (System.nanoTime() - start) / 1e9;

    int requests = requestCount();
    assertTrue(requests >= 2 && requests <= 3, "at most 2 retries: " + requests);
    assertTrue(elapsedSeconds < 6, "about 5 s budget, took " + elapsedSeconds + " s");
    // Same error as main for a 503 that is not retried further.
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), cause.getSQLState());
  }

  @Test
  void closeOperationWaitsOutARetryAfterThatFitsTheCleanupBudget() throws Exception {
    realSleeps = true;
    respondInOrder(
        status(503).withHeader("Retry-After", "3"),
        reply(
            "CloseOperation",
            new TCLIService.CloseOperation_result()
                .setSuccess(new TCloseOperationResp(success()))));

    thriftClient().CloseOperation(new TCloseOperationReq(operation()));

    assertEquals(2, requestCount());
    assertEquals(1, sleeps.size());
    assertTrue(sleeps.get(0) >= 3_000, "no resend before Retry-After: " + sleeps);
  }

  @Test
  void closeOperationStopsWhenRetryAfterExceedsTheCleanupBudget() {
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(429).withHeader("Retry-After", "10")));

    TTransportException error =
        assertThrows(
            TTransportException.class,
            () -> thriftClient().CloseOperation(new TCloseOperationReq(operation())));

    assertEquals(1, requestCount(), "no early resend");
    assertTrue(sleeps.isEmpty(), "sleeps " + sleeps);
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), cause.getSQLState());
  }

  @Test
  void closeSessionGivesUpWithinTheCleanupBudget() {
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(503)));

    assertThrows(
        TTransportException.class,
        () -> thriftClient().CloseSession(new TCloseSessionReq(new TSessionHandle(handleId()))));

    assertTrue(requestCount() <= 3, "at most 2 retries: " + requestCount());
    assertTrue(sleeps.size() <= 2, "sleeps " + sleeps);
    assertTrue(sleeps.stream().mapToLong(Long::longValue).sum() <= 5_000, "sleeps " + sleeps);
    sleeps.forEach(sleep -> assertTrue(sleep <= 2_500, "wait capped at 2 s: " + sleeps));
  }

  @Test
  void statusPollStillRetriesFully() {
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(503)));

    assertThrows(
        TTransportException.class, () -> thriftClient().GetOperationStatus(statusRequest()));

    assertEquals(6, requestCount(), "1 attempt + 5 retries");
    assertExponentialSleeps(5);
  }

  @Test
  void interruptedBackoffRaisesThreadInterruptedError() {
    interruptSleeps = true;
    respondInOrder(status(502), status(200));
    try {
      TTransportException error =
          assertThrows(
              TTransportException.class, () -> thriftClient().GetOperationStatus(statusRequest()));

      assertTrue(Thread.currentThread().isInterrupted(), "interrupt status is kept");
      assertEquals(1, requestCount());
      DatabricksHttpException cause =
          assertInstanceOf(DatabricksHttpException.class, error.getCause());
      assertEquals(DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR.name(), cause.getSQLState());
      assertEquals(1014, DatabricksDriverErrorCode.valueOf(cause.getSQLState()).getCode());
      // As for other enum-coded driver errors, the vendor code comes from the cause chain.
      assertEquals(0, cause.getErrorCode());
      assertInstanceOf(InterruptedIOException.class, cause.getCause());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void exhaustedCustomCodeRetriesRaiseRetryFailure() throws Exception {
    when(context.getApiRetriableHttpCodes()).thenReturn(Set.of(500));
    when(context.getApiRetryTimeout()).thenReturn(1);
    rebuildHttpClient();
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(500)));

    TTransportException error =
        assertThrows(
            TTransportException.class, () -> thriftClient().ExecuteStatement(executeRequest()));

    // The first wait of about 2 s does not fit a 1 s ApiRetryTimeout.
    assertEquals(1, requestCount());
    DatabricksHttpException cause =
        assertInstanceOf(DatabricksHttpException.class, error.getCause());
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), cause.getSQLState());
    assertEquals(1019, DatabricksDriverErrorCode.valueOf(cause.getSQLState()).getCode());
    assertEquals(
        500,
        assertInstanceOf(DatabricksRetryHandlerException.class, cause.getCause()).getErrCode());
  }

  @Test
  void customCodeRetryFitsWithinTheApiRetryTimeout() throws Exception {
    when(context.getApiRetriableHttpCodes()).thenReturn(Set.of(500));
    when(context.getApiRetryTimeout()).thenReturn(5);
    rebuildHttpClient();
    respondInOrder(status(500), executeStatementReply());

    thriftClient().ExecuteStatement(executeRequest());

    assertEquals(2, requestCount());
    assertExponentialSleeps(1);
  }

  @Test
  void customCodeWaitsGrowBeyondTenSeconds() throws Exception {
    when(context.getApiRetriableHttpCodes()).thenReturn(Set.of(500));
    rebuildHttpClient();
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(500)));

    assertThrows(
        TTransportException.class, () -> thriftClient().ExecuteStatement(executeRequest()));

    // Waits double from 2 s, so the fourth retry waits about 16 s rather than the old 10 s cap.
    assertTrue(sleeps.size() >= 4, "sleeps " + sleeps);
    assertTrue(sleeps.get(3) > 10_000, "sleeps " + sleeps);
  }

  @Test
  void slowFailedAttemptCountsTowardTheUnavailableBudget() throws Exception {
    when(context.getTemporarilyUnavailableRetryTimeout()).thenReturn(3);
    rebuildHttpClient();
    // The 2 s attempt plus a wait of about 2.1 s exceeds the 3 s budget.
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(502).withFixedDelay(2_000)));

    assertThrows(
        TTransportException.class, () -> thriftClient().OpenSession(new TOpenSessionReq()));

    assertEquals(1, requestCount());
    assertEquals(Collections.emptyList(), sleeps);
  }

  @Test
  void unavailableBudgetBoundsNewlyRetriedGatewayErrors() throws Exception {
    when(context.getTemporarilyUnavailableRetryTimeout()).thenReturn(1);
    rebuildHttpClient();
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(502)));

    assertThrows(
        TTransportException.class, () -> thriftClient().OpenSession(new TOpenSessionReq()));

    // The first wait of about 2.1 s does not fit a 1 s budget.
    assertEquals(1, requestCount());
    assertEquals(Collections.emptyList(), sleeps);
  }

  @Test
  void temporarilyUnavailableRetryFlagFromTheUrlTurnsOff503Retries() throws Exception {
    context =
        DatabricksConnectionContextFactory.create(
            WAREHOUSE_JDBC_URL + ";TemporarilyUnavailableRetry=0", new Properties());
    rebuildHttpClient();
    server.stubFor(post(urlEqualTo(PATH)).willReturn(status(503).withHeader("Retry-After", "1")));

    assertThrows(
        TTransportException.class, () -> thriftClient().OpenSession(new TOpenSessionReq()));

    assertEquals(1, requestCount());
    assertEquals(Collections.emptyList(), sleeps);
  }

  @Test
  void responseBodyReadFailureIsNotRetried() {
    server.stubFor(
        post(urlEqualTo(PATH))
            .willReturn(
                aResponse()
                    .withStatus(200)
                    .withHeader("Content-Type", "application/x-thrift")
                    .withFault(Fault.MALFORMED_RESPONSE_CHUNK)));

    assertThrows(
        TTransportException.class, () -> thriftClient().GetOperationStatus(statusRequest()));

    assertEquals(1, requestCount());
    assertEquals(Collections.emptyList(), sleeps);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("com.databricks.jdbc.dbclient.impl.TlsFailureCases#cases")
  void tlsFailuresAreRetriedOnlyWhenThePeerClosedTheConnection(
      String name, boolean idempotent, IOException error, boolean retried) throws Exception {
    injectedFailures.add(error);
    server.stubFor(
        post(urlEqualTo(PATH)).willReturn(idempotent ? statusReply() : executeStatementReply()));
    Executable call =
        idempotent
            ? () -> thriftClient().GetOperationStatus(statusRequest())
            : () -> thriftClient().ExecuteStatement(executeRequest());

    if (retried) {
      assertDoesNotThrow(call, name);
    } else {
      assertThrows(TTransportException.class, call, name);
    }

    assertEquals(retried ? 2 : 1, sendAttempts.get(), name);
    assertEquals(retried ? 1 : 0, requestCount(), name);
    assertEquals(retried ? 1 : 0, sleeps.size(), name + " sleeps " + sleeps);
  }

  @Test
  void tlsToAPlaintextPortFailsOnTheFirstAttempt() throws Exception {
    try (PlaintextHttpServer plaintext = new PlaintextHttpServer()) {
      TTransportException error =
          assertThrows(
              TTransportException.class,
              () ->
                  thriftClient(plaintext.httpsBaseUrl() + PATH).OpenSession(new TOpenSessionReq()));

      assertEquals(1, plaintext.connections());
      assertEquals(1, sendAttempts.get());
      assertEquals(Collections.emptyList(), sleeps);
      // The transport reports the TLS error in its message rather than as a cause.
      assertTrue(
          error.getMessage().contains(SSLException.class.getName()), "no TLS error in " + error);
    }
  }

  // socket timeout in milliseconds, requests sent
  @ParameterizedTest(name = "socketTimeout {0} ms -> {1} request(s)")
  @CsvSource({"2500, 1", "300, 2"})
  void readTimeoutTimeCountsTowardTheUnavailableBudget(int socketTimeout, int expectedRequests)
      throws Exception {
    socketTimeoutMillis = socketTimeout;
    when(context.getTemporarilyUnavailableRetryTimeout()).thenReturn(4);
    rebuildHttpClient();
    respondInOrder(openSessionReply().withFixedDelay(3_000), openSessionReply());

    // A 2.5 s read timeout plus a wait of at least 2.1 s exceeds the 4 s budget; 0.3 s does not.
    Executable openSession = () -> thriftClient().OpenSession(new TOpenSessionReq());
    if (expectedRequests == 1) {
      assertThrows(TTransportException.class, openSession);
    } else {
      assertDoesNotThrow(openSession);
    }

    assertEquals(expectedRequests, requestCount());
  }
}
