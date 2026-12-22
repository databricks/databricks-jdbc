package com.databricks.jdbc.dbclient.impl.sqlexec;

import static com.databricks.jdbc.TestConstants.TEST_STRING;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.QUERY_EXECUTION_TIMEOUT_SQLSTATE;
import static com.databricks.jdbc.dbclient.impl.sqlexec.PathConstants.*;
import static com.databricks.jdbc.model.core.ColumnInfoTypeName.DECIMAL;
import static com.databricks.jdbc.model.core.ColumnInfoTypeName.INT;
import static com.databricks.jdbc.model.core.ColumnInfoTypeName.STRING;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.impl.*;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.AllPurposeCluster;
import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.common.DatabricksClientType;
import com.databricks.jdbc.common.IDatabricksComputeResource;
import com.databricks.jdbc.common.MetadataOperationType;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.common.safe.DatabricksDriverFeatureFlagsContextFactory;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.common.util.JsonUtil;
import com.databricks.jdbc.dbclient.impl.common.ConfiguratorUtilsTest;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.thrift.DatabricksThriftServiceClient;
import com.databricks.jdbc.exception.DatabricksRateLimitException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksTimeoutException;
import com.databricks.jdbc.log.LogCapture;
import com.databricks.jdbc.model.client.sqlexec.*;
import com.databricks.jdbc.model.client.sqlexec.ExecuteStatementRequest;
import com.databricks.jdbc.model.client.sqlexec.ExecuteStatementResponse;
import com.databricks.jdbc.model.client.thrift.generated.TProtocolVersion;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.Disposition;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.core.SessionVersion;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.core.ApiClient;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.core.commons.CommonsHttpClient;
import com.databricks.sdk.core.http.HttpClient;
import com.databricks.sdk.core.http.Request;
import com.databricks.sdk.core.http.Response;
import com.databricks.sdk.service.sql.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class DatabricksSdkClientTest {

  @ParameterizedTest
  @MethodSource({
    "com.databricks.jdbc.common.util.TemporalParameterTestData#values",
    "com.databricks.jdbc.common.util.TemporalParameterTestData#targetValues"
  })
  void testTemporalParameterWireValue(
      Object value, com.databricks.jdbc.model.core.ColumnInfoTypeName type, String expected)
      throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(context, statementExecutionService, apiClient);
    ImmutableSqlParameter parameter =
        ImmutableSqlParameter.builder().cardinal(1).type(type).value(value).build();
    BatchParameterSet snapshot = BatchParameterSet.from(Map.of(1, parameter));
    StatementParameterListItem result =
        databricksSdkClient.mapToParameterListItem(snapshot.getParameters().get(0));
    assertEquals(type.name(), result.getType());
    assertEquals(expected, result.getValue());
  }

  @Mock StatementExecutionService statementExecutionService;
  @Mock ApiClient apiClient;
  @Mock ResultData resultData;
  private static final String WAREHOUSE_ID = "99999999";
  private static final IDatabricksComputeResource warehouse = new Warehouse(WAREHOUSE_ID);
  private static final String CLUSTER_ID = "9999999999999999999";
  private static final IDatabricksComputeResource allPurposeCluster =
      new AllPurposeCluster("9999999999999999", CLUSTER_ID);
  // Reference to MetadataOperationType to ensure import is not removed
  private static final MetadataOperationType SAMPLE_OP_TYPE = MetadataOperationType.GET_CATALOGS;
  private static final String SESSION_ID = "session_id";
  private static final long INITIAL_SESSION_VERSION = 10L;
  private static final long UPDATED_SESSION_VERSION = 12L;
  private static final StatementId STATEMENT_ID = new StatementId("statementId");
  private static final String STATEMENT =
      "SELECT * FROM orders WHERE user_id = ? AND shard = ? AND region_code = ? AND namespace = ?";
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;";
  private static final String APC_JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;AuthMech=3;"
          + "httpPath=sql/protocolv1/o/9999999999999999/"
          + CLUSTER_ID
          + ";UseThriftClient=0;";
  private static final String DEFAULT_KEYSTORE_PASSWORD = "changeit";

  private static final Map<Integer, ImmutableSqlParameter> sqlParams =
      new HashMap<>() {
        {
          put(1, getSqlParam(1, 100, DatabricksTypeUtil.BIGINT));
          put(2, getSqlParam(2, (short) 10, DatabricksTypeUtil.SMALLINT));
          put(3, getSqlParam(3, (byte) 15, DatabricksTypeUtil.TINYINT));
          put(4, getSqlParam(4, "value", DatabricksTypeUtil.STRING));
        }
      };

  private static SessionVersion sessionVersion(long versionId) {
    return new SessionVersion().setVersionId(versionId);
  }

  private static CreateSessionResponse createSessionResponse() {
    return new CreateSessionResponse()
        .setSessionId(SESSION_ID)
        .setSessionVersion(sessionVersion(INITIAL_SESSION_VERSION));
  }

  private void setupSessionMocks() throws IOException {
    CreateSessionResponse response = createSessionResponse();
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(response);
  }

  private void useRealJsonSerialization() throws IOException {
    ApiClient serializer = new ApiClient();
    when(apiClient.serialize(any()))
        .thenAnswer(invocation -> serializer.serialize(invocation.getArgument(0)));
  }

  private void setupClientMocks(boolean includeResults, boolean async) throws IOException {
    setupClientMocks(includeResults, async, new ArrayList<>(), null, null, null);
  }

  private void setupClientMocks(
      boolean includeResults,
      boolean async,
      List<ColumnInfo> manifestColumns,
      Boolean isNativeMetadataResult)
      throws IOException {
    setupClientMocks(includeResults, async, manifestColumns, isNativeMetadataResult, null, null);
  }

  private void setupClientMocks(
      boolean includeResults,
      boolean async,
      Long initialSessionVersionId,
      Long statementSessionVersionId)
      throws IOException {
    setupClientMocks(
        includeResults,
        async,
        new ArrayList<>(),
        null,
        initialSessionVersionId,
        statementSessionVersionId);
  }

  private void setupClientMocks(
      boolean includeResults,
      boolean async,
      List<ColumnInfo> manifestColumns,
      Boolean isNativeMetadataResult,
      Long initialSessionVersionId,
      Long statementSessionVersionId)
      throws IOException {
    List<StatementParameterListItem> params =
        new ArrayList<>() {
          {
            add(getParam("LONG", "100", 1));
            add(getParam("SHORT", "10", 2));
            add(getParam("SHORT", "15", 3));
            add(getParam("STRING", "value", 4));
          }
        };

    StatementStatus statementStatus = new StatementStatus().setState(StatementState.SUCCEEDED);
    if (statementSessionVersionId != null) {
      statementStatus.setSessionVersion(sessionVersion(statementSessionVersionId));
    }
    ExecuteStatementRequest executeStatementRequest =
        new ExecuteStatementRequest()
            .setSessionId(SESSION_ID)
            .setWarehouseId(WAREHOUSE_ID)
            .setStatement(STATEMENT)
            .setDisposition(Disposition.INLINE_OR_EXTERNAL_LINKS)
            .setFormat(Format.ARROW_STREAM)
            .setRowLimit(100L)
            .setParameters(params);
    if (async) {
      executeStatementRequest.setWaitTimeout("0s");
    } else {
      executeStatementRequest
          .setWaitTimeout("10s")
          .setOnWaitTimeout(ExecuteStatementRequestOnWaitTimeout.CONTINUE);
    }
    ExecuteStatementResponse response =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(statementStatus);
    if (includeResults) {
      response
          .setResult(resultData)
          .setManifest(
              new ResultManifest()
                  .setFormat(Format.JSON_ARRAY)
                  .setSchema(
                      new ResultSchema()
                          .setColumns(manifestColumns)
                          .setColumnCount((long) manifestColumns.size()))
                  .setIsNativeMetadataResult(isNativeMetadataResult)
                  .setTotalRowCount(0L));
    }

    when(apiClient.execute(any(Request.class), any()))
        .thenAnswer(
            invocationOnMock -> {
              Request req = invocationOnMock.getArgument(0, Request.class);
              if (req.getUrl().equals(STATEMENT_PATH)) {
                return response;
              } else if (req.getUrl().equals(String.format(WAREHOUSE_SESSION_PATH, WAREHOUSE_ID))) {
                return initialSessionVersionId != null
                    ? new CreateSessionResponse()
                        .setSessionId(SESSION_ID)
                        .setSessionVersion(sessionVersion(initialSessionVersionId))
                    : new CreateSessionResponse().setSessionId(SESSION_ID);
              }
              return null;
            });
  }

  @Test
  public void testCreateSession() throws DatabricksSQLException, IOException {
    setupSessionMocks();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    ImmutableSessionInfo sessionInfo =
        databricksSdkClient.createSession(
            warehouse, "catalog", "schema", Map.of("timezone", "UTC"));
    assertEquals(sessionInfo.sessionId(), SESSION_ID);
    assertEquals(sessionInfo.computeResource(), warehouse);
    assertEquals(INITIAL_SESSION_VERSION, sessionInfo.sessionVersionId());
    assertFalse(sessionInfo.realtimeSession());
    verify(apiClient)
        .execute(
            argThat(
                req ->
                    req.getMethod().equals(Request.POST)
                        && req.getUrl()
                            .equals(String.format(WAREHOUSE_SESSION_PATH, WAREHOUSE_ID))),
            eq(CreateSessionResponse.class));
    verify(apiClient)
        .serialize(
            argThat(
                request ->
                    request instanceof CreateSessionRequest
                        && "FAST".equals(((CreateSessionRequest) request).getExecutionMode())
                        && ((CreateSessionRequest) request).getWarehouseId() == null
                        && "catalog".equals(((CreateSessionRequest) request).getCatalog())
                        && "schema".equals(((CreateSessionRequest) request).getSchema())
                        && Map.of("timezone", "UTC")
                            .equals(((CreateSessionRequest) request).getSessionConfigs())));
  }

  @ParameterizedTest
  @MethodSource("sessionRoutes")
  public void testSessionLifecycleWireContract(String realtimeHeader, boolean boundedSea)
      throws Exception {
    boolean realtime = realtimeHeader != null && "true".equalsIgnoreCase(realtimeHeader.trim());
    List<Request> sent = new ArrayList<>();
    HttpClient transport =
        request -> {
          String path = request.getUri().getPath();
          if (path.equals("/oidc/.well-known/oauth-authorization-server")) {
            return new Response(request, 200, "OK", Map.of(), "{}");
          }
          sent.add(request);
          if (path.equals(String.format(WAREHOUSE_SESSION_PATH, WAREHOUSE_ID))) {
            Map<String, List<String>> headers =
                realtimeHeader == null
                    ? Map.of()
                    : Map.of("X-Databricks-RT-Session", List.of(realtimeHeader));
            return new Response(
                request,
                200,
                "OK",
                headers,
                "{\"session_id\":\"session_id\",\"session_version\":{\"version_id\":10}}");
          }
          String body;
          if (Request.POST.equals(request.getMethod()) && !path.endsWith("/cancel")) {
            body = "{\"statement_id\":\"owned-statement\",\"status\":{\"state\":\"PENDING\"}}";
          } else if (path.endsWith("/status")) {
            body = "{\"state\":\"SUCCEEDED\"}";
          } else if (path.contains("/result/chunks/")) {
            body = "{\"external_links\":[]}";
          } else {
            body =
                "{\"statement_id\":\"owned-statement\",\"status\":{\"state\":\"SUCCEEDED\","
                    + "\"session_version\":{\"version_id\":12}}}";
          }
          return new Response(
              request,
              200,
              "OK",
              Map.of("X-Databricks-RT-Session", List.of(Boolean.toString(!realtime))),
              body);
        };
    DatabricksConfig config =
        new DatabricksConfig()
            .setHost("https://example.com")
            .setAuthType("pat")
            .setToken("test-token")
            .setHttpClient(transport);
    ApiClient realApiClient = DatabricksSdkClient.buildApiClient(config, null, true);
    Properties properties = new Properties();
    properties.setProperty("UseBoundedSeaApi", boundedSea ? "1" : "0");
    IDatabricksConnectionContext context = DatabricksConnectionContext.parse(JDBC_URL, properties);
    DatabricksSdkClient client =
        new DatabricksSdkClient(context, statementExecutionService, realApiClient);
    DatabricksConnection connection = new DatabricksConnection(context, client);
    connection.open();
    assertEquals(realtime, connection.getSession().getSessionInfo().realtimeSession());

    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setMaxRows(100);
    client.executeStatement(
        STATEMENT,
        warehouse,
        sqlParams,
        StatementType.QUERY,
        connection.getSession(),
        statement,
        null);
    client.executeStatementAsync(
        STATEMENT, warehouse, sqlParams, connection.getSession(), statement);
    StatementId owned = statement.getStatementId();
    client.checkStatementAlive(owned);
    client.getStatementResult(owned, connection.getSession(), statement);
    client.getResultChunks(owned, 0, 64);
    client.getResultChunksData(owned, 0, 32);
    client.cancelStatement(owned);
    client.closeStatement(owned);

    StatementId detached = StatementId.deserialize("detached-statement");
    client.checkStatementAlive(detached);
    client.getStatementResult(detached, connection.getSession(), statement);
    client.getResultChunks(detached, 0, 64);
    client.getResultChunksData(detached, 0, 32);
    client.cancelStatement(detached);
    client.closeStatement(detached);
    assertEquals(realtime, connection.getSession().getSessionInfo().realtimeSession());
    connection.close();

    assertEquals(
        17,
        sent.size(),
        () ->
            sent.stream()
                .map(Request::getRequestLine)
                .collect(java.util.stream.Collectors.joining("\n")));
    assertWireRequest(
        sent.get(0), Request.POST, String.format(WAREHOUSE_SESSION_PATH, WAREHOUSE_ID), Map.of());
    ObjectMapper mapper = new ObjectMapper();
    JsonNode createBody = mapper.readTree(sent.get(0).getBodyString());
    assertEquals("FAST", createBody.path("execution_mode").asText());
    assertFalse(createBody.has("warehouse_id"));
    String collectionPath =
        realtime
            ? String.format(WAREHOUSE_STATEMENT_PATH, WAREHOUSE_ID, SESSION_ID)
            : STATEMENT_PATH;
    for (int index : List.of(1, 3)) {
      Request execute = sent.get(index);
      assertWireRequest(execute, Request.POST, collectionPath, Map.of());
      JsonNode body = mapper.readTree(execute.getBodyString());
      assertEquals(!realtime, body.has("warehouse_id"));
      assertEquals(!realtime, body.has("session_id"));
      assertFalse(body.has("statement_id"));
      if (!realtime) {
        assertEquals(WAREHOUSE_ID, body.path("warehouse_id").asText());
        assertEquals(SESSION_ID, body.path("session_id").asText());
      }
      assertEquals(STATEMENT, body.path("statement").asText());
      assertEquals(index == 1 ? 10 : 12, body.path("session_version").path("version_id").asInt());
    }
    String ownedPath =
        realtime
            ? String.format(
                WAREHOUSE_STATEMENT_PATH_WITH_ID, WAREHOUSE_ID, SESSION_ID, "owned-statement")
            : String.format(STATEMENT_PATH_WITH_ID, "owned-statement");
    assertWireRequest(sent.get(2), Request.GET, ownedPath, Map.of());
    if (realtime) {
      assertNull(sent.get(2).getBodyString());
    } else {
      assertEquals(
          mapper.readTree(sent.get(1).getBodyString()),
          mapper.readTree(sent.get(2).getBodyString()));
    }
    assertStatementFollowUps(
        sent.subList(4, 10), ownedPath, "owned-statement", realtime, boundedSea);
    assertStatementFollowUps(
        sent.subList(10, 16),
        String.format(STATEMENT_PATH_WITH_ID, "detached-statement"),
        "detached-statement",
        false,
        boundedSea);
    assertWireRequest(
        sent.get(16),
        Request.DELETE,
        realtime
            ? String.format(WAREHOUSE_SESSION_PATH_WITH_ID, WAREHOUSE_ID, SESSION_ID)
            : String.format(SESSION_PATH_WITH_ID, SESSION_ID),
        realtime ? Map.of() : Map.of("warehouse_id", List.of(WAREHOUSE_ID)));
    assertNull(sent.get(16).getBodyString());
    for (Request request : sent) {
      assertTrue(
          request.getHeaders().keySet().stream()
              .map(name -> name.toLowerCase(Locale.ROOT))
              .noneMatch(
                  Set.of(
                          "x-databricks-rt-session",
                          "x-databricks-session-id",
                          "x-databricks-statement-id")
                      ::contains));
    }
  }

  private static void assertStatementFollowUps(
      List<Request> requests, String path, String id, boolean warehouseRoute, boolean boundedSea)
      throws IOException {
    assertWireRequest(requests.get(0), Request.GET, path + "/status", Map.of());
    assertNull(requests.get(0).getBodyString());
    assertWireRequest(requests.get(1), Request.GET, path, Map.of());
    assertWireRequest(
        requests.get(2),
        Request.GET,
        path + "/result/chunks/0",
        boundedSea ? Map.of("row_offset", List.of("64")) : Map.of());
    assertWireRequest(
        requests.get(3),
        Request.GET,
        path + "/result/chunks/0",
        boundedSea ? Map.of("row_offset", List.of("32")) : Map.of());
    assertWireRequest(requests.get(4), Request.POST, path + "/cancel", Map.of());
    assertWireRequest(requests.get(5), Request.DELETE, path, Map.of());
    ObjectMapper mapper = new ObjectMapper();
    for (int index = 1; index < requests.size(); index++) {
      String body = requests.get(index).getBodyString();
      if (warehouseRoute) {
        assertNull(body);
      } else {
        String expected = index >= 4 ? "{\"statementId\":\"" + id + "\"}" : "{}";
        assertEquals(mapper.readTree(expected), mapper.readTree(body));
      }
    }
  }

  private static Stream<Arguments> sessionRoutes() {
    return Stream.of(
        Arguments.of("true", false),
        Arguments.of("true", true),
        Arguments.of(" TrUe ", false),
        Arguments.of("false", true),
        Arguments.of("unexpected", false),
        Arguments.of(null, false));
  }

  private static void assertWireRequest(
      Request request, String method, String path, Map<String, List<String>> query) {
    assertEquals(method, request.getMethod());
    assertEquals(path, request.getUri().getPath());
    Set<String> expected = new TreeSet<>();
    query.forEach((name, values) -> values.forEach(value -> expected.add(name + "=" + value)));
    String rawQuery = request.getUri().getRawQuery();
    assertEquals(
        expected, rawQuery == null ? Set.of() : new TreeSet<>(Arrays.asList(rawQuery.split("&"))));
  }

  @Test
  public void testApcCreateAndDeleteSessionCarryBackendCompute()
      throws DatabricksSQLException, IOException {
    useRealJsonSerialization();
    setupSessionMocks();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    ImmutableSessionInfo sessionInfo =
        databricksSdkClient.createSession(allPurposeCluster, null, null, null);

    ArgumentCaptor<Request> createCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(createCaptor.capture(), eq(CreateSessionResponse.class));
    assertEquals(Request.POST, createCaptor.getValue().getMethod());
    assertApcComputeBody(createCaptor.getValue());
    clearInvocations(apiClient);

    databricksSdkClient.deleteSession(sessionInfo);

    ArgumentCaptor<Request> deleteCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(deleteCaptor.capture(), eq(Void.class));
    assertEquals(Request.DELETE, deleteCaptor.getValue().getMethod());
    assertBackendComputeQuery(deleteCaptor.getValue());
  }

  @Test
  public void testApcCreateSessionPersistsNegotiatedProtocolVersion() throws Exception {
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(
            createSessionResponse()
                .setNegotiatedProtocolVersion(
                    (long) TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V10.getValue()));
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    assertFalse(databricksSdkClient.supportsNativeParameterBatching(allPurposeCluster));

    databricksSdkClient.createSession(allPurposeCluster, null, null, null);

    assertTrue(databricksSdkClient.supportsNativeParameterBatching(allPurposeCluster));
  }

  @ParameterizedTest
  @CsvSource({",false", "42249,false", "42250,true", "42251,true"})
  public void testApcNativeBatchCapabilityRequiresV10(Long protocolVersion, boolean expected)
      throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    databricksSdkClient.setNegotiatedProtocolVersion(protocolVersion);

    assertEquals(expected, databricksSdkClient.supportsNativeParameterBatching(allPurposeCluster));
  }

  @Test
  public void testApcDeleteSessionCarriesBackendComputeOnHttpWire() throws Exception {
    AtomicReference<String> method = new AtomicReference<>();
    AtomicReference<String> rawQuery = new AtomicReference<>();
    AtomicReference<String> body = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          method.set(exchange.getRequestMethod());
          rawQuery.set(exchange.getRequestURI().getRawQuery());
          body.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    server.start();
    try {
      DatabricksConfig config =
          new DatabricksConfig()
              .setHost("http://127.0.0.1:" + server.getAddress().getPort())
              .setAuthType("pat")
              .setToken("test-token");
      config.setHttpClient(new CommonsHttpClient.Builder().withDatabricksConfig(config).build());
      ApiClient realApiClient = DatabricksSdkClient.buildApiClient(config, null, true);
      IDatabricksConnectionContext context =
          DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
      DatabricksSdkClient client =
          new DatabricksSdkClient(context, statementExecutionService, realApiClient);
      ImmutableSessionInfo sessionInfo =
          ImmutableSessionInfo.builder()
              .sessionId(SESSION_ID)
              .computeResource(allPurposeCluster)
              .build();

      client.deleteSession(sessionInfo);

      assertEquals(Request.DELETE, method.get());
      assertEquals("", body.get());
      assertTrue(
          rawQuery
              .get()
              .contains("backend_compute.all_purpose_cluster_compute.cluster_id=" + CLUSTER_ID));
    } finally {
      server.stop(0);
    }
  }

  @ParameterizedTest
  @CsvSource({"true,0,0", "true,0,1", "true,1,1", "false,0,1", "false,0,0", "false,1,1"})
  public void testCreateSessionCloudFetchConfigs(boolean apc, int download, int bounded)
      throws Exception {
    useRealJsonSerialization();
    setupSessionMocks();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            (apc ? APC_JDBC_URL : JDBC_URL)
                + "EnableQueryResultDownload="
                + download
                + ";UseBoundedSeaApi="
                + bounded
                + ";",
            new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    databricksSdkClient.createSession(
        apc ? allPurposeCluster : warehouse, null, null, Map.of("timezone", "UTC"));

    ArgumentCaptor<Request> createCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(createCaptor.capture(), eq(CreateSessionResponse.class));
    JsonNode sessionConfigs =
        new ObjectMapper().readTree(createCaptor.getValue().getBodyString()).path("session_confs");
    ObjectNode expected = new ObjectMapper().createObjectNode().put("timezone", "UTC");
    if (download == 0 && apc) {
      expected.put("spark.thriftserver.cloudfetch.enabled", "false");
      expected.put("spark.thriftserver.cloudStoreBasedRowSet.enabled", "false");
    } else if (download == 0 && bounded == 1) {
      expected.put("can_cloud_download", "false");
    }
    assertEquals(expected, sessionConfigs);
  }

  @ParameterizedTest(name = "cloudFetch={0}")
  @ValueSource(booleans = {true, false})
  public void testApcExecuteStatementUsesNativeArrowBatchRequest(boolean cloudFetchEnabled)
      throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            APC_JDBC_URL + "EnableQueryResultDownload=" + (cloudFetchEnabled ? "1" : "0") + ";",
            new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getCompressionCodec()).thenReturn(CompressionCodec.LZ4_FRAME);
    when(session.getConnectionContext()).thenReturn(connectionContext);

    ExecuteStatementResponse response =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED));
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(response);

    databricksSdkClient.executeStatement(
        "SELECT 1",
        allPurposeCluster,
        Collections.emptyMap(),
        StatementType.QUERY,
        session,
        null,
        null);

    ArgumentCaptor<Request> transportCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(transportCaptor.capture(), eq(ExecuteStatementResponse.class));
    Request transportRequest = transportCaptor.getValue();
    assertApcComputeBody(transportRequest);
    JsonNode body = new ObjectMapper().readTree(transportRequest.getBodyString());
    assertEquals(SESSION_ID, body.path("session_id").asText());
    assertEquals("SELECT 1", body.path("statement").asText());
    assertEquals("ARROW_BATCH", body.path("format").asText());
    assertEquals("INLINE_OR_EXTERNAL_LINKS", body.path("disposition").asText());
    assertEquals("NONE", body.path("result_compression").asText());
    assertEquals("CONTINUE", body.path("on_wait_timeout").asText());
    JsonNode waitTimeout = body.get("wait_timeout");
    assertTrue(waitTimeout == null || waitTimeout.isNull() || "0s".equals(waitTimeout.asText()));
  }

  private static Stream<MetadataOperationType> apcMetadataFormatCases() {
    List<MetadataOperationType> operationTypes = new ArrayList<>();
    operationTypes.add(null);
    operationTypes.addAll(EnumSet.allOf(MetadataOperationType.class));
    return operationTypes.stream();
  }

  @ParameterizedTest(name = "metadataOperationType={0}")
  @MethodSource("apcMetadataFormatCases")
  public void testApcMetadataRequestedFormatForEveryOperationType(
      MetadataOperationType metadataOperationType) throws Exception {
    // Explicit expectation independent of the enum flags: the server rejects APC metadata
    // requests whose format does not match native (ARROW_STREAM) vs SQL-based (ARROW_BATCH).
    boolean expectNative =
        metadataOperationType != null
            && EnumSet.of(
                    MetadataOperationType.GET_CATALOGS,
                    MetadataOperationType.GET_SCHEMAS,
                    MetadataOperationType.GET_TABLES,
                    MetadataOperationType.GET_COLUMNS,
                    MetadataOperationType.GET_FUNCTIONS,
                    MetadataOperationType.GET_PRIMARY_KEYS,
                    MetadataOperationType.GET_CROSS_REFERENCE)
                .contains(metadataOperationType);
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getCompressionCodec()).thenReturn(CompressionCodec.LZ4_FRAME);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(
            new ExecuteStatementResponse()
                .setStatementId(STATEMENT_ID.toSQLExecStatementId())
                .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED)));

    databricksSdkClient.executeStatement(
        "SELECT 1",
        allPurposeCluster,
        Collections.emptyMap(),
        StatementType.METADATA,
        session,
        null,
        metadataOperationType);

    ArgumentCaptor<Request> transportCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(transportCaptor.capture(), eq(ExecuteStatementResponse.class));
    Request transportRequest = transportCaptor.getValue();
    JsonNode body = new ObjectMapper().readTree(transportRequest.getBodyString());
    assertEquals(expectNative ? "ARROW_STREAM" : "ARROW_BATCH", body.path("format").asText());
    assertEquals("INLINE_OR_EXTERNAL_LINKS", body.path("disposition").asText());
    assertEquals(expectNative ? "LZ4_FRAME" : "NONE", body.path("result_compression").asText());
    assertEquals(
        metadataOperationType == null ? null : metadataOperationType.getHeaderValue(),
        transportRequest.getHeaders().get("X-Databricks-Metadata-Operation-Type"));
  }

  @Test
  public void testApcExecuteStatementFetchesMissingInitialResult() throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getConnectionContext()).thenReturn(connectionContext);

    ExecuteStatementResponse response =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED))
            .setManifest(emptyJsonManifest());
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(response);
    when(apiClient.execute(any(Request.class), eq(ResultData.class))).thenReturn(emptyJsonResult());

    DatabricksResultSet resultSet =
        databricksSdkClient.executeStatement(
            "SELECT 1",
            allPurposeCluster,
            Collections.emptyMap(),
            StatementType.QUERY,
            session,
            null,
            null);

    assertFalse(resultSet.next());
    ArgumentCaptor<Request> resultRequest = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(resultRequest.capture(), eq(ResultData.class));
    assertEquals(
        String.format(RESULT_CHUNK_PATH, STATEMENT_ID.toSQLExecStatementId(), 0),
        resultRequest.getValue().getUrl());
    assertBackendComputeQuery(resultRequest.getValue());
  }

  @Test
  public void testApcPassesStatementParameters() throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    databricksSdkClient.setNegotiatedProtocolVersion(
        (long) TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V8.getValue());
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getCompressionCodec()).thenReturn(CompressionCodec.NONE);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(
            new ExecuteStatementResponse()
                .setStatementId(STATEMENT_ID.toSQLExecStatementId())
                .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED)));

    databricksSdkClient.executeStatement(
        STATEMENT, allPurposeCluster, sqlParams, StatementType.QUERY, session, null, null);

    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient).serialize(captor.capture());
    ExecuteStatementRequest request = captor.getValue();
    assertEquals(SESSION_ID, request.getSessionId());
    assertEquals(
        CLUSTER_ID, request.getBackendCompute().getAllPurposeClusterCompute().getClusterId());
    assertEquals(4, request.getParameters().size());
    Map<Integer, PositionalStatementParameterListItem> parametersByOrdinal = new HashMap<>();
    for (StatementParameterListItem parameter : request.getParameters()) {
      PositionalStatementParameterListItem positional =
          assertInstanceOf(PositionalStatementParameterListItem.class, parameter);
      parametersByOrdinal.put(positional.getOrdinal(), positional);
    }
    assertEquals("100", parametersByOrdinal.get(1).getValue());
    assertEquals("value", parametersByOrdinal.get(4).getValue());
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = 42247L)
  public void testApcOmitsStatementParametersWithoutV8(Long protocolVersion) throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    databricksSdkClient.setNegotiatedProtocolVersion(protocolVersion);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getCompressionCodec()).thenReturn(CompressionCodec.NONE);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(
            new ExecuteStatementResponse()
                .setStatementId(STATEMENT_ID.toSQLExecStatementId())
                .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED)));

    databricksSdkClient.executeStatement(
        STATEMENT, allPurposeCluster, sqlParams, StatementType.QUERY, session, null, null);

    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient).serialize(captor.capture());
    assertEquals(STATEMENT, captor.getValue().getStatement());
    assertNull(captor.getValue().getParameters());
  }

  @Test
  public void testApcPollRequestCarriesRowOffsetAndBackendCompute() throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL + "UseBoundedSeaApi=0;", new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getCompressionCodec()).thenReturn(CompressionCodec.NONE);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(
            new ExecuteStatementResponse()
                .setStatementId(STATEMENT_ID.toSQLExecStatementId())
                .setStatus(new StatementStatus().setState(StatementState.RUNNING)));
    when(apiClient.execute(any(Request.class), eq(GetStatementResponse.class)))
        .thenReturn(
            new GetStatementResponse()
                .setStatementId(STATEMENT_ID.toSQLExecStatementId())
                .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED)));

    databricksSdkClient.executeStatement(
        "SELECT 1",
        allPurposeCluster,
        Collections.emptyMap(),
        StatementType.QUERY,
        session,
        null,
        null);

    ArgumentCaptor<Request> pollCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(pollCaptor.capture(), eq(GetStatementResponse.class));
    Request pollRequest = pollCaptor.getValue();
    assertEquals(Request.GET, pollRequest.getMethod());
    assertEquals(
        String.format(STATEMENT_PATH_WITH_ID, STATEMENT_ID.toSQLExecStatementId()),
        pollRequest.getUrl());
    assertEquals(Collections.singletonList("0"), pollRequest.getQuery().get("row_offset"));
    assertBackendComputeQuery(pollRequest);
  }

  @Test
  public void testApcLifecycleUsesOneBackendComputeWithoutStatusEndpoint() throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL + "UseBoundedSeaApi=0;", new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getCompressionCodec()).thenReturn(CompressionCodec.NONE);
    when(session.getConnectionContext()).thenReturn(connectionContext);

    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(new CreateSessionResponse().setSessionId(SESSION_ID));
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(
            new ExecuteStatementResponse()
                .setStatementId(STATEMENT_ID.toSQLExecStatementId())
                .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED)));
    GetStatementResponse statementResponse =
        new GetStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED));
    when(apiClient.execute(any(Request.class), eq(GetStatementResponse.class)))
        .thenReturn(statementResponse);

    StatementId apcStatementId =
        StatementId.forAllPurposeCluster(
            STATEMENT_ID.toSQLExecStatementId(), (AllPurposeCluster) allPurposeCluster);
    String diagnosticOutput;
    try (LogCapture logs = new LogCapture()) {
      ImmutableSessionInfo sessionInfo =
          databricksSdkClient.createSession(allPurposeCluster, null, null, null);
      databricksSdkClient.executeStatement(
          "SELECT 1",
          allPurposeCluster,
          Collections.emptyMap(),
          StatementType.QUERY,
          session,
          null,
          null);
      databricksSdkClient.getStatementResult(apcStatementId, session, null);
      databricksSdkClient.closeStatement(apcStatementId);
      databricksSdkClient.deleteSession(sessionInfo);
      diagnosticOutput = logs.getOutput();
    }

    assertTrue(diagnosticOutput.contains(STATEMENT_ID.toSQLExecStatementId()));
    assertTrue(diagnosticOutput.contains(allPurposeCluster.toString()));
    assertFalse(diagnosticOutput.contains(apcStatementId.toString()));

    ArgumentCaptor<Request> requestCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient, times(5)).execute(requestCaptor.capture(), any());
    List<Request> requests = requestCaptor.getAllValues();
    assertEquals(Request.POST, requests.get(0).getMethod());
    assertEquals(SESSION_PATH, requests.get(0).getUrl());
    assertApcComputeBody(requests.get(0));
    assertEquals(Request.POST, requests.get(1).getMethod());
    assertEquals(STATEMENT_PATH, requests.get(1).getUrl());
    assertApcComputeBody(requests.get(1));
    assertEquals(Request.GET, requests.get(2).getMethod());
    assertEquals(
        String.format(STATEMENT_PATH_WITH_ID, STATEMENT_ID.toSQLExecStatementId()),
        requests.get(2).getUrl());
    assertEquals(Collections.singletonList("0"), requests.get(2).getQuery().get("row_offset"));
    assertBackendComputeQuery(requests.get(2));
    assertEquals(Request.DELETE, requests.get(3).getMethod());
    assertEquals(
        String.format(STATEMENT_PATH_WITH_ID, STATEMENT_ID.toSQLExecStatementId()),
        requests.get(3).getUrl());
    assertBackendComputeQuery(requests.get(3));
    assertEquals(Request.DELETE, requests.get(4).getMethod());
    assertEquals(String.format(SESSION_PATH_WITH_ID, SESSION_ID), requests.get(4).getUrl());
    assertBackendComputeQuery(requests.get(4));
    assertTrue(requests.stream().noneMatch(request -> request.getUrl().contains("/status")));
  }

  @Test
  public void testApcResultDataAndCancelCarryBackendCompute() throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL + "UseBoundedSeaApi=0;", new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    when(apiClient.execute(any(Request.class), eq(ResultData.class))).thenReturn(new ResultData());

    StatementId apcStatementId =
        StatementId.forAllPurposeCluster(
            STATEMENT_ID.toSQLExecStatementId(), (AllPurposeCluster) allPurposeCluster);
    String diagnosticOutput;
    try (LogCapture logs = new LogCapture()) {
      databricksSdkClient.getResultChunksData(apcStatementId, 0);
      databricksSdkClient.cancelStatement(apcStatementId);
      diagnosticOutput = logs.getOutput();
    }

    assertTrue(diagnosticOutput.contains(STATEMENT_ID.toSQLExecStatementId()));
    assertFalse(diagnosticOutput.contains(apcStatementId.toString()));

    ArgumentCaptor<Request> resultCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(resultCaptor.capture(), eq(ResultData.class));
    Request resultRequest = resultCaptor.getValue();
    assertEquals(Request.GET, resultRequest.getMethod());
    assertEquals(
        String.format(RESULT_CHUNK_PATH, STATEMENT_ID.toSQLExecStatementId(), 0),
        resultRequest.getUrl());
    assertEquals(Collections.singletonList("0"), resultRequest.getQuery().get("row_offset"));
    assertBackendComputeQuery(resultRequest);

    ArgumentCaptor<Request> cancelCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(cancelCaptor.capture(), eq(Void.class));
    Request cancelRequest = cancelCaptor.getValue();
    assertEquals(Request.POST, cancelRequest.getMethod());
    assertEquals(
        String.format(CANCEL_STATEMENT_PATH_WITH_ID, STATEMENT_ID.toSQLExecStatementId()),
        cancelRequest.getUrl());
    assertApcComputeBody(cancelRequest);
    assertEquals(
        STATEMENT_ID.toSQLExecStatementId(),
        new ObjectMapper().readTree(cancelRequest.getBodyString()).path("statement_id").asText());
  }

  @Test
  public void testApcResultDataWithRowOffsetCarriesOffsetAndBackendCompute() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL + "UseBoundedSeaApi=0;", new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    when(apiClient.execute(any(Request.class), eq(ResultData.class))).thenReturn(new ResultData());

    databricksSdkClient.getResultChunksData(STATEMENT_ID, 3L, 450L);

    ArgumentCaptor<Request> resultCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(resultCaptor.capture(), eq(ResultData.class));
    Request resultRequest = resultCaptor.getValue();
    assertEquals(
        String.format(RESULT_CHUNK_PATH, STATEMENT_ID.toSQLExecStatementId(), 3),
        resultRequest.getUrl());
    assertEquals(
        Collections.singletonList("450"), resultRequest.getQuery().get("row_offset"), "row_offset");
    assertBackendComputeQuery(resultRequest);
  }

  @Test
  public void testApcCloudResultLinksCarryRowOffsetWithoutBoundedSeaOptIn() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL + "UseBoundedSeaApi=0;", new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    when(apiClient.execute(any(Request.class), eq(ResultData.class))).thenReturn(new ResultData());

    databricksSdkClient.getResultChunks(STATEMENT_ID, 3L, 450L);

    ArgumentCaptor<Request> resultCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(resultCaptor.capture(), eq(ResultData.class));
    Request resultRequest = resultCaptor.getValue();
    assertEquals(
        String.format(RESULT_CHUNK_PATH, STATEMENT_ID.toSQLExecStatementId(), 3),
        resultRequest.getUrl());
    assertEquals(Collections.singletonList("450"), resultRequest.getQuery().get("row_offset"));
    assertBackendComputeQuery(resultRequest);
  }

  @Test
  public void testApcGetStatementResultFetchesMissingInitialResult() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL + "UseBoundedSeaApi=0;", new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getConnectionContext()).thenReturn(connectionContext);

    GetStatementResponse response =
        new GetStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED))
            .setManifest(emptyJsonManifest());
    when(apiClient.execute(any(Request.class), eq(GetStatementResponse.class)))
        .thenReturn(response);
    when(apiClient.execute(any(Request.class), eq(ResultData.class))).thenReturn(emptyJsonResult());

    DatabricksResultSet resultSet =
        databricksSdkClient.getStatementResult(STATEMENT_ID, session, null);

    assertFalse(resultSet.next());
    ArgumentCaptor<Request> resultRequest = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(resultRequest.capture(), eq(ResultData.class));
    assertEquals(
        String.format(RESULT_CHUNK_PATH, STATEMENT_ID.toSQLExecStatementId(), 0),
        resultRequest.getValue().getUrl());
    assertEquals(
        Collections.singletonList("0"), resultRequest.getValue().getQuery().get("row_offset"));
    assertBackendComputeQuery(resultRequest.getValue());
  }

  @Test
  public void testCreateSessionWithoutInitialSessionVersion() throws Exception {
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(new CreateSessionResponse().setSessionId(SESSION_ID));
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    ImmutableSessionInfo sessionInfo =
        databricksSdkClient.createSession(warehouse, null, null, null);

    assertEquals(SESSION_ID, sessionInfo.sessionId());
    assertNull(sessionInfo.sessionVersionId());
  }

  @Test
  public void testCreateSessionRedirectPreservesErrorCodeAndCause() throws Exception {
    DatabricksError redirectError = new DatabricksError("307", "Redirect to Thrift Client", 307);

    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenThrow(redirectError);

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    DatabricksSQLException error =
        assertThrows(
            DatabricksSQLException.class,
            () -> databricksSdkClient.createSession(warehouse, null, null, null));

    assertEquals("CONNECTION_ERROR", error.getSQLState());
    assertEquals(0, error.getErrorCode());
    assertEquals(1001, DatabricksDriverErrorCode.valueOf(error.getSQLState()).getCode());
    assertSame(redirectError, error.getCause());
    assertTrue(error.getMessage().contains("Redirect to Thrift Client"));
    assertTrue(error.getMessage().contains("HTTP 307"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testSessionRedirectDoesNotFallBackWithRealSdk(boolean explicitSea) throws Exception {
    List<Request> sent = new ArrayList<>();
    HttpClient transport =
        request -> {
          if (request.getUri().getPath().equals("/oidc/.well-known/oauth-authorization-server")) {
            return new Response(request, 200, "OK", Map.of(), "{}");
          }
          sent.add(request);
          return new Response(
              request,
              307,
              "Temporary Redirect",
              Map.of(),
              "{\"error_code\":\"307\",\"message\":\"Redirect to Thrift Client\"}");
        };
    DatabricksConfig config =
        new DatabricksConfig()
            .setHost("https://example.com")
            .setAuthType("pat")
            .setToken("test-token")
            .setHttpClient(transport);
    ApiClient realApiClient = DatabricksSdkClient.buildApiClient(config, null, true);
    Properties properties = new Properties();
    if (explicitSea) {
      properties.setProperty("UseThriftClient", "0");
    }
    IDatabricksConnectionContext context = DatabricksConnectionContext.parse(JDBC_URL, properties);
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(
        context,
        Map.of(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "true"));

    try (MockedConstruction<DatabricksThriftServiceClient> thriftConstruction =
        mockConstruction(DatabricksThriftServiceClient.class)) {
      DatabricksSdkClient client =
          new DatabricksSdkClient(context, statementExecutionService, realApiClient);
      DatabricksSession session = new DatabricksSession(context, client);
      assertEquals(DatabricksClientType.SEA, context.getClientType());
      Object metadataClient = session.getDatabricksMetadataClient();

      DatabricksSQLException error = assertThrows(DatabricksSQLException.class, session::open);

      assertEquals("CONNECTION_ERROR", error.getSQLState());
      assertEquals(0, error.getErrorCode());
      assertEquals(1001, DatabricksDriverErrorCode.valueOf(error.getSQLState()).getCode());
      DatabricksError cause = assertInstanceOf(DatabricksError.class, error.getCause());
      assertEquals(307, cause.getStatusCode());
      assertTrue(error.getMessage().contains("HTTP 307"));
      assertFalse(session.isOpen());
      assertNull(session.getSessionInfo());
      assertNull(session.getSessionId());
      assertEquals(DatabricksClientType.SEA, context.getClientType());
      assertSame(client, session.getDatabricksClient());
      assertSame(metadataClient, session.getDatabricksMetadataClient());
      assertTrue(thriftConstruction.constructed().isEmpty());
      assertEquals(1, sent.size());
      assertWireRequest(
          sent.get(0), Request.POST, String.format(WAREHOUSE_SESSION_PATH, WAREHOUSE_ID), Map.of());
    } finally {
      DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(context, new HashMap<>());
    }
  }

  @Test
  public void testCreateSessionRateLimitPreservesErrorCodeAndCause() throws Exception {
    DatabricksError rateLimit = new DatabricksError("429", "Too many requests", 429);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenThrow(rateLimit);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient client =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    DatabricksRateLimitException error =
        assertThrows(
            DatabricksRateLimitException.class,
            () -> client.createSession(warehouse, null, null, null));

    assertEquals("RATE_LIMIT_EXCEEDED", error.getSQLState());
    assertEquals(0, error.getErrorCode());
    assertEquals(1044, DatabricksDriverErrorCode.valueOf(error.getSQLState()).getCode());
    assertEquals(429, error.getStatusCode());
    assertSame(rateLimit, error.getCause());
    assertTrue(error.getMessage().contains("Warehouse id: " + WAREHOUSE_ID));
  }

  @Test
  public void testCreateSessionRateLimitIncludesApcIdentifiers() throws Exception {
    DatabricksError rateLimit = new DatabricksError("429", "Too many requests", 429);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenThrow(rateLimit);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient client =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    IDatabricksComputeResource apc = new AllPurposeCluster("org-secret-id", "cluster-secret-id");

    DatabricksRateLimitException error =
        assertThrows(
            DatabricksRateLimitException.class, () -> client.createSession(apc, null, null, null));

    assertTrue(error.getMessage().contains(apc.toString()));
  }

  @Test
  public void testDeleteSession() throws DatabricksSQLException, IOException {
    String path = String.format(SESSION_PATH_WITH_ID, SESSION_ID);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    ImmutableSessionInfo sessionInfo =
        ImmutableSessionInfo.builder()
            .sessionId(SESSION_ID)
            .computeResource(new Warehouse(WAREHOUSE_ID))
            .build();
    databricksSdkClient.deleteSession(sessionInfo);

    // Verify a Request with DELETE method is created and executed
    ArgumentCaptor<Request> requestCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(requestCaptor.capture(), eq(Void.class));
    Request request = requestCaptor.getValue();
    assertEquals(Request.DELETE, request.getMethod());
    assertEquals(path, request.getUrl());
    assertEquals(Collections.singletonList(WAREHOUSE_ID), request.getQuery().get("warehouse_id"));
  }

  @Test
  public void testClusterPathOrgIdReachesSeaRequest() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(
            "jdbc:databricks://host/default;AuthMech=3;UseThriftClient=0;"
                + "httpPath=/sql/protocolv1/o/6051921418418893/0528-cluster",
            new Properties());
    DatabricksSdkClient client =
        new DatabricksSdkClient(context, statementExecutionService, apiClient);
    when(apiClient.execute(any(Request.class), eq(StatementStatus.class)))
        .thenReturn(new StatementStatus().setState(StatementState.RUNNING));

    assertTrue(client.checkStatementAlive(STATEMENT_ID));

    ArgumentCaptor<Request> requestCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(requestCaptor.capture(), eq(StatementStatus.class));
    assertEquals(
        "6051921418418893", requestCaptor.getValue().getHeaders().get("x-databricks-org-id"));
  }

  @Test
  public void testDeleteSessionFromSerializedRealtimeConnectionId() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient client =
        new DatabricksSdkClient(context, statementExecutionService, apiClient);
    ImmutableSessionInfo sessionInfo =
        com.databricks.jdbc.dbclient.impl.common.SessionId.deserialize(
                "s|" + WAREHOUSE_ID + "|" + SESSION_ID + "|r")
            .getSessionInfo();

    client.deleteSession(sessionInfo);

    verify(apiClient)
        .execute(
            argThat(
                req ->
                    req.getMethod().equals(Request.DELETE)
                        && req.getUrl()
                            .equals(
                                String.format(
                                    WAREHOUSE_SESSION_PATH_WITH_ID, WAREHOUSE_ID, SESSION_ID))
                        && req.getQuery().isEmpty()),
            eq(Void.class));
  }

  @Test
  public void testExecuteStatement() throws Exception {
    setupClientMocks(true, false, INITIAL_SESSION_VERSION, UPDATED_SESSION_VERSION);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setMaxRows(100);

    DatabricksResultSet resultSet =
        databricksSdkClient.executeStatement(
            STATEMENT,
            warehouse,
            sqlParams,
            StatementType.QUERY,
            connection.getSession(),
            statement,
            null);
    assertEquals(STATEMENT_ID, statement.getStatementId());
    assertNotNull(resultSet.getMetaData());
    assertEquals(
        UPDATED_SESSION_VERSION, connection.getSession().getSessionVersion().getVersionId());

    // Verify a Request with POST method is created and executed
    verify(apiClient, atLeastOnce())
        .serialize(
            argThat(
                request ->
                    request instanceof ExecuteStatementRequest
                        && sessionVersion(INITIAL_SESSION_VERSION)
                            .equals(((ExecuteStatementRequest) request).getSessionVersion())));
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> req.getMethod().equals(Request.POST) && req.getUrl().equals(STATEMENT_PATH)),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testExecuteStatementWithoutInitialSessionVersion() throws Exception {
    setupClientMocks(true, false, null, UPDATED_SESSION_VERSION);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    databricksSdkClient.executeStatement(
        STATEMENT,
        warehouse,
        sqlParams,
        StatementType.QUERY,
        connection.getSession(),
        statement,
        null);

    verify(apiClient, atLeastOnce())
        .serialize(
            argThat(
                request ->
                    request instanceof ExecuteStatementRequest
                        && ((ExecuteStatementRequest) request).getSessionVersion() == null));
    assertEquals(
        UPDATED_SESSION_VERSION, connection.getSession().getSessionVersion().getVersionId());

    clearInvocations(apiClient);
    DatabricksStatement nextStatement = new DatabricksStatement(connection);
    databricksSdkClient.executeStatement(
        STATEMENT,
        warehouse,
        sqlParams,
        StatementType.QUERY,
        connection.getSession(),
        nextStatement,
        null);

    verify(apiClient, atLeastOnce())
        .serialize(
            argThat(
                request ->
                    request instanceof ExecuteStatementRequest
                        && sessionVersion(UPDATED_SESSION_VERSION)
                            .equals(((ExecuteStatementRequest) request).getSessionVersion())));
  }

  @Test
  public void testExecuteStatementBatchRejectsApcBeforeV10() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    databricksSdkClient.setNegotiatedProtocolVersion(42249L);
    AllPurposeCluster cluster = new AllPurposeCluster("org", "cluster");
    List<BatchParameterSet> parameterSets =
        List.of(BatchParameterSet.from(Map.of(1, getSqlParam(1, 1, DatabricksTypeUtil.INT))));

    assertThrows(
        com.databricks.jdbc.exception.DatabricksValidationException.class,
        () ->
            databricksSdkClient.executeStatementBatch(
                "INSERT INTO target VALUES (?)",
                cluster,
                parameterSets,
                StatementType.UPDATE,
                null,
                null));
    verify(apiClient, never()).serialize(any());
  }

  @Test
  public void testApcExecuteStatementBatchSendsParameterSets() throws Exception {
    useRealJsonSerialization();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(APC_JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    databricksSdkClient.setNegotiatedProtocolVersion(42250L);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getSessionId()).thenReturn(SESSION_ID);
    when(session.getCompressionCodec()).thenReturn(CompressionCodec.NONE);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(apiClient.execute(any(Request.class), eq(ExecuteStatementResponse.class)))
        .thenReturn(
            new ExecuteStatementResponse()
                .setStatementId(STATEMENT_ID.toSQLExecStatementId())
                .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED)));
    List<BatchParameterSet> parameterSets =
        List.of(
            BatchParameterSet.from(
                Map.of(
                    1,
                    getSqlParam(1, 1, DatabricksTypeUtil.INT),
                    2,
                    getSqlParam(2, "first", DatabricksTypeUtil.STRING))),
            BatchParameterSet.from(
                Map.of(
                    1,
                    getSqlParam(1, 2, DatabricksTypeUtil.INT),
                    2,
                    getSqlParam(2, "second", DatabricksTypeUtil.STRING))));

    databricksSdkClient.executeStatementBatch(
        "INSERT INTO target VALUES (?, ?)",
        allPurposeCluster,
        parameterSets,
        StatementType.UPDATE,
        session,
        null);

    ArgumentCaptor<Request> transportCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(transportCaptor.capture(), eq(ExecuteStatementResponse.class));
    Request transportRequest = transportCaptor.getValue();
    assertApcComputeBody(transportRequest);
    JsonNode body = new ObjectMapper().readTree(transportRequest.getBodyString());
    assertEquals(SESSION_ID, body.path("session_id").asText());
    JsonNode topLevelParameters = body.get("parameters");
    assertTrue(topLevelParameters == null || topLevelParameters.isNull(), body.toString());
    JsonNode sentSets = body.get("parameter_sets");
    assertNotNull(sentSets, body.toString());
    assertEquals(2, sentSets.size());
    assertEquals("first", sentSets.get(0).path("parameters").get(1).path("value").asText());
    assertEquals("second", sentSets.get(1).path("parameters").get(1).path("value").asText());
  }

  @Test
  public void testExecuteStatementBatchBuildsSeaParameterSets() throws Exception {
    setupClientMocks(true, false);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setMaxRows(100);
    List<BatchParameterSet> parameterSets =
        List.of(
            BatchParameterSet.from(
                Map.of(
                    1,
                    getSqlParam(1, 1, DatabricksTypeUtil.INT),
                    2,
                    getSqlParam(2, "first", DatabricksTypeUtil.STRING))),
            BatchParameterSet.from(
                Map.of(
                    1,
                    getSqlParam(1, 2, DatabricksTypeUtil.INT),
                    2,
                    getSqlParam(2, "second", DatabricksTypeUtil.STRING))));

    databricksSdkClient.executeStatementBatch(
        "INSERT INTO target VALUES (?, ?)",
        warehouse,
        parameterSets,
        StatementType.UPDATE,
        connection.getSession(),
        statement);

    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient, atLeastOnce()).serialize(captor.capture());
    ExecuteStatementRequest request = captor.getValue();
    assertNull(request.getParameters());
    assertNull(request.getRowLimit());
    assertEquals(2, request.getParameterSets().size());
    List<StatementParameterSet> capturedSets = new ArrayList<>(request.getParameterSets());
    List<StatementParameterListItem> firstSet =
        new ArrayList<>(capturedSets.get(0).getParameters());
    assertEquals(0, ((PositionalStatementParameterListItem) firstSet.get(0)).getOrdinal());
    assertEquals(1, ((PositionalStatementParameterListItem) firstSet.get(1)).getOrdinal());
    assertEquals("first", firstSet.get(1).getValue());
    JsonNode requestJson = JsonUtil.getMapper().valueToTree(request);
    assertTrue(requestJson.has("parameter_sets"));
    assertTrue(requestJson.get("parameters").isNull());
    assertTrue(requestJson.get("row_limit").isNull());
  }

  // SEA accepts row_limit in [0, 2147483647]; above that the limit is enforced client-side only.
  @ParameterizedTest(name = "largeMaxRows={0}, sent={1}")
  @CsvSource({
    "0, false",
    "500, true",
    "2147483647, true",
    "2147483648, false",
    "4294967796, false"
  })
  public void testRowLimitUsesLargeMaxRows(long largeMaxRows, boolean sent) throws Exception {
    setupClientMocks(false, true, INITIAL_SESSION_VERSION, UPDATED_SESSION_VERSION);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setLargeMaxRows(largeMaxRows);

    databricksSdkClient.executeStatementAsync(
        STATEMENT, warehouse, sqlParams, connection.getSession(), statement);

    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient, atLeastOnce()).serialize(captor.capture());
    assertEquals(sent ? Long.valueOf(largeMaxRows) : null, captor.getValue().getRowLimit());
  }

  @Test
  public void testExecuteStatementAsyncSendsButDoesNotUpdateSessionVersion() throws Exception {
    setupClientMocks(false, true, INITIAL_SESSION_VERSION, UPDATED_SESSION_VERSION);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setMaxRows(100);

    DatabricksResultSet resultSet =
        databricksSdkClient.executeStatementAsync(
            STATEMENT, warehouse, sqlParams, connection.getSession(), statement);
    assertEquals(STATEMENT_ID, statement.getStatementId());
    assertNull(resultSet.getMetaData());
    assertEquals(
        INITIAL_SESSION_VERSION, connection.getSession().getSessionVersion().getVersionId());

    verify(apiClient)
        .serialize(
            argThat(
                request ->
                    request instanceof ExecuteStatementRequest
                        && sessionVersion(INITIAL_SESSION_VERSION)
                            .equals(((ExecuteStatementRequest) request).getSessionVersion())));
    verify(apiClient)
        .execute(
            argThat(
                req -> req.getMethod().equals(Request.POST) && req.getUrl().equals(STATEMENT_PATH)),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testCloseStatement() throws DatabricksSQLException, IOException {
    String path = String.format(STATEMENT_PATH_WITH_ID, STATEMENT_ID);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    databricksSdkClient.closeStatement(STATEMENT_ID);

    // Verify a Request with DELETE method is created and executed
    verify(apiClient).serialize(any(CloseStatementRequest.class));
    verify(apiClient)
        .execute(
            argThat(req -> req.getMethod().equals(Request.DELETE) && req.getUrl().equals(path)),
            eq(Void.class));
  }

  @Test
  public void testCancelStatement() throws DatabricksSQLException, IOException {
    String path = String.format(CANCEL_STATEMENT_PATH_WITH_ID, STATEMENT_ID);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    databricksSdkClient.cancelStatement(STATEMENT_ID);

    // Verify a Request with POST method is created and executed
    verify(apiClient).serialize(any(CancelStatementRequest.class));
    verify(apiClient)
        .execute(
            argThat(req -> req.getMethod().equals(Request.POST) && req.getUrl().equals(path)),
            eq(Void.class));
  }

  @Test
  public void testHandleFailedExecution_CancelledState_ThrowsWithHY008() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus cancelledStatus = new StatementStatus().setState(StatementState.CANCELED);
    ExecuteStatementResponse response =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(cancelledStatus);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () ->
                databricksSdkClient.handleFailedExecution(
                    response, STATEMENT_ID.toSQLExecStatementId(), STATEMENT));

    assertEquals("HY008", exception.getSQLState());
    assertTrue(exception.getMessage().contains("was cancelled"));
    assertEquals(1008, exception.getErrorCode()); // EXECUTE_STATEMENT_CANCELLED stable code
  }

  @Test
  public void testHandleFailedExecution_FailedState_ThrowsWithoutHY008() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus failedStatus = new StatementStatus().setState(StatementState.FAILED);
    ExecuteStatementResponse response =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(failedStatus);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () ->
                databricksSdkClient.handleFailedExecution(
                    response, STATEMENT_ID.toSQLExecStatementId(), STATEMENT));

    assertNotEquals("HY008", exception.getSQLState());
    assertTrue(exception.getMessage().contains("execution failed"));
  }

  @Test
  public void testHandleFailedExecutionPreservesUnboundParameterFallbackSignal() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    StatementStatus failedStatus =
        new StatementStatus()
            .setState(StatementState.FAILED)
            .setSqlState("42P02")
            .setError(
                new ServiceError()
                    .setMessage("[UNBOUND_SQL_PARAMETER] Found an unbound parameter")
                    .setErrorCode(ServiceErrorCode.BAD_REQUEST));
    ExecuteStatementResponse response =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(failedStatus);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () ->
                databricksSdkClient.handleFailedExecution(
                    response, STATEMENT_ID.toSQLExecStatementId(), STATEMENT));

    assertEquals("42P02", exception.getSQLState());
    assertTrue(exception.getMessage().contains("[UNBOUND_SQL_PARAMETER]"));
  }

  @Test
  public void testHandleFailedExecution_unityCatalogError_remapsToCommunicationLinkFailure()
      throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus failedStatus =
        new StatementStatus()
            .setState(StatementState.FAILED)
            .setSqlState("XXUCC")
            .setError(
                new ServiceError()
                    .setMessage(
                        "[UC_CLIENT_EXCEPTION] Failed to contact the Unity Catalog server. "
                            + "HTTP/1.1 504 Gateway Timeout, DEADLINE_EXCEEDED"));
    ExecuteStatementResponse response =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(failedStatus);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () ->
                databricksSdkClient.handleFailedExecution(
                    response, STATEMENT_ID.toSQLExecStatementId(), STATEMENT));

    assertEquals("08S01", exception.getSQLState(), "Expected XXUCC to be remapped to 08S01");
  }

  @Test
  public void testGetStatementResult_CancelledState_ThrowsWithHY008() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    // Server returns CANCELED with null result data
    StatementStatus cancelledStatus = new StatementStatus().setState(StatementState.CANCELED);
    GetStatementResponse cancelledResponse = new GetStatementResponse();
    cancelledResponse.setStatus(cancelledStatus);
    cancelledResponse.setStatementId(STATEMENT_ID.toSQLExecStatementId());

    when(apiClient.execute(any(Request.class), eq(GetStatementResponse.class)))
        .thenReturn(cancelledResponse);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () ->
                databricksSdkClient.getStatementResult(
                    STATEMENT_ID, mock(DatabricksSession.class), null));

    assertEquals("HY008", exception.getSQLState());
    assertTrue(exception.getMessage().contains("was cancelled"));
    assertEquals(1008, exception.getErrorCode()); // EXECUTE_STATEMENT_CANCELLED stable code
  }

  @Test
  public void testGetStatementResultDoesNotUpdateSessionVersion() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(createSessionResponse());
    connection.open();

    GetStatementResponse response =
        new GetStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(
                new StatementStatus()
                    .setState(StatementState.SUCCEEDED)
                    .setSessionVersion(sessionVersion(UPDATED_SESSION_VERSION)));
    when(apiClient.execute(any(Request.class), eq(GetStatementResponse.class)))
        .thenReturn(response);

    databricksSdkClient.getStatementResult(STATEMENT_ID, connection.getSession(), null);

    assertEquals(
        INITIAL_SESSION_VERSION, connection.getSession().getSessionVersion().getVersionId());
  }

  @ParameterizedTest(name = "arrow={0}, cloudFetch={1}, boundedSea={2}, hybrid={3}")
  @CsvSource({
    "false, false, false, false, JSON_ARRAY, INLINE",
    "false, false, true,  true,  JSON_ARRAY, INLINE",
    "false, true,  false, true,  JSON_ARRAY, INLINE",
    "false, true,  true,  false, JSON_ARRAY, INLINE",
    "true,  true,  false, false, ARROW_STREAM, EXTERNAL_LINKS",
    "true,  true,  true,  true,  ARROW_STREAM, INLINE_OR_EXTERNAL_LINKS",
    "true,  false, true,  false, ARROW_STREAM, INLINE_OR_EXTERNAL_LINKS",
    "true,  false, false, true,  JSON_ARRAY, INLINE"
  })
  public void testSeaRequestConstructionGrid(
      boolean arrowEnabled,
      boolean cloudFetchEnabled,
      boolean boundedSeaEnabled,
      boolean hybridResultsEnabled,
      Format expectedFormat,
      Disposition expectedDisposition)
      throws Exception {
    setupClientMocks(true, false);
    IDatabricksConnectionContext connectionContext =
        spy(
            DatabricksConnectionContext.parse(
                JDBC_URL
                    + "EnableQueryResultDownload="
                    + (cloudFetchEnabled ? "1" : "0")
                    + ";UseBoundedSeaApi="
                    + (boundedSeaEnabled ? "1" : "0")
                    + ";EnableSQLExecHybridResults="
                    + (hybridResultsEnabled ? "1" : "0"),
                new Properties()));
    doReturn(arrowEnabled).when(connectionContext).shouldEnableArrow();
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();

    databricksSdkClient.executeStatement(
        STATEMENT,
        warehouse,
        sqlParams,
        StatementType.QUERY,
        connection.getSession(),
        new DatabricksStatement(connection),
        null);

    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient, atLeastOnce()).serialize(captor.capture());
    ExecuteStatementRequest request = captor.getValue();
    assertEquals(expectedDisposition, request.getDisposition());
    assertEquals(expectedFormat, request.getFormat());
    if (expectedFormat == Format.JSON_ARRAY) {
      assertEquals(CompressionCodec.NONE, request.getResultCompression());
    }
  }

  @Test
  public void testGetDatabricksConfig() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    assertNotNull(databricksSdkClient.getDatabricksConfig());
  }

  @Test
  public void testExecuteStatementWithTimeout() throws Exception {
    // Set up connection context and client
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);

    // Mock session creation
    CreateSessionResponse sessionResponse = createSessionResponse();
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(sessionResponse);
    connection.open();

    // Create statement with a 10-second timeout (long enough)
    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setMaxRows(100);
    statement.setQueryTimeout(10);

    // Create statement execution mocks
    ExecuteStatementResponse executeResponse =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.RUNNING));
    GetStatementResponse runningStatementResponse =
        new GetStatementResponse()
            .setStatus(new StatementStatus().setState(StatementState.RUNNING));
    GetStatementResponse successStatementResponse =
        new GetStatementResponse()
            .setStatus(
                new StatementStatus()
                    .setState(StatementState.SUCCEEDED)
                    .setSessionVersion(sessionVersion(UPDATED_SESSION_VERSION)));

    // Set up response sequence for execute() calls
    when(apiClient.execute(
            argThat(req -> req != null && STATEMENT_PATH.equals(req.getUrl())),
            eq(ExecuteStatementResponse.class)))
        .thenReturn(executeResponse);
    when(apiClient.execute(
            argThat(
                req ->
                    req != null
                        && req.getUrl() != null
                        && req.getUrl().contains(STATEMENT_ID.toSQLExecStatementId())),
            eq(GetStatementResponse.class)))
        .thenReturn(runningStatementResponse)
        .thenReturn(runningStatementResponse)
        .thenReturn(successStatementResponse);
    assertDoesNotThrow(
        () ->
            databricksSdkClient.executeStatement(
                STATEMENT,
                warehouse,
                sqlParams,
                StatementType.QUERY,
                connection.getSession(),
                statement,
                null));
    assertEquals(
        UPDATED_SESSION_VERSION, connection.getSession().getSessionVersion().getVersionId());

    // Verify no cancellation occurred due to timeout
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> req.getMethod().equals(Request.POST) && req.getUrl().equals(STATEMENT_PATH)),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testExecuteStatementWithTimeoutExpired() throws Exception {
    // Set up connection context and client. Async exec poll interval is set to 1 second to
    // facilitate timeout
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            JDBC_URL,
            new Properties() {
              {
                setProperty("asyncExecPollInterval", "1000");
              }
            });
    DatabricksSdkClient databricksSdkClient =
        spy(new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient));
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);

    // Mock session creation
    CreateSessionResponse sessionResponse = new CreateSessionResponse().setSessionId(SESSION_ID);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(sessionResponse);
    connection.open();

    // Create statement with a very short timeout (1 second)
    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setMaxRows(100);
    statement.setQueryTimeout(1);

    // Create statement execution mocks
    ExecuteStatementResponse executeResponse =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.RUNNING));
    GetStatementResponse runningStatementResponse =
        new GetStatementResponse()
            .setStatus(new StatementStatus().setState(StatementState.RUNNING));
    GetStatementResponse successStatementResponse =
        new GetStatementResponse()
            .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED));

    // Set up response sequence for execute() calls
    when(apiClient.execute(
            argThat(req -> req != null && STATEMENT_PATH.equals(req.getUrl())),
            eq(ExecuteStatementResponse.class)))
        .thenReturn(executeResponse);
    when(apiClient.execute(
            argThat(
                req ->
                    req != null
                        && req.getUrl() != null
                        && req.getUrl().contains(STATEMENT_ID.toSQLExecStatementId())),
            eq(GetStatementResponse.class)))
        .thenReturn(runningStatementResponse)
        .thenReturn(runningStatementResponse)
        .thenReturn(runningStatementResponse)
        .thenReturn(runningStatementResponse)
        .thenReturn(successStatementResponse);

    // Verify that the timeout exception (1 second) is thrown due to repeated polling, where each
    // poll occurs at an interval of 1 second
    DatabricksTimeoutException exception =
        assertThrows(
            DatabricksTimeoutException.class,
            () ->
                databricksSdkClient.executeStatement(
                    STATEMENT,
                    warehouse,
                    sqlParams,
                    StatementType.QUERY,
                    connection.getSession(),
                    statement,
                    null));

    assertTrue(exception.getMessage().contains("timed-out after 1 seconds"));

    // Verify cancel was called
    verify(databricksSdkClient).cancelStatement(eq(STATEMENT_ID));
  }

  @Test
  public void testMetadataOperationUsesMetadataTimeout() throws Exception {
    // MetadataOperationTimeout=1 with parentStatement=null (metadata path)
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            JDBC_URL,
            new Properties() {
              {
                setProperty("MetadataOperationTimeout", "1");
                setProperty("asyncExecPollInterval", "1000");
              }
            });
    DatabricksSdkClient databricksSdkClient =
        spy(new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient));
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);

    CreateSessionResponse sessionResponse = new CreateSessionResponse().setSessionId(SESSION_ID);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(sessionResponse);
    connection.open();

    ExecuteStatementResponse executeResponse =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.RUNNING));
    GetStatementResponse runningResponse =
        new GetStatementResponse()
            .setStatus(new StatementStatus().setState(StatementState.RUNNING));

    when(apiClient.execute(
            argThat(req -> req != null && STATEMENT_PATH.equals(req.getUrl())),
            eq(ExecuteStatementResponse.class)))
        .thenReturn(executeResponse);
    when(apiClient.execute(
            argThat(
                req ->
                    req != null
                        && req.getUrl() != null
                        && req.getUrl().contains(STATEMENT_ID.toSQLExecStatementId())),
            eq(GetStatementResponse.class)))
        .thenReturn(runningResponse);

    // Metadata with parentStatement=null should use MetadataOperationTimeout (1s)
    DatabricksTimeoutException exception =
        assertThrows(
            DatabricksTimeoutException.class,
            () ->
                databricksSdkClient.executeStatement(
                    "SHOW SCHEMAS IN ALL CATALOGS",
                    warehouse,
                    new java.util.HashMap<>(),
                    StatementType.METADATA,
                    connection.getSession(),
                    null, // parentStatement=null (metadata path)
                    null));

    assertTrue(exception.getMessage().contains("timed-out after 1 seconds"));
    verify(databricksSdkClient).cancelStatement(eq(STATEMENT_ID));
  }

  @Test
  public void testNonMetadataWithNullParentHasNoTimeout() throws Exception {
    // Non-metadata with parentStatement=null should have timeout=0 (infinite)
    // Use a short poll interval so the test completes quickly
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            JDBC_URL,
            new Properties() {
              {
                setProperty("MetadataOperationTimeout", "1");
              }
            });
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);

    CreateSessionResponse sessionResponse = new CreateSessionResponse().setSessionId(SESSION_ID);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(sessionResponse);
    connection.open();

    // Return SUCCEEDED immediately so the test completes
    ExecuteStatementResponse executeResponse =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(new StatementStatus().setState(StatementState.SUCCEEDED));

    when(apiClient.execute(
            argThat(req -> req != null && STATEMENT_PATH.equals(req.getUrl())),
            eq(ExecuteStatementResponse.class)))
        .thenReturn(executeResponse);

    // Non-METADATA with parentStatement=null: no timeout applied, should succeed
    assertDoesNotThrow(
        () ->
            databricksSdkClient.executeStatement(
                "SELECT 1",
                warehouse,
                new java.util.HashMap<>(),
                StatementType.SQL,
                connection.getSession(),
                null,
                null));
  }

  @Test
  public void testServerSideTimeoutThrowsTimeoutException() throws Exception {

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        spy(new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient));
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);

    // Mock session creation
    CreateSessionResponse sessionResponse = new CreateSessionResponse().setSessionId(SESSION_ID);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(sessionResponse);
    connection.open();

    // Create statement with a long client timeout (server times out first)
    DatabricksStatement statement = new DatabricksStatement(connection);
    statement.setMaxRows(100);
    statement.setQueryTimeout(300); // 300 seconds - server will timeout before this

    // Mock server-side timeout: server returns FAILED state with sqlState="57KD0"
    ExecuteStatementResponse executeResponse =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(
                new StatementStatus()
                    .setState(StatementState.FAILED)
                    .setSqlState(QUERY_EXECUTION_TIMEOUT_SQLSTATE) // Server-side timeout SQL state
                    .setError(
                        new ServiceError()
                            .setMessage("Statement has timed out after 10 seconds.")
                            .setErrorCode(ServiceErrorCode.BAD_REQUEST)));

    // Set up mock response
    when(apiClient.execute(
            argThat(req -> req != null && STATEMENT_PATH.equals(req.getUrl())),
            eq(ExecuteStatementResponse.class)))
        .thenReturn(executeResponse);

    // Verify that DatabricksTimeoutException is thrown
    assertThrows(
        DatabricksTimeoutException.class,
        () ->
            databricksSdkClient.executeStatement(
                STATEMENT,
                warehouse,
                sqlParams,
                StatementType.QUERY,
                connection.getSession(),
                statement,
                null));
  }

  @Test
  public void testDecimalTypeWithValidPrecisionAndScale() throws DatabricksSQLException {
    BigDecimal decimalValue = new BigDecimal("123.45"); // precision: 5, scale: 2
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    ImmutableSqlParameter parameter =
        ImmutableSqlParameter.builder().cardinal(0).type(DECIMAL).value(decimalValue).build();

    StatementParameterListItem result = databricksSdkClient.mapToParameterListItem(parameter);

    assertEquals("DECIMAL(5,2)", result.getType());
    assertEquals("123.45", result.getValue());
  }

  @ParameterizedTest
  @MethodSource("com.databricks.jdbc.api.impl.DatabricksPreparedStatementTest#decimalWireBindings")
  void testDecimalBindingPreservesValue(
      Object value,
      int targetType,
      String expectedValue,
      String expectedType,
      boolean useSetBigDecimal)
      throws Exception {
    setupClientMocks(true, false);
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient client =
        new DatabricksSdkClient(context, statementExecutionService, apiClient);
    DatabricksConnection connection = new DatabricksConnection(context, client);
    connection.open();
    DatabricksPreparedStatement prepared = new DatabricksPreparedStatement(connection, "SELECT ?");
    if (useSetBigDecimal) {
      prepared.setBigDecimal(1, (BigDecimal) value);
    } else {
      prepared.setObject(1, value, targetType);
    }
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) prepared.getParameterMetaData();
    StatementParameterListItem parameter =
        client.mapToParameterListItem(metadata.getParameterBindings().get(1));
    assertEquals(expectedType, parameter.getType());
    assertEquals(expectedValue, parameter.getValue());
    assertEquals(1, ((PositionalStatementParameterListItem) parameter).getOrdinal());
    BatchParameterSet parameterSet = BatchParameterSet.from(metadata.getParameterBindings());
    prepared.setObject(1, null, targetType);
    client.executeStatementBatch(
        "INSERT INTO target VALUES (?)",
        warehouse,
        List.of(parameterSet, BatchParameterSet.from(metadata.getParameterBindings())),
        StatementType.UPDATE,
        connection.getSession(),
        prepared);
    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient, atLeastOnce()).serialize(captor.capture());
    List<StatementParameterSet> parameterSets =
        new ArrayList<>(captor.getValue().getParameterSets());
    StatementParameterListItem batched = parameterSets.get(0).getParameters().iterator().next();
    assertEquals(expectedType, batched.getType());
    assertEquals(expectedValue, batched.getValue());
    assertEquals(0, ((PositionalStatementParameterListItem) batched).getOrdinal());
    assertNull(parameterSets.get(1).getParameters().iterator().next().getValue());
  }

  @Test
  public void testDecimalTypeWithScaleGreaterThanPrecision() throws DatabricksSQLException {
    BigDecimal decimalValue = new BigDecimal("0.000123"); // scale: 6, precision: 3
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    ImmutableSqlParameter parameter =
        ImmutableSqlParameter.builder().cardinal(1).type(DECIMAL).value(decimalValue).build();

    StatementParameterListItem result = databricksSdkClient.mapToParameterListItem(parameter);

    assertEquals("DECIMAL(6,6)", result.getType());
    assertEquals("0.000123", result.getValue());
  }

  @Test
  public void testNonDecimalType() throws DatabricksSQLException {
    ImmutableSqlParameter parameter =
        ImmutableSqlParameter.builder().cardinal(2).type(STRING).value(TEST_STRING).build();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    StatementParameterListItem result = databricksSdkClient.mapToParameterListItem(parameter);

    assertEquals("STRING", result.getType());
    assertEquals(TEST_STRING, result.getValue());
  }

  @Test
  public void testNullValue() throws DatabricksSQLException {
    ImmutableSqlParameter parameter =
        ImmutableSqlParameter.builder().cardinal(3).type(INT).value(null).build();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    StatementParameterListItem result = databricksSdkClient.mapToParameterListItem(parameter);

    assertEquals("INT", result.getType());
    assertNull(result.getValue());
  }

  @Test
  public void testCreateSessionWithSSLCertificatePathError() throws Exception {

    File wrongTrustStore = File.createTempFile("wrong-trust-store", ".jks");
    wrongTrustStore.deleteOnExit();
    ConfiguratorUtilsTest.createDummyStore(
        wrongTrustStore.getAbsolutePath(), "JKS", DEFAULT_KEYSTORE_PASSWORD, "wrong-ca", false);

    SSLHandshakeException sslException =
        new SSLHandshakeException(
            "PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target");

    DatabricksError sslError = mock(DatabricksError.class);
    when(sslError.getMessage()).thenReturn(sslException.getMessage());
    when(sslError.getCause()).thenReturn(sslException);

    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenThrow(sslError);

    Properties props = new Properties();
    props.setProperty("SSLTrustStore", wrongTrustStore.getAbsolutePath());
    props.setProperty("SSLTrustStorePwd", DEFAULT_KEYSTORE_PASSWORD);
    props.setProperty("SSLTrustStoreType", "JKS");

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, props);
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    // Assert that createSession throws a DatabricksSQLException with actionable error message
    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> databricksSdkClient.createSession(warehouse, null, null, null));

    String errorMessage = exception.getMessage();

    // Verify that we get the exact SSL error message
    String expectedErrorMessage =
        String.format(
            "Unable to find certification path to requested target in truststore: %s\n\n"
                + "SSL Error: PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target\n\n"
                + "Details: TLS handshake failure due to TLS Certificate of server being connected is not in the configured truststore.\n\n"
                + "Next steps:\n"
                + "- Make sure that the connection string has the appropriate Databricks workspace FQDN.\n\n"
                + "- Verify the configured truststore path and make sure the required certificates are imported.\n"
                + "  .   PEM certificate chain of the warehouse endpoint can be fetched using \"openssl s_client -connect sample-host.18.azuredatabricks.net:443 -showcerts\"\n"
                + "  .   Reference KB article with troubleshooting steps.\n",
            wrongTrustStore.getAbsolutePath());
    assertEquals(expectedErrorMessage, errorMessage);

    // Clean up
    wrongTrustStore.delete();
  }

  @Test
  public void testCreateSessionWithNonSSLError() throws IOException, DatabricksSQLException {

    DatabricksError nonSSLError = new DatabricksError("500", "Some other error", 500);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenThrow(nonSSLError);

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> databricksSdkClient.createSession(warehouse, null, null, null));

    assertEquals(
        "Error while establishing a connection in databricks: Some other error (HTTP 500)",
        exception.getMessage());
    assertEquals(DatabricksDriverErrorCode.CONNECTION_ERROR.name(), exception.getSQLState());
    assertSame(nonSSLError, exception.getCause());
  }

  private static ImmutableSqlParameter getSqlParam(
      int parameterIndex, Object x, String databricksType) {
    return ImmutableSqlParameter.builder()
        .type(DatabricksTypeUtil.getColumnInfoType(databricksType))
        .value(x)
        .cardinal(parameterIndex)
        .build();
  }

  private StatementParameterListItem getParam(String type, String value, int ordinal) {
    return new PositionalStatementParameterListItem()
        .setOrdinal(ordinal)
        .setType(type)
        .setValue(value);
  }

  @Test
  public void testSeaSyncMetadataHeaderIsAdded() throws Exception {
    // Test that x-databricks-sea-can-run-fully-sync header is added for SEA + METADATA + sync
    setupClientMocks(true, false);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    // Execute a metadata request (synchronous)
    databricksSdkClient.executeStatement(
        "SHOW CATALOGS",
        warehouse,
        new HashMap<>(),
        StatementType.METADATA,
        connection.getSession(),
        statement,
        null);

    // Verify that the request was made with the correct header
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers != null
                      && "true".equals(headers.get("x-databricks-sea-can-run-fully-sync"));
                }),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testSeaSyncMetadataHeaderNotAddedForAsyncExecution() throws Exception {
    // Test that header is NOT added for async execution
    setupClientMocks(false, true);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    // Execute an async statement
    databricksSdkClient.executeStatementAsync(
        "SELECT * FROM table", warehouse, new HashMap<>(), connection.getSession(), statement);

    // Verify that the request was made WITHOUT the header
    verify(apiClient)
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers == null
                      || !headers.containsKey("x-databricks-sea-can-run-fully-sync");
                }),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testSeaSyncMetadataHeaderNotAddedForQueryType() throws Exception {
    // Test that header is NOT added for non-METADATA statement types
    setupClientMocks(true, false);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    // Execute a regular query (not metadata)
    databricksSdkClient.executeStatement(
        "SELECT * FROM table",
        warehouse,
        new HashMap<>(),
        StatementType.QUERY,
        connection.getSession(),
        statement,
        null);

    // Verify that the request was made WITHOUT the header
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers == null
                      || !headers.containsKey("x-databricks-sea-can-run-fully-sync");
                }),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testSeaSyncMetadataHeaderNotAddedWhenDisabled() throws Exception {
    // Test that header is NOT added when the URL parameter is disabled
    setupClientMocks(true, false);
    String urlWithDisabledFlag =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;EnableSeaSyncMetadata=0;";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(urlWithDisabledFlag, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    // Execute a metadata request (should NOT add header because flag is disabled)
    databricksSdkClient.executeStatement(
        "SHOW CATALOGS",
        warehouse,
        new HashMap<>(),
        StatementType.METADATA,
        connection.getSession(),
        statement,
        null);

    // Verify that the request was made WITHOUT the header
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers == null
                      || !headers.containsKey("x-databricks-sea-can-run-fully-sync");
                }),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testMetadataOperationTypeHeaderIsAdded() throws Exception {
    // Test that X-Databricks-Metadata-Operation-Type header is added when metadataOperationType is
    // provided
    setupClientMocks(true, false);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    // Execute a metadata request with MetadataOperationType
    databricksSdkClient.executeStatement(
        "SHOW CATALOGS",
        warehouse,
        new HashMap<>(),
        StatementType.METADATA,
        connection.getSession(),
        statement,
        MetadataOperationType.GET_CATALOGS);

    // Verify that the request was made with the correct metadata operation type header
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers != null
                      && "GetCatalogs".equals(headers.get("X-Databricks-Metadata-Operation-Type"));
                }),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testMetadataOperationTypeHeaderNotAddedWhenNull() throws Exception {
    // Test that X-Databricks-Metadata-Operation-Type header is NOT added when metadataOperationType
    // is null
    setupClientMocks(true, false);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    // Execute a metadata request without MetadataOperationType
    databricksSdkClient.executeStatement(
        "SHOW CATALOGS",
        warehouse,
        new HashMap<>(),
        StatementType.METADATA,
        connection.getSession(),
        statement,
        null);

    // Verify that the request was made WITHOUT the metadata operation type header
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers == null
                      || !headers.containsKey("X-Databricks-Metadata-Operation-Type");
                }),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testMetadataOperationTypeHeaderWithGetTables() throws Exception {
    // Test that header value matches the enum's getHeaderValue() for GET_TABLES
    setupClientMocks(true, false);
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    // Execute a metadata request with GET_TABLES
    databricksSdkClient.executeStatement(
        "SHOW TABLES",
        warehouse,
        new HashMap<>(),
        StatementType.METADATA,
        connection.getSession(),
        statement,
        MetadataOperationType.GET_TABLES);

    // Verify that the request was made with the correct header value from the enum
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers != null
                      && MetadataOperationType.GET_TABLES
                          .getHeaderValue()
                          .equals(headers.get("X-Databricks-Metadata-Operation-Type"));
                }),
            eq(ExecuteStatementResponse.class));
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataOperationType.class,
      names = {
        "GET_CATALOGS",
        "GET_SCHEMAS",
        "GET_TABLES",
        "GET_COLUMNS",
        "GET_FUNCTIONS",
        "GET_PRIMARY_KEYS",
        "GET_CROSS_REFERENCE"
      })
  public void testSupportedOperationsRequestThriftNativeMetadata(
      MetadataOperationType operationType) throws Exception {
    DatabricksResultSet resultSet =
        executeMetadataOperation(operationType, true, Boolean.TRUE, new ArrayList<>());

    assertTrue(resultSet.isThriftNativeMetadataResult());
    verifyNativeMetadataHeader(operationType, true);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(booleans = false)
  public void testNativeMetadataSchemaDoesNotOverrideManifestFlag(Boolean manifestFlag)
      throws Exception {
    DatabricksResultSet resultSet =
        executeMetadataOperation(
            MetadataOperationType.GET_COLUMNS,
            true,
            manifestFlag,
            List.of(
                new ColumnInfo()
                    .setName("ORDINAL_POSITION")
                    .setTypeName(STRING)
                    .setTypeText("STRING")));

    assertFalse(resultSet.isThriftNativeMetadataResult());
  }

  @Test
  public void testNativeMetadataManifestFlagDoesNotDependOnRequestHeader() throws Exception {
    DatabricksResultSet resultSet =
        executeMetadataOperation(
            MetadataOperationType.GET_COLUMNS, false, Boolean.TRUE, new ArrayList<>());

    assertTrue(resultSet.isThriftNativeMetadataResult());
    verifyNativeMetadataHeader(MetadataOperationType.GET_COLUMNS, false);
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataOperationType.class,
      names = {"GET_PROCEDURES", "GET_PROCEDURE_COLUMNS"})
  public void testUnsupportedOperationDoesNotRequestThriftNativeMetadata(
      MetadataOperationType operationType) throws Exception {
    DatabricksResultSet resultSet =
        executeMetadataOperation(operationType, true, null, new ArrayList<>());

    assertFalse(resultSet.isThriftNativeMetadataResult());
    verifyNativeMetadataHeader(operationType, false);
  }

  private DatabricksResultSet executeMetadataOperation(
      MetadataOperationType operationType,
      boolean enableThriftNativeMetadata,
      Boolean manifestFlag,
      List<ColumnInfo> manifestColumns)
      throws Exception {
    setupClientMocks(true, false, manifestColumns, manifestFlag);
    String jdbcUrl =
        enableThriftNativeMetadata ? JDBC_URL + "EnableThriftNativeMetadata=1;" : JDBC_URL;
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrl, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();

    return databricksSdkClient.executeStatement(
        "metadata query",
        warehouse,
        new HashMap<>(),
        StatementType.METADATA,
        connection.getSession(),
        new DatabricksStatement(connection),
        operationType);
  }

  private void verifyNativeMetadataHeader(MetadataOperationType operationType, boolean expected)
      throws IOException {
    verify(apiClient, atLeastOnce())
        .execute(
            argThat(
                req -> {
                  Map<String, String> headers = req.getHeaders();
                  return headers != null
                      && operationType
                          .getHeaderValue()
                          .equals(headers.get("X-Databricks-Metadata-Operation-Type"))
                      && Objects.equals(
                          expected ? "true" : null,
                          headers.get("X-Databricks-Require-Thrift-Native-Metadata"));
                }),
            eq(ExecuteStatementResponse.class));
  }

  @Test
  public void testExecuteStatementWithClosedStatus() throws Exception {
    // Set up connection and statement
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);

    // Mock session creation
    CreateSessionResponse sessionResponse = new CreateSessionResponse().setSessionId(SESSION_ID);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(sessionResponse);
    connection.open();

    DatabricksStatement statement = spy(new DatabricksStatement(connection));
    statement.setMaxRows(100);

    // Create a response with CLOSED status
    StatementStatus closedStatus = new StatementStatus().setState(StatementState.CLOSED);
    ExecuteStatementResponse closedResponse =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(closedStatus)
            .setResult(resultData)
            .setManifest(
                new ResultManifest()
                    .setFormat(Format.JSON_ARRAY)
                    .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L))
                    .setTotalRowCount(0L));

    when(apiClient.execute(any(Request.class), any()))
        .thenAnswer(
            invocationOnMock -> {
              Request req = invocationOnMock.getArgument(0, Request.class);
              if (req.getUrl().equals(STATEMENT_PATH)) {
                return closedResponse;
              } else if (req.getUrl().equals(String.format(WAREHOUSE_SESSION_PATH, WAREHOUSE_ID))) {
                return sessionResponse;
              }
              return null;
            });

    // Execute statement
    databricksSdkClient.executeStatement(
        STATEMENT,
        warehouse,
        new HashMap<>(),
        StatementType.QUERY,
        connection.getSession(),
        statement,
        null);

    // Verify that markDirectResultsReceived was called on the statement
    verify(statement, times(1)).markDirectResultsReceived();
  }

  @Test
  public void testExecuteStatementWithClosedStatusAndNoParentStatement() throws Exception {
    // Set up connection without parent statement
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);

    // Mock session creation
    CreateSessionResponse sessionResponse = new CreateSessionResponse().setSessionId(SESSION_ID);
    when(apiClient.execute(any(Request.class), eq(CreateSessionResponse.class)))
        .thenReturn(sessionResponse);
    connection.open();

    // Create a response with CLOSED status
    StatementStatus closedStatus = new StatementStatus().setState(StatementState.CLOSED);
    ExecuteStatementResponse closedResponse =
        new ExecuteStatementResponse()
            .setStatementId(STATEMENT_ID.toSQLExecStatementId())
            .setStatus(closedStatus)
            .setResult(resultData)
            .setManifest(
                new ResultManifest()
                    .setFormat(Format.JSON_ARRAY)
                    .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L))
                    .setTotalRowCount(0L));

    when(apiClient.execute(any(Request.class), any()))
        .thenAnswer(
            invocationOnMock -> {
              Request req = invocationOnMock.getArgument(0, Request.class);
              if (req.getUrl().equals(STATEMENT_PATH)) {
                return closedResponse;
              } else if (req.getUrl().equals(String.format(WAREHOUSE_SESSION_PATH, WAREHOUSE_ID))) {
                return sessionResponse;
              }
              return null;
            });

    // Execute statement with null parent statement - should not throw
    assertDoesNotThrow(
        () ->
            databricksSdkClient.executeStatement(
                STATEMENT,
                warehouse,
                new HashMap<>(),
                StatementType.QUERY,
                connection.getSession(),
                null,
                null));
  }

  @Test
  public void testGetResultChunks_DatabricksError_throwsSQLException() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    // Simulate a 404 from the server (result expired)
    when(apiClient.execute(any(Request.class), eq(ResultData.class)))
        .thenThrow(new DatabricksError("404", "Results have expired", 404));

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> databricksSdkClient.getResultChunks(STATEMENT_ID, 0, 0));

    assertTrue(exception.getMessage().contains("Results have expired"));
    assertNotNull(exception.getCause());
  }

  @Test
  public void testGetResultChunksData_DatabricksError_throwsSQLException() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    // Simulate a 404 from the server (result expired)
    when(apiClient.execute(any(Request.class), eq(ResultData.class)))
        .thenThrow(new DatabricksError("404", "Results have expired", 404));

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> databricksSdkClient.getResultChunksData(STATEMENT_ID, 0));

    assertTrue(exception.getMessage().contains("Results have expired"));
    assertNotNull(exception.getCause());
  }

  // =========================================================================
  // checkStatementAlive
  // =========================================================================

  @Test
  public void testCheckStatementAlive_succeededState_returnsTrue() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus status = new StatementStatus().setState(StatementState.SUCCEEDED);

    when(apiClient.execute(any(Request.class), eq(StatementStatus.class))).thenReturn(status);

    assertTrue(databricksSdkClient.checkStatementAlive(STATEMENT_ID));
  }

  @Test
  public void testCheckStatementAlive_runningState_returnsTrue() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus status = new StatementStatus().setState(StatementState.RUNNING);

    when(apiClient.execute(any(Request.class), eq(StatementStatus.class))).thenReturn(status);

    assertTrue(databricksSdkClient.checkStatementAlive(STATEMENT_ID));
  }

  @Test
  public void testCheckStatementAlive_nullStateAssumesAlive() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    when(apiClient.execute(any(Request.class), eq(StatementStatus.class)))
        .thenReturn(new StatementStatus());

    assertTrue(databricksSdkClient.checkStatementAlive(STATEMENT_ID));
  }

  @Test
  public void testCheckStatementAlive_canceledState_returnsFalse() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus status = new StatementStatus().setState(StatementState.CANCELED);

    when(apiClient.execute(any(Request.class), eq(StatementStatus.class))).thenReturn(status);

    assertFalse(databricksSdkClient.checkStatementAlive(STATEMENT_ID));
  }

  @Test
  public void testCheckStatementAlive_closedState_returnsFalse() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus status = new StatementStatus().setState(StatementState.CLOSED);

    when(apiClient.execute(any(Request.class), eq(StatementStatus.class))).thenReturn(status);

    assertFalse(databricksSdkClient.checkStatementAlive(STATEMENT_ID));
  }

  @Test
  public void testCheckStatementAlive_failedState_returnsFalse() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    StatementStatus status = new StatementStatus().setState(StatementState.FAILED);

    when(apiClient.execute(any(Request.class), eq(StatementStatus.class))).thenReturn(status);

    assertFalse(databricksSdkClient.checkStatementAlive(STATEMENT_ID));
  }

  @Test
  public void testCheckStatementAlive_exceptionWrapped() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    when(apiClient.execute(any(Request.class), eq(StatementStatus.class)))
        .thenThrow(new RuntimeException("Network error"));

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> databricksSdkClient.checkStatementAlive(STATEMENT_ID));
    assertTrue(exception.getMessage().contains("Heartbeat status check failed"));
  }

  @Test
  public void testWaitTimeout_directResultsDisabled_usesAsyncZero() throws Exception {
    setupClientMocks(true, false);
    // EnableDirectResults=0 -> getDirectResultMode() is false
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL + "EnableDirectResults=0", new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    databricksSdkClient.executeStatement(
        STATEMENT,
        warehouse,
        sqlParams,
        StatementType.QUERY,
        connection.getSession(),
        statement,
        null);

    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient, atLeastOnce()).serialize(captor.capture());
    // Direct results disabled -> async (0s), not the hybrid 10s path that truncates (ES-1714092).
    assertEquals("0s", captor.getValue().getWaitTimeout());
  }

  @Test
  public void testWaitTimeout_directResultsEnabled_leftUnset() throws Exception {
    setupClientMocks(true, false);
    // Default JDBC_URL has direct results enabled -> getDirectResultMode() is true
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);
    DatabricksConnection connection =
        new DatabricksConnection(connectionContext, databricksSdkClient);
    connection.open();
    DatabricksStatement statement = new DatabricksStatement(connection);

    databricksSdkClient.executeStatement(
        STATEMENT,
        warehouse,
        sqlParams,
        StatementType.QUERY,
        connection.getSession(),
        statement,
        null);

    ArgumentCaptor<ExecuteStatementRequest> captor =
        ArgumentCaptor.forClass(ExecuteStatementRequest.class);
    verify(apiClient, atLeastOnce()).serialize(captor.capture());
    // Direct results enabled -> WaitTimeout left unset (true SEA direct results).
    assertNull(captor.getValue().getWaitTimeout());
  }

  // =========================================================================
  // getResultChunks — row_offset bounded-SEA contract
  // =========================================================================

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"1"})
  public void testGetResultChunks_boundedSeaEnabled_appendsRowOffset(String boundedSea)
      throws Exception {
    Properties props = new Properties();
    if (boundedSea != null) {
      props.setProperty("UseBoundedSeaApi", boundedSea);
    }
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, props);
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    when(apiClient.execute(any(Request.class), eq(ResultData.class))).thenReturn(new ResultData());

    databricksSdkClient.getResultChunks(STATEMENT_ID, 2L, 450L);

    ArgumentCaptor<Request> reqCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(reqCaptor.capture(), eq(ResultData.class));
    String path = reqCaptor.getValue().getUrl();
    assertTrue(
        path.contains("?row_offset=450"),
        "Bounded SEA must append ?row_offset=<offset> to the chunk path, got: " + path);
  }

  @Test
  public void testGetResultChunks_boundedSeaDisabled_noRowOffset() throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, props);
    DatabricksSdkClient databricksSdkClient =
        new DatabricksSdkClient(connectionContext, statementExecutionService, apiClient);

    when(apiClient.execute(any(Request.class), eq(ResultData.class))).thenReturn(new ResultData());

    databricksSdkClient.getResultChunks(STATEMENT_ID, 2L, 450L);

    ArgumentCaptor<Request> reqCaptor = ArgumentCaptor.forClass(Request.class);
    verify(apiClient).execute(reqCaptor.capture(), eq(ResultData.class));
    String path = reqCaptor.getValue().getUrl();
    assertFalse(
        path.contains("row_offset"), "Non-bounded path must NOT append row_offset, got: " + path);
  }

  private static void assertApcComputeBody(Request request) {
    String body = request.getBodyString();
    assertNotNull(body, "APC request must have a JSON body: " + request);
    assertTrue(body.contains("\"backend_compute\""), "Missing backend_compute: " + body);
    assertTrue(body.contains("\"cluster_id\":\"" + CLUSTER_ID + "\""), body);
    assertFalse(body.contains("\"warehouse_id\""), "APC request must omit warehouse_id: " + body);
  }

  private static ResultManifest emptyJsonManifest() {
    return new ResultManifest()
        .setFormat(Format.JSON_ARRAY)
        .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L))
        .setTotalChunkCount(1L)
        .setTotalRowCount(0L);
  }

  private static ResultData emptyJsonResult() {
    return new ResultData().setChunkIndex(0L).setRowCount(0L).setDataArray(Collections.emptyList());
  }

  private static void assertBackendComputeQuery(Request request) {
    assertNull(request.getBodyString(), "APC query-targeted request must not have a body");
    assertEquals(
        Collections.singletonList(CLUSTER_ID),
        request.getQuery().get("backend_compute.all_purpose_cluster_compute.cluster_id"),
        "APC request must carry the nested backend-compute query: " + request);
    assertFalse(
        request.getQuery().containsKey("warehouse_id"),
        "APC request must omit warehouse_id: " + request);
  }
}
