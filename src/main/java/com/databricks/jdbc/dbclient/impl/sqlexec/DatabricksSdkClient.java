package com.databricks.jdbc.dbclient.impl.sqlexec;

import static com.databricks.jdbc.common.DatabricksJdbcConstants.JSON_HTTP_HEADERS;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.OPERATION_CANCELLED_SQLSTATE;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.QUERY_EXECUTION_TIMEOUT_SQLSTATE;
import static com.databricks.jdbc.common.EnvironmentVariables.DEFAULT_RESULT_ROW_LIMIT;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.DECIMAL;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.getDecimalTypeString;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.getParameterValueString;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.isDecimalWithinBounds;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.normalizeDecimal;
import static com.databricks.jdbc.common.util.SqlStateClassifier.classifyTransientSqlState;
import static com.databricks.jdbc.dbclient.impl.sqlexec.PathConstants.*;

import com.databricks.jdbc.api.impl.*;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.*;
import com.databricks.jdbc.common.DatabricksClientConfiguratorManager;
import com.databricks.jdbc.common.IDatabricksComputeResource;
import com.databricks.jdbc.common.util.DatabricksThreadContextHolder;
import com.databricks.jdbc.common.util.UserAgentManager;
import com.databricks.jdbc.dbclient.IDatabricksClient;
import com.databricks.jdbc.dbclient.impl.common.ClientConfigurator;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.common.TimeoutHandler;
import com.databricks.jdbc.dbclient.impl.common.TracingUtil;
import com.databricks.jdbc.dbclient.impl.http.DatabricksHttpRetryHandler;
import com.databricks.jdbc.exception.*;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.client.sqlexec.*;
import com.databricks.jdbc.model.client.sqlexec.ExecuteStatementRequest;
import com.databricks.jdbc.model.client.sqlexec.ExecuteStatementResponse;
import com.databricks.jdbc.model.client.sqlexec.GetStatementResponse;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TProtocolVersion;
import com.databricks.jdbc.model.core.ChunkLinkFetchResult;
import com.databricks.jdbc.model.core.Disposition;
import com.databricks.jdbc.model.core.ExternalLink;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.SessionVersion;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.core.ApiClient;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.core.DatabricksException;
import com.databricks.sdk.core.http.HttpClient;
import com.databricks.sdk.core.http.Request;
import com.databricks.sdk.core.http.Response;
import com.databricks.sdk.service.sql.*;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.MapMaker;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.math.BigDecimal;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.PortUnreachableException;
import java.net.URI;
import java.net.URL;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.*;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.apache.http.HttpStatus;

/** Implementation of IDatabricksClient interface using Databricks Java SDK. */
public class DatabricksSdkClient implements IDatabricksClient {

  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(DatabricksSdkClient.class);
  private static final String SYNC_TIMEOUT_VALUE = "10s";
  private static final String ASYNC_TIMEOUT_VALUE = "0s";
  private static final String FAST_SESSION_EXECUTION_MODE = "FAST";
  private static final String REALTIME_SESSION_HEADER = "x-databricks-rt-session";
  private static final String HEADER_METADATA_OPERATION_TYPE =
      "X-Databricks-Metadata-Operation-Type";
  private static final String HEADER_REQUIRE_THRIFT_NATIVE_METADATA =
      "X-Databricks-Require-Thrift-Native-Metadata";

  private final IDatabricksConnectionContext connectionContext;
  private final ClientConfigurator clientConfigurator;
  private final String customerUserAgentSegment;
  private volatile ApiClient apiClient;
  private Long negotiatedProtocolVersion;

  private static final class CreateSessionHttpRequest extends Request {
    boolean realtimeSession;

    CreateSessionHttpRequest(String path, String body) {
      super(Request.POST, path, body);
    }
  }

  public DatabricksSdkClient(IDatabricksConnectionContext connectionContext)
      throws DatabricksParsingException, DatabricksHttpException {
    this.connectionContext = connectionContext;
    this.clientConfigurator =
        DatabricksClientConfiguratorManager.getInstance().getConfigurator(connectionContext);
    this.customerUserAgentSegment =
        UserAgentManager.customerUserAgentSegment(connectionContext.getCustomerUserAgent());
    this.apiClient = newApiClient();
  }

  @VisibleForTesting
  public DatabricksSdkClient(
      IDatabricksConnectionContext connectionContext,
      StatementExecutionService statementExecutionService,
      ApiClient apiClient)
      throws DatabricksParsingException, DatabricksHttpException {
    this.connectionContext = connectionContext;
    this.clientConfigurator =
        DatabricksClientConfiguratorManager.getInstance().getConfigurator(connectionContext);
    this.customerUserAgentSegment =
        UserAgentManager.customerUserAgentSegment(connectionContext.getCustomerUserAgent());
    this.apiClient = apiClient;
  }

  @VisibleForTesting
  void setNegotiatedProtocolVersion(Long negotiatedProtocolVersion) {
    this.negotiatedProtocolVersion = negotiatedProtocolVersion;
  }

  private boolean negotiatedAtLeast(TProtocolVersion minimum) {
    return negotiatedProtocolVersion != null && negotiatedProtocolVersion >= minimum.getValue();
  }

  private ApiClient newApiClient() {
    return buildApiClient(
        clientConfigurator.getDatabricksConfig(),
        customerUserAgentSegment,
        connectionContext.isSeaResponseCompressionEnabled(),
        connectionContext);
  }

  @VisibleForTesting
  static ApiClient buildApiClient(
      DatabricksConfig config,
      String customerUserAgentSegment,
      boolean responseCompressionEnabled) {
    return buildApiClient(config, customerUserAgentSegment, responseCompressionEnabled, null);
  }

  /**
   * Builds the SEA API client. Status-code retries follow the driver's retry properties ({@code
   * RateLimitRetry*}, {@code TemporarilyUnavailableRetry*}, {@code ApiRetriable*}) through {@link
   * DatabricksHttpRetryHandler}'s rules; the SDK only retries requests that were never sent. A null
   * {@code retryContext} disables the driver's status-code retries.
   */
  @VisibleForTesting
  static ApiClient buildApiClient(
      DatabricksConfig config,
      String customerUserAgentSegment,
      boolean responseCompressionEnabled,
      IDatabricksConnectionContext retryContext) {
    return buildApiClient(
        config, customerUserAgentSegment, responseCompressionEnabled, retryContext, Thread::sleep);
  }

  @VisibleForTesting
  static ApiClient buildApiClient(
      DatabricksConfig config,
      String customerUserAgentSegment,
      boolean responseCompressionEnabled,
      IDatabricksConnectionContext retryContext,
      RetrySleeper sleeper) {
    HttpClient transport = config.getHttpClient();
    HttpClient delegate = transport;
    // Weak identity keys survive the SDK's URL mutations without retaining failed requests.
    Map<Request, DriverRetryState> retryStates = new MapMaker().weakKeys().makeMap();
    // Always wrap the transport so CreateSession response headers can determine follow-up routing.
    transport =
        request -> {
          if (customerUserAgentSegment != null) {
            String userAgent = request.getHeaders().get("User-Agent");
            if (userAgent != null) {
              request.withHeader(
                  "User-Agent",
                  UserAgentManager.orderSeaUserAgent(userAgent, customerUserAgentSegment));
            }
          }
          if (!responseCompressionEnabled) {
            request.withHeader("Accept-Encoding", "identity");
          }
          DriverRetryState retryState =
              retryStates.computeIfAbsent(request, ignored -> new DriverRetryState());
          Response response =
              executeWithDriverRetries(
                  delegate, request, retryContext, retryState, config::authenticate, sleeper);
          retryStates.remove(request);
          if (request instanceof CreateSessionHttpRequest) {
            String header = response.getFirstHeader(REALTIME_SESSION_HEADER);
            ((CreateSessionHttpRequest) request).realtimeSession =
                header != null && "true".equalsIgnoreCase(header.trim());
          }
          return response;
        };
    return new ApiClient.Builder()
        .withDatabricksConfig(config)
        .withHttpClient(transport)
        .withRetryStrategyPicker(
            request -> {
              // The SDK selects once per logical call, not again for its connection retries.
              retryStates.put(request, new DriverRetryState());
              return DatabricksSdkClient::isRequestNotSent;
            })
        .build();
  }

  private static final class DriverRetryState {
    final DatabricksHttpRetryHandler.RetryBudget budget =
        new DatabricksHttpRetryHandler.RetryBudget();
    int executionCount = 1;
  }

  /** Waits before a driver-level retry. Tests inject a no-op so they do not sleep for real. */
  @FunctionalInterface
  interface RetrySleeper {
    void sleep(long millis) throws InterruptedException;
  }

  /** Sends {@code request}, retrying retryable status codes as the Thrift client does. */
  private static Response executeWithDriverRetries(
      HttpClient delegate,
      Request request,
      IDatabricksConnectionContext retryContext,
      DriverRetryState retryState,
      Supplier<Map<String, String>> authenticate,
      RetrySleeper sleeper)
      throws IOException {
    for (; ; retryState.executionCount++) {
      Response response = delegate.execute(request);
      int statusCode = response.getStatusCode();
      if (retryContext == null
          || request.isBodyStreaming()
          || !DatabricksHttpRetryHandler.isStatusCodeRetryable(retryContext, statusCode)) {
        return response;
      }
      int delaySeconds =
          DatabricksHttpRetryHandler.nextRetryDelaySeconds(
              retryContext,
              statusCode,
              retryAfterSeconds(response),
              retryState.executionCount,
              request::getMethod,
              retryState.budget,
              retryRequestDescription(request, statusCode));
      if (delaySeconds < 0) {
        return response;
      }
      LOGGER.debug(
          "Retrying {} after HTTP {} in {}s (attempt {})",
          request.getMethod(),
          statusCode,
          delaySeconds,
          retryState.executionCount + 1);
      if (response.getBody() != null) {
        response.getBody().close();
      }
      try {
        sleeper.sleep(1000L * delaySeconds);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("Interrupted while waiting to retry the request");
      }
      // Tokens can expire during a long wait: re-authenticate before each resend, as the SDK does.
      request.withHeaders(authenticate.get());
    }
  }

  @VisibleForTesting
  static String retryRequestDescription(Request request, int statusCode) {
    String path = URI.create(request.getUrl()).getRawPath();
    if (path == null || path.isEmpty()) {
      path = "/";
    }
    return "HTTP " + statusCode + " " + request.getMethod() + " " + path;
  }

  /** The Retry-After value in whole seconds, or -1 when it is absent or not a number of seconds. */
  private static int retryAfterSeconds(Response response) {
    String value = response.getFirstHeader("Retry-After");
    if (value == null) {
      return -1;
    }
    try {
      int seconds = Integer.parseInt(value.trim());
      return seconds >= 0 ? seconds : -1;
    } catch (NumberFormatException e) {
      return -1;
    }
  }

  /**
   * SDK retry rule: only failures before the request reached the server (connect, connect timeout,
   * DNS, route). A read timeout is not one of them.
   */
  @VisibleForTesting
  static boolean isRequestNotSent(DatabricksError error) {
    for (Throwable cause = error.getCause(); cause != null; cause = cause.getCause()) {
      if (cause instanceof ConnectException
          || cause instanceof org.apache.http.conn.ConnectTimeoutException
          || cause instanceof UnknownHostException
          || cause instanceof NoRouteToHostException
          || cause instanceof PortUnreachableException) {
        return true;
      }
    }
    return false;
  }

  @Override
  public IDatabricksConnectionContext getConnectionContext() {
    return connectionContext;
  }

  @Override
  public ImmutableSessionInfo createSession(
      IDatabricksComputeResource computeResource,
      String catalog,
      String schema,
      Map<String, String> sessionConf)
      throws DatabricksSQLException {
    // TODO (PECO-1460): Handle sessionConf in public session API
    boolean isApc = isAllPurposeCluster(computeResource);
    String computeLabel =
        isApc ? computeResource.toString() : "Warehouse id: " + warehouseId(computeResource);
    LOGGER.debug(
        "public Session createSession(computeResource = {}, String catalog = {}, String schema ="
            + " {}, Map<String, String> sessionConf = {})",
        computeLabel,
        catalog,
        schema,
        sessionConf);
    BackendCompute backendCompute = backendCompute(computeResource);
    CreateSessionRequest request = new CreateSessionRequest();
    if (isApc) {
      request.setBackendCompute(backendCompute);
    } else {
      request.setExecutionMode(FAST_SESSION_EXECUTION_MODE);
    }
    if (catalog != null) {
      request.setCatalog(catalog);
    }
    if (schema != null) {
      request.setSchema(schema);
    }
    // APC and bounded SEA must preserve the result-download opt-out at session creation.
    if (!connectionContext.isCloudFetchEnabled()
        && (isApc || connectionContext.isBoundedSeaApiEnabled())) {
      if (sessionConf == null) {
        sessionConf = new java.util.HashMap<>();
      } else {
        sessionConf = new java.util.HashMap<>(sessionConf);
      }
      if (isApc) {
        // SQL warehouses resolve the can_cloud_download alias at session creation. APC passes
        // session keys through unchanged, so it needs the full Spark names. Set both because
        // an explicit row-set override can enable uploads even when cloudfetch.enabled is false.
        sessionConf.put("spark.thriftserver.cloudfetch.enabled", "false");
        sessionConf.put("spark.thriftserver.cloudStoreBasedRowSet.enabled", "false");
      } else {
        sessionConf.put("can_cloud_download", "false");
      }
    }
    if (sessionConf != null && !sessionConf.isEmpty()) {
      request.setSessionConfigs(sessionConf);
    }
    CreateSessionResponse createSessionResponse;
    boolean realtimeSession;
    try {
      CreateSessionHttpRequest req =
          new CreateSessionHttpRequest(
              createSessionPath(computeResource), apiClient.serialize(request));
      req.withHeaders(getHeaders("createSession"));
      createSessionResponse = apiClient.execute(req, CreateSessionResponse.class);
      realtimeSession = !isApc && req.realtimeSession;
    } catch (DatabricksError e) {
      if (e.getStatusCode() == HttpStatus.SC_TOO_MANY_REQUESTS) {
        String errorMessage =
            String.format(
                "createSession failed with HTTP %d (rate limit exceeded) after retries. "
                    + "%s, Error: %s",
                HttpStatus.SC_TOO_MANY_REQUESTS, computeLabel, e.getMessage());
        LOGGER.warn(errorMessage, e);
        throw new DatabricksRateLimitException(errorMessage, e, HttpStatus.SC_TOO_MANY_REQUESTS);
      }
      String errorReason = buildErrorMessage(e);
      throw new DatabricksSQLException(errorReason, e, DatabricksDriverErrorCode.CONNECTION_ERROR);
    } catch (IOException e) {
      String errorMessage = "Error while processing the request via the sdk client";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
    negotiatedProtocolVersion = createSessionResponse.getNegotiatedProtocolVersion();
    String sessionId = createSessionResponse.getSessionId();
    DatabricksThreadContextHolder.setSessionId(sessionId);
    LOGGER.debug("Session created with ID {}", sessionId);
    ImmutableSessionInfo.Builder sessionInfo =
        ImmutableSessionInfo.builder()
            .computeResource(computeResource)
            .sessionId(sessionId)
            .realtimeSession(realtimeSession);
    SessionVersion initialVersion = createSessionResponse.getSessionVersion();
    if (initialVersion != null && initialVersion.getVersionId() != null) {
      sessionInfo.sessionVersionId(initialVersion.getVersionId());
    }
    return sessionInfo.build();
  }

  private String sessionPath(ImmutableSessionInfo sessionInfo)
      throws DatabricksValidationException {
    if (isAllPurposeCluster(sessionInfo.computeResource()) || !sessionInfo.realtimeSession()) {
      return String.format(SESSION_PATH_WITH_ID, sessionInfo.sessionId());
    }
    return String.format(
        WAREHOUSE_SESSION_PATH_WITH_ID,
        warehouseId(sessionInfo.computeResource()),
        sessionInfo.sessionId());
  }

  private String statementPath(StatementId statementId) throws DatabricksValidationException {
    if (statementId.isRealtimeSession()) {
      return String.format(
          WAREHOUSE_STATEMENT_PATH_WITH_ID,
          statementId.warehouseId(),
          statementId.sessionId(),
          statementId.toSQLExecStatementId());
    }
    return String.format(STATEMENT_PATH_WITH_ID, statementId.toSQLExecStatementId());
  }

  private String serializeStatementRequest(StatementId statementId, Object request)
      throws IOException, DatabricksValidationException {
    return statementId.isRealtimeSession() ? null : apiClient.serialize(request);
  }

  @Override
  public void deleteSession(ImmutableSessionInfo sessionInfo) throws DatabricksSQLException {
    LOGGER.debug("public void deleteSession(String sessionId = {})", sessionInfo.sessionId());
    DatabricksThreadContextHolder.setSessionId(sessionInfo.sessionId());
    boolean isApc = isAllPurposeCluster(sessionInfo.computeResource());
    BackendCompute backendCompute = backendCompute(sessionInfo.computeResource());
    DeleteSessionRequest request = new DeleteSessionRequest().setSessionId(sessionInfo.sessionId());
    if (isApc) {
      request.setBackendCompute(backendCompute);
    } else {
      request.setWarehouseId(warehouseId(sessionInfo.computeResource()));
    }
    String path = sessionPath(sessionInfo);
    try {
      Request req;
      if (!isApc) {
        req = new Request(Request.DELETE, path);
        if (!sessionInfo.realtimeSession()) {
          ApiClient.setQuery(req, request);
        }
      } else {
        req = new Request(Request.DELETE, path);
        ApiClient.setQuery(req, new GetStatementResultQuery().setBackendCompute(backendCompute));
      }
      req.withHeaders(getHeaders("deleteSession"));
      apiClient.execute(req, Void.class);
    } catch (IOException e) {
      String errorMessage = "Error while performing the deleting session operation";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
  }

  @Override
  public DatabricksResultSet executeStatement(
      String sql,
      IDatabricksComputeResource computeResource,
      Map<Integer, ImmutableSqlParameter> parameters,
      StatementType statementType,
      IDatabricksSession session,
      IDatabricksStatementInternal parentStatement,
      MetadataOperationType metadataOperationType)
      throws SQLException {
    return executeStatement(
        sql,
        computeResource,
        parameters,
        statementType,
        session,
        parentStatement,
        metadataOperationType,
        null);
  }

  private DatabricksResultSet executeStatement(
      String sql,
      IDatabricksComputeResource computeResource,
      Map<Integer, ImmutableSqlParameter> parameters,
      StatementType statementType,
      IDatabricksSession session,
      IDatabricksStatementInternal parentStatement,
      MetadataOperationType metadataOperationType,
      ExecuteStatementRequest suppliedRequest)
      throws SQLException {
    LOGGER.debug(
        "public DatabricksResultSet executeStatement(String sql = {}, compute resource = {}, Map<Integer, ImmutableSqlParameter> parameters = {}, StatementType statementType = {}, session ID = {}, parentStatement = {}, metadataOperationType = {})",
        sql,
        computeResource,
        parameters,
        statementType,
        session.getSessionId(),
        parentStatement,
        metadataOperationType);
    DatabricksThreadContextHolder.setSessionId(session.getSessionId());
    long pollCount = 0;
    long executionStartTime = Instant.now().toEpochMilli();
    DatabricksThreadContextHolder.setStatementType(statementType);
    ExecuteStatementRequest request =
        suppliedRequest != null
            ? suppliedRequest
            : getRequest(
                statementType,
                sql,
                computeResource,
                session,
                parameters,
                parentStatement,
                metadataOperationType,
                false);
    ExecuteStatementResponse response;
    ImmutableSessionInfo sessionInfo = session.getSessionInfo();
    boolean realtimeSession = sessionInfo != null && sessionInfo.realtimeSession();
    boolean isApc = isAllPurposeCluster(computeResource);
    try {
      String executePath =
          realtimeSession
              ? String.format(
                  WAREHOUSE_STATEMENT_PATH, warehouseId(computeResource), session.getSessionId())
              : STATEMENT_PATH;
      Request req = new Request(Request.POST, executePath, apiClient.serialize(request));
      Map<String, String> additionalHeaders = new HashMap<>();
      if (metadataOperationType != null) {
        additionalHeaders.put(
            HEADER_METADATA_OPERATION_TYPE, metadataOperationType.getHeaderValue());
        if (connectionContext.isThriftNativeMetadataEnabled()
            && metadataOperationType.isThriftNativeSupported()) {
          additionalHeaders.put(HEADER_REQUIRE_THRIFT_NATIVE_METADATA, "true");
        }
      }
      req.withHeaders(getHeaders("executeStatement", statementType, false, additionalHeaders));
      response = apiClient.execute(req, ExecuteStatementResponse.class);
      updateSessionVersion(session, response.getStatus());
    } catch (IOException e) {
      String errorMessage = "Error while processing the execute statement request";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
    String statementId = response.getStatementId();
    if (statementId == null) {
      LOGGER.error(
          "Empty Statement ID for sql {}, statementType {}, compute {}",
          sql,
          statementType,
          computeResource);
      handleFailedExecution(response, "", sql);
    }
    LOGGER.debug(
        "Executing sql = {}, statementType = {}, compute = {}, StatementID = {}",
        sql,
        statementType,
        computeResource,
        statementId);
    StatementId typedStatementId =
        isApc
            ? StatementId.forAllPurposeCluster(statementId, (AllPurposeCluster) computeResource)
            : sessionInfo == null
                ? new StatementId(statementId)
                : StatementId.forCurrentSession(statementId, sessionInfo);
    DatabricksThreadContextHolder.setStatementId(typedStatementId);
    if (parentStatement != null) {
      parentStatement.setStatementId(typedStatementId);
    }

    int timeoutInSeconds;
    if (parentStatement != null) {
      timeoutInSeconds = parentStatement.getStatement().getQueryTimeout();
    } else if (statementType == StatementType.METADATA) {
      timeoutInSeconds = connectionContext.getMetadataOperationTimeout();
    } else {
      timeoutInSeconds = 0;
    }

    // Create timeout handler — use OPERATION_TIMEOUT_ERROR for metadata to match
    // the native Thrift metadata path (DatabricksThriftAccessor.fetchMetadataResults)
    DatabricksDriverErrorCode timeoutErrorCode =
        (statementType == StatementType.METADATA && parentStatement == null)
            ? DatabricksDriverErrorCode.OPERATION_TIMEOUT_ERROR
            : DatabricksDriverErrorCode.STATEMENT_EXECUTION_TIMEOUT;
    TimeoutHandler timeoutHandler =
        TimeoutHandler.forStatement(timeoutInSeconds, typedStatementId, this, timeoutErrorCode);

    StatementState responseState = response.getStatus().getState();
    while (responseState == StatementState.PENDING || responseState == StatementState.RUNNING) {
      // Check for timeout
      timeoutHandler.checkTimeout();

      if (pollCount > 0) { // First poll happens without a delay
        try {
          Thread.sleep(connectionContext.getAsyncExecPollInterval());
        } catch (InterruptedException e) {
          String timeoutErrorMessage =
              String.format(
                  "Thread interrupted due to statement timeout. StatementID %s", statementId);
          LOGGER.error(timeoutErrorMessage);
          throw new DatabricksTimeoutException(
              timeoutErrorMessage, null, DatabricksDriverErrorCode.STATEMENT_EXECUTION_TIMEOUT);
        }
      }
      String getStatusPath = statementPath(typedStatementId);
      try {
        BackendCompute backendCompute = backendComputeFor(typedStatementId);
        Request req;
        if (backendCompute == null) {
          req =
              new Request(
                  Request.GET, getStatusPath, serializeStatementRequest(typedStatementId, request));
        } else {
          GetStatementResultQuery getRequest =
              new GetStatementResultQuery().setBackendCompute(backendCompute).setRowOffset(0L);
          req = new Request(Request.GET, getStatusPath, (String) null);
          ApiClient.setQuery(req, getRequest);
        }
        req.withHeaders(getHeaders("getStatement"));
        response = wrapGetStatementResponse(apiClient.execute(req, GetStatementResponse.class));
        updateSessionVersion(session, response.getStatus());
      } catch (IOException e) {
        String errorMessage = "Error while processing the get statement response";
        LOGGER.error(errorMessage, e);
        throw new DatabricksSQLException(
            errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
      }
      responseState = response.getStatus().getState();
      LOGGER.debug(
          "Executed sql {} with status {} with retry count {}", sql, responseState, pollCount);
      pollCount++;
    }
    long executionEndTime = Instant.now().toEpochMilli();
    {
      ResultManifest manifest = response.getManifest();
      ResultData resultData = response.getResult();
      int numExternalLinks =
          (resultData != null && resultData.getExternalLinks() != null)
              ? resultData.getExternalLinks().size()
              : 0;
      LOGGER.debug(
          "executeStatement complete: statementId={}, state={}, format={}, "
              + "totalBytes={}, totalChunks={}, totalRows={}, "
              + "hasInlineAttachment={}, numExternalLinks={}, compression={}, "
              + "executionTimeMs={}, pollCount={}",
          statementId,
          responseState,
          manifest != null ? manifest.getFormat() : "null",
          manifest != null ? manifest.getTotalByteCount() : "null",
          manifest != null ? manifest.getTotalChunkCount() : "null",
          manifest != null ? manifest.getTotalRowCount() : "null",
          resultData != null && resultData.getAttachment() != null,
          numExternalLinks,
          manifest != null ? manifest.getResultCompression() : "null",
          (executionEndTime - executionStartTime),
          pollCount);
    }
    if (responseState != StatementState.SUCCEEDED && responseState != StatementState.CLOSED) {
      handleFailedExecution(response, statementId, sql);
    }

    if (isAllPurposeCluster(typedStatementId)
        && responseState == StatementState.SUCCEEDED
        && response.getManifest() != null
        && response.getResult() == null) {
      response.setResult(getResultChunksData(typedStatementId, 0));
    }

    // Defer markDirectResultsReceived until AFTER ResultSet construction.
    // VolumeOperationResult (created during ResultSet construction) accesses
    // statement properties that require the statement to be in a valid state.
    boolean shouldMarkDirectResults =
        responseState == StatementState.CLOSED && parentStatement != null;

    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            response.getStatus(),
            typedStatementId,
            response.getResult(),
            response.getManifest(),
            statementType,
            session,
            parentStatement);

    if (shouldMarkDirectResults) {
      LOGGER.debug(
          "Statement {} returned CLOSED status with direct results, marking as direct results received",
          statementId);
      parentStatement.markDirectResultsReceived();
    }

    return resultSet;
  }

  @Override
  public boolean supportsNativeParameterBatching(IDatabricksComputeResource computeResource) {
    if (computeResource instanceof AllPurposeCluster) {
      return negotiatedAtLeast(TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V10);
    }
    return computeResource instanceof Warehouse;
  }

  @Override
  public DatabricksResultSet executeStatementBatch(
      String sql,
      IDatabricksComputeResource computeResource,
      List<BatchParameterSet> parameterSets,
      StatementType statementType,
      IDatabricksSession session,
      IDatabricksStatementInternal parentStatement)
      throws SQLException {
    LOGGER.debug(
        "Executing native parameter batch with {} parameter sets on {}",
        parameterSets.size(),
        computeResource);
    if (!supportsNativeParameterBatching(computeResource)) {
      throw new DatabricksValidationException(
          "Native parameter batching requires a SQL warehouse or an APC SEA session negotiated at"
              + " protocol V10 or later");
    }
    ExecuteStatementRequest request =
        getBatchRequest(
            statementType, sql, computeResource, session, parameterSets, parentStatement);
    return executeStatement(
        sql,
        computeResource,
        Collections.emptyMap(),
        statementType,
        session,
        parentStatement,
        null,
        request);
  }

  @Override
  public DatabricksResultSet executeStatementAsync(
      String sql,
      IDatabricksComputeResource computeResource,
      Map<Integer, ImmutableSqlParameter> parameters,
      IDatabricksSession session,
      IDatabricksStatementInternal parentStatement)
      throws SQLException {
    LOGGER.debug(
        "public DatabricksResultSet executeStatementAsync(String sql = {}, compute resource = {}, Map<Integer, ImmutableSqlParameter> parameters, session ID = {}, IDatabricksStatementInternal parentStatement = {})",
        sql,
        computeResource,
        session.getSessionId(),
        parentStatement);
    DatabricksThreadContextHolder.setSessionId(session.getSessionId());
    StatementType statementType = StatementType.SQL;
    ExecuteStatementRequest request =
        getRequest(
            statementType, sql, computeResource, session, parameters, parentStatement, null, true);
    ExecuteStatementResponse response;
    ImmutableSessionInfo sessionInfo = session.getSessionInfo();
    boolean realtimeSession = sessionInfo != null && sessionInfo.realtimeSession();
    boolean isApc = isAllPurposeCluster(computeResource);
    try {
      String executePath =
          realtimeSession
              ? String.format(
                  WAREHOUSE_STATEMENT_PATH, warehouseId(computeResource), session.getSessionId())
              : STATEMENT_PATH;
      Request req = new Request(Request.POST, executePath, apiClient.serialize(request));
      req.withHeaders(getHeaders("executeStatement", statementType, true));
      response = apiClient.execute(req, ExecuteStatementResponse.class);
    } catch (IOException e) {
      String errorMessage = "Error while processing the execute statement async request";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
    String statementId = response.getStatementId();
    if (statementId == null) {
      LOGGER.error("Empty Statement ID for sql {}, compute {}", sql, computeResource);
      handleFailedExecution(response, "", sql);
    }
    StatementId typedStatementId =
        isApc
            ? StatementId.forAllPurposeCluster(statementId, (AllPurposeCluster) computeResource)
            : sessionInfo == null
                ? new StatementId(statementId)
                : StatementId.forCurrentSession(statementId, sessionInfo);
    DatabricksThreadContextHolder.setStatementId(typedStatementId);
    if (parentStatement != null) {
      parentStatement.setStatementId(typedStatementId);
    }
    LOGGER.debug("Executed sql [{}] with status [{}]", sql, response.getStatus().getState());

    // SEA async execution never returns direct results — the server always returns
    // PENDING/RUNNING state, and the client polls via getStatementResult(). No need
    // to check for CLOSED state or call markDirectResultsReceived() here.
    return new DatabricksResultSet(
        response.getStatus(),
        typedStatementId,
        response.getResult(),
        response.getManifest(),
        statementType,
        session,
        parentStatement);
  }

  @Override
  public boolean checkStatementAlive(StatementId typedStatementId) throws SQLException {
    String statementId = typedStatementId.toSQLExecStatementId();
    // Use lightweight /status endpoint (~100 bytes) instead of full GetStatement (~21KB)
    String statusPath = statementPath(typedStatementId) + "/status";
    try {
      Request req = new Request(Request.GET, statusPath, (String) null);
      req.withHeaders(getHeaders("getStatementStatus"));
      StatementStatus status = apiClient.execute(req, StatementStatus.class);
      StatementState state = status.getState();
      LOGGER.debug("Heartbeat check for statement {}: state={}", statementId, state);
      if (state == null) {
        LOGGER.warn(
            "Heartbeat status response for statement {} did not include a state", statementId);
      }
      // Terminal states mean the operation is no longer alive
      return state != StatementState.CANCELED
          && state != StatementState.CLOSED
          && state != StatementState.FAILED;
    } catch (Exception e) {
      // Catch all exceptions — SDK can throw DatabricksError, DatabricksException,
      // IOException, or RuntimeException. All should count as transient heartbeat failures.
      LOGGER.debug("Heartbeat check failed for statement {}: {}", statementId, e.getMessage());
      throw new DatabricksSQLException(
          "Heartbeat status check failed", e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
  }

  @Override
  public DatabricksResultSet getStatementResult(
      StatementId typedStatementId,
      IDatabricksSession session,
      IDatabricksStatementInternal parentStatement)
      throws SQLException {
    DatabricksThreadContextHolder.setStatementId(typedStatementId);
    DatabricksThreadContextHolder.setSessionId(session.getSessionId());
    String statementId = typedStatementId.toSQLExecStatementId();
    LOGGER.debug(
        "getStatementResult(statementId={}, sessionId={}) using SEA client",
        statementId,
        session.getSessionId());
    BackendCompute backendCompute = backendComputeFor(typedStatementId);
    GetStatementRequest request = new GetStatementRequest().setStatementId(statementId);
    String getStatusPath = statementPath(typedStatementId);
    GetStatementResponse response;
    try {
      Request req;
      if (backendCompute == null) {
        req =
            new Request(
                Request.GET, getStatusPath, serializeStatementRequest(typedStatementId, request));
      } else {
        GetStatementResultQuery getRequest =
            new GetStatementResultQuery().setBackendCompute(backendCompute).setRowOffset(0L);
        req = new Request(Request.GET, getStatusPath, (String) null);
        ApiClient.setQuery(req, getRequest);
      }
      req.withHeaders(getHeaders("getStatement"));
      response = apiClient.execute(req, GetStatementResponse.class);
    } catch (IOException e) {
      String errorMessage = "Error while processing the get statement result request";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }

    // Detect cancellation before constructing ResultSet (result data is null when cancelled)
    if (response.getStatus() != null
        && response.getStatus().getState() == StatementState.CANCELED) {
      String cancelMessage = String.format("Statement [%s] was cancelled", statementId);
      LOGGER.info(cancelMessage);
      throw new DatabricksSQLException(
          cancelMessage,
          OPERATION_CANCELLED_SQLSTATE,
          DatabricksDriverErrorCode.EXECUTE_STATEMENT_CANCELLED,
          true);
    }

    if (backendCompute != null
        && response.getStatus() != null
        && response.getStatus().getState() == StatementState.SUCCEEDED
        && response.getManifest() != null
        && response.getResult() == null) {
      response.setResult(getResultChunksData(typedStatementId, 0));
    }

    return new DatabricksResultSet(
        response.getStatus(),
        typedStatementId,
        response.getResult(),
        response.getManifest(),
        StatementType.SQL,
        session,
        parentStatement);
  }

  @Override
  public void closeStatement(StatementId typedStatementId) throws DatabricksSQLException {
    String statementId = typedStatementId.toSQLExecStatementId();
    DatabricksThreadContextHolder.setStatementId(typedStatementId);
    LOGGER.debug(String.format("public void closeStatement(String statementId = {})", statementId));
    BackendCompute backendCompute = backendComputeFor(typedStatementId);
    CloseStatementRequest request = new CloseStatementRequest().setStatementId(statementId);
    String path = statementPath(typedStatementId);
    try {
      Request req;
      if (backendCompute == null) {
        req =
            new Request(Request.DELETE, path, serializeStatementRequest(typedStatementId, request));
      } else {
        request.setBackendCompute(backendCompute);
        req = new Request(Request.DELETE, path);
        ApiClient.setQuery(req, request);
      }
      req.withHeaders(getHeaders("closeStatement"));
      apiClient.execute(req, Void.class);
      LOGGER.debug("Statement {} closed using SEA client", statementId);
    } catch (IOException e) {
      String errorMessage = "Error while processing the close statement request";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
  }

  @Override
  public void cancelStatement(StatementId typedStatementId) throws DatabricksSQLException {
    String statementId = typedStatementId.toSQLExecStatementId();
    DatabricksThreadContextHolder.setStatementId(typedStatementId);
    LOGGER.debug("public void cancelStatement(String statementId = {})", statementId);
    BackendCompute backendCompute = backendComputeFor(typedStatementId);
    CancelStatementRequest request = new CancelStatementRequest().setStatementId(statementId);
    String path = statementPath(typedStatementId) + "/cancel";
    try {
      String body;
      if (backendCompute != null) {
        Map<String, Object> apcRequest = new HashMap<>();
        apcRequest.put("statement_id", statementId);
        apcRequest.put("backend_compute", backendCompute);
        body = apiClient.serialize(apcRequest);
      } else {
        body = serializeStatementRequest(typedStatementId, request);
      }
      Request req = new Request(Request.POST, path, body);
      req.withHeaders(getHeaders("cancelStatement"));
      apiClient.execute(req, Void.class);
      LOGGER.debug("Statement {} cancelled using SEA client", statementId);
    } catch (IOException e) {
      String errorMessage = "Error while processing the cancel statement request";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
  }

  @Override
  public ChunkLinkFetchResult getResultChunks(
      StatementId typedStatementId, long chunkIndex, long chunkStartRowOffset)
      throws DatabricksSQLException {
    DatabricksThreadContextHolder.setStatementId(typedStatementId);
    String statementId = typedStatementId.toSQLExecStatementId();
    LOGGER.debug(
        "getResultChunks(statementId={}, chunkIndex={}, rowOffset={}) using SEA client",
        statementId,
        chunkIndex,
        chunkStartRowOffset);
    String path = statementPath(typedStatementId) + "/result/chunks/" + chunkIndex;
    BackendCompute backendCompute = backendComputeFor(typedStatementId);
    try {
      Request req;
      if (backendCompute == null) {
        GetStatementResultChunkNRequest request =
            new GetStatementResultChunkNRequest()
                .setStatementId(statementId)
                .setChunkIndex(chunkIndex);
        // Bounded SEA API: always send row_offset (even 0 for chunk 0)
        if (connectionContext.isBoundedSeaApiEnabled()) {
          path = path + "?row_offset=" + chunkStartRowOffset;
        }
        req = new Request(Request.GET, path, serializeStatementRequest(typedStatementId, request));
      } else {
        GetResultDataQuery request =
            new GetResultDataQuery()
                .setBackendCompute(backendCompute)
                .setRowOffset(chunkStartRowOffset);
        req = new Request(Request.GET, path, (String) null);
        ApiClient.setQuery(req, request);
      }
      req.withHeaders(getHeaders("getStatementResultN"));
      ResultData resultData = apiClient.execute(req, ResultData.class);
      return buildChunkLinkFetchResult(resultData.getExternalLinks());
    } catch (DatabricksException e) {
      String errorMessage =
          String.format(
              "Error fetching result chunks for statement [%s] chunk [%d]: %s",
              statementId, chunkIndex, e.getMessage());
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    } catch (IOException e) {
      String errorMessage = "Error while processing the get result chunk request";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
  }

  /**
   * Builds a ChunkLinkFetchResult from SEA external links.
   *
   * @param links The external links from the SEA response
   * @return ChunkLinkFetchResult with links and continuation info
   */
  private ChunkLinkFetchResult buildChunkLinkFetchResult(Collection<ExternalLink> links) {
    if (links == null || links.isEmpty()) {
      return ChunkLinkFetchResult.endOfStream();
    }

    List<ExternalLink> linkList =
        links instanceof List ? (List<ExternalLink>) links : new ArrayList<>(links);

    // Derive continuation info from last link
    ExternalLink lastLink = linkList.get(linkList.size() - 1);
    boolean hasMore = lastLink.getNextChunkIndex() != null;
    long nextFetchIndex = hasMore ? lastLink.getNextChunkIndex() : -1;
    long nextRowOffset = lastLink.getRowOffset() + lastLink.getRowCount();

    LOGGER.debug(
        "Built ChunkLinkFetchResult with {} links, hasMore={}, nextFetchIndex={}, nextRowOffset={}",
        linkList.size(),
        hasMore,
        nextFetchIndex,
        nextRowOffset);

    return ChunkLinkFetchResult.of(linkList, hasMore, nextFetchIndex, nextRowOffset);
  }

  @Override
  public ResultData getResultChunksData(StatementId typedStatementId, long chunkIndex)
      throws DatabricksSQLException {
    return fetchResultChunkData(typedStatementId, chunkIndex, null);
  }

  @Override
  public ResultData getResultChunksData(
      StatementId typedStatementId, long chunkIndex, long chunkStartRowOffset)
      throws DatabricksSQLException {
    return fetchResultChunkData(typedStatementId, chunkIndex, chunkStartRowOffset);
  }

  private ResultData fetchResultChunkData(
      StatementId typedStatementId, long chunkIndex, Long chunkStartRowOffset)
      throws DatabricksSQLException {
    DatabricksThreadContextHolder.setStatementId(typedStatementId);
    String statementId = typedStatementId.toSQLExecStatementId();
    LOGGER.debug(
        "ResultData getResultChunksData(String statementId = {}, long chunkIndex = {}, Long chunkStartRowOffset = {})",
        statementId,
        chunkIndex,
        chunkStartRowOffset);
    BackendCompute backendCompute = backendComputeFor(typedStatementId);
    String path = statementPath(typedStatementId) + "/result/chunks/" + chunkIndex;
    try {
      Request req;
      if (backendCompute == null) {
        GetStatementResultChunkNRequest request =
            new GetStatementResultChunkNRequest()
                .setStatementId(statementId)
                .setChunkIndex(chunkIndex);
        if (connectionContext.isBoundedSeaApiEnabled()
            && chunkStartRowOffset != null
            && chunkStartRowOffset > 0) {
          path = path + "?row_offset=" + chunkStartRowOffset;
        }
        req = new Request(Request.GET, path, serializeStatementRequest(typedStatementId, request));
      } else {
        GetResultDataQuery request =
            new GetResultDataQuery()
                .setBackendCompute(backendCompute)
                .setRowOffset(chunkStartRowOffset == null ? 0L : chunkStartRowOffset);
        req = new Request(Request.GET, path, (String) null);
        ApiClient.setQuery(req, request);
      }
      req.withHeaders(getHeaders("getStatementResultN"));
      return apiClient.execute(req, ResultData.class);
    } catch (DatabricksException e) {
      String errorMessage =
          String.format(
              "Error fetching result data for statement [%s] chunk [%d]: %s",
              statementId, chunkIndex, e.getMessage());
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    } catch (IOException e) {
      String errorMessage = "Error while processing the get result chunk request";
      LOGGER.error(errorMessage, e);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
    }
  }

  @Override
  public synchronized void resetAccessToken(String newAccessToken) {
    this.clientConfigurator.resetAccessTokenInConfig(newAccessToken);
    this.apiClient = newApiClient();
  }

  @Override
  public TFetchResultsResp getMoreResults(IDatabricksStatementInternal parentStatement)
      throws DatabricksSQLException {
    throw new DatabricksValidationException("Get more results cannot be called for SEA flow");
  }

  @Override
  public DatabricksConfig getDatabricksConfig() {
    return clientConfigurator.getDatabricksConfig();
  }

  private Map<String, String> getHeaders(String method) {
    return getHeaders(method, null, false, null);
  }

  private Map<String, String> getHeaders(
      String method, StatementType statementType, boolean isAsync) {
    return getHeaders(method, statementType, isAsync, null);
  }

  private Map<String, String> getHeaders(
      String method,
      StatementType statementType,
      boolean isAsync,
      Map<String, String> additionalHeaders) {
    Map<String, String> headers = new HashMap<>(JSON_HTTP_HEADERS);
    if (connectionContext.isRequestTracingEnabled()) {
      String traceHeader = TracingUtil.getTraceHeader();
      LOGGER.debug("Tracing header for method {}: [{}]", method, traceHeader);
      headers.put(TracingUtil.TRACE_HEADER, traceHeader);
    }

    // Add SEA sync metadata header when appropriate
    if (shouldAddSeaSyncMetadataHeader(statementType, isAsync)) {
      headers.put("x-databricks-sea-can-run-fully-sync", "true");
      LOGGER.debug(
          "Adding x-databricks-sea-can-run-fully-sync header for synchronous metadata request");
    }

    // Add any additional headers passed by caller (e.g., metadata operation type)
    if (additionalHeaders != null && !additionalHeaders.isEmpty()) {
      headers.putAll(additionalHeaders);
      LOGGER.debug("Adding additional headers: {}", additionalHeaders);
    }

    // Overriding with URL defined headers
    headers.putAll(this.connectionContext.getCustomHeaders());
    return headers;
  }

  /**
   * Determines whether the x-databricks-sea-can-run-fully-sync header should be added to the
   * request.
   *
   * <p>This header is only added when all of the following conditions are met:
   *
   * <ul>
   *   <li>The EnableSeaSyncMetadata URL parameter is enabled (default: true)
   *   <li>The statement type is METADATA
   *   <li>The execution mode is synchronous (not async)
   * </ul>
   *
   * <p>The header signals to the server that the metadata operation can be executed fully
   * synchronously in SEA mode, enabling optimized execution paths.
   *
   * <p>Note: This client is only used for SEA mode, so no client type check is needed.
   *
   * @param statementType the type of statement being executed (e.g., METADATA, QUERY, SQL)
   * @param isAsync true if the statement is being executed asynchronously, false for synchronous
   *     execution
   * @return true if the header should be added, false otherwise
   */
  private boolean shouldAddSeaSyncMetadataHeader(StatementType statementType, boolean isAsync) {
    return connectionContext.isSeaSyncMetadataEnabled()
        && statementType == StatementType.METADATA
        && !isAsync;
  }

  private ExecuteStatementRequest getRequest(
      StatementType statementType,
      String sql,
      IDatabricksComputeResource computeResource,
      IDatabricksSession session,
      Map<Integer, ImmutableSqlParameter> parameters,
      IDatabricksStatementInternal parentStatement,
      MetadataOperationType metadataOperationType,
      boolean executeAsync)
      throws SQLException {
    ImmutableSessionInfo sessionInfo = session.getSessionInfo();
    boolean isApc = isAllPurposeCluster(computeResource);
    boolean realtimeSession = sessionInfo != null && sessionInfo.realtimeSession();
    BackendCompute backendCompute = backendCompute(computeResource);
    boolean arrowEnabled = connectionContext.shouldEnableArrow();
    boolean cloudFetch = arrowEnabled && connectionContext.isCloudFetchEnabled();
    boolean boundedSeaInline =
        arrowEnabled && connectionContext.isBoundedSeaApiEnabled() && !cloudFetch;
    Format format;
    Disposition disposition;
    if (isApc) {
      // APC rejects any disposition other than INLINE_OR_EXTERNAL_LINKS.
      format =
          metadataOperationType != null && metadataOperationType.isThriftNativeSupported()
              ? Format.ARROW_STREAM
              : Format.ARROW_BATCH;
      disposition = Disposition.INLINE_OR_EXTERNAL_LINKS;
    } else if (cloudFetch) {
      format = Format.ARROW_STREAM;
      disposition =
          connectionContext.isSqlExecHybridResultsEnabled()
              ? Disposition.INLINE_OR_EXTERNAL_LINKS
              : Disposition.EXTERNAL_LINKS;
    } else if (boundedSeaInline) {
      format = Format.ARROW_STREAM;
      disposition = Disposition.INLINE_OR_EXTERNAL_LINKS;
    } else {
      format = Format.JSON_ARRAY;
      disposition = Disposition.INLINE;
    }
    long maxRows =
        (parentStatement == null) ? DEFAULT_RESULT_ROW_LIMIT : parentStatement.getMaxRows();
    CompressionCodec compressionCodec = session.getCompressionCodec();
    if (format.equals(Format.ARROW_BATCH) || format.equals(Format.JSON_ARRAY)) {
      LOGGER.debug("Results are inline, skipping compression.");
      compressionCodec = CompressionCodec.NONE;
    }
    List<StatementParameterListItem> parameterListItems =
        parameters.values().stream().map(this::mapToParameterListItem).collect(Collectors.toList());
    ExecuteStatementRequest request =
        new ExecuteStatementRequest()
            .setStatement(sql)
            .setDisposition(disposition)
            .setFormat(format)
            .setResultCompression(compressionCodec);
    if (!isApc || negotiatedAtLeast(TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V8)) {
      request.setParameters(parameterListItems);
    }
    if (isApc) {
      request.setSessionId(session.getSessionId()).setBackendCompute(backendCompute);
    } else if (!realtimeSession) {
      request.setSessionId(session.getSessionId()).setWarehouseId(warehouseId(computeResource));
    }
    SessionVersion sessionVersion = session.getSessionVersion();
    if (sessionVersion != null) {
      request.setSessionVersion(sessionVersion);
    }
    if (executeAsync) {
      request.setWaitTimeout(ASYNC_TIMEOUT_VALUE);
    } else {
      // DirectResults off -> async (0s); avoids truncation (ES-1714092)
      if (!connectionContext.getDirectResultMode()) {
        request.setWaitTimeout(ASYNC_TIMEOUT_VALUE);
      }
      request.setOnWaitTimeout(ExecuteStatementRequestOnWaitTimeout.CONTINUE);
    }
    if (maxRows > 0) {
      request.setRowLimit(maxRows);
    }
    return request;
  }

  private ExecuteStatementRequest getBatchRequest(
      StatementType statementType,
      String sql,
      IDatabricksComputeResource computeResource,
      IDatabricksSession session,
      List<BatchParameterSet> parameterSets,
      IDatabricksStatementInternal parentStatement)
      throws SQLException {
    ExecuteStatementRequest request =
        getRequest(
            statementType,
            sql,
            computeResource,
            session,
            Collections.emptyMap(),
            parentStatement,
            null,
            false);
    List<StatementParameterSet> seaParameterSets =
        parameterSets.stream()
            .map(
                parameterSet ->
                    new StatementParameterSet()
                        .setParameters(
                            parameterSet.getParameters().stream()
                                .map(
                                    parameter ->
                                        mapToParameterListItem(parameter, parameter.cardinal() - 1))
                                .collect(Collectors.toList())))
            .collect(Collectors.toList());
    return request.setParameterSets(seaParameterSets).unsetRowLimit();
  }

  private static boolean isAllPurposeCluster(IDatabricksComputeResource computeResource)
      throws DatabricksValidationException {
    if (computeResource instanceof AllPurposeCluster) {
      String clusterId = ((AllPurposeCluster) computeResource).getClusterId();
      if (clusterId == null || clusterId.trim().isEmpty()) {
        throw new DatabricksValidationException("APC cluster ID must not be empty");
      }
      return true;
    }
    if (computeResource instanceof Warehouse) {
      return false;
    }
    throw new DatabricksValidationException(
        "Unsupported SQL Execution API compute resource: "
            + (computeResource == null ? "null" : computeResource.getClass().getName()));
  }

  private static String warehouseId(IDatabricksComputeResource computeResource)
      throws DatabricksValidationException {
    isAllPurposeCluster(computeResource);
    return ((Warehouse) computeResource).getWarehouseId();
  }

  private static BackendCompute backendCompute(IDatabricksComputeResource computeResource)
      throws DatabricksValidationException {
    if (!isAllPurposeCluster(computeResource)) {
      return null;
    }
    return backendCompute(((AllPurposeCluster) computeResource).getClusterId());
  }

  private static BackendCompute backendCompute(String clusterId) {
    return new BackendCompute()
        .setAllPurposeClusterCompute(new AllPurposeClusterCompute().setClusterId(clusterId));
  }

  private static String createSessionPath(IDatabricksComputeResource computeResource)
      throws DatabricksValidationException {
    return isAllPurposeCluster(computeResource)
        ? SESSION_PATH
        : String.format(WAREHOUSE_SESSION_PATH, warehouseId(computeResource));
  }

  private BackendCompute backendComputeFor(StatementId statementId)
      throws DatabricksValidationException {
    if (statementId.isAllPurposeCluster()) {
      return backendCompute(statementId.clusterId());
    }
    if (statementId.isRealtimeSession()) {
      return null;
    }
    return backendCompute(connectionContext.getComputeResource());
  }

  private boolean isAllPurposeCluster(StatementId statementId)
      throws DatabricksValidationException {
    if (statementId.isAllPurposeCluster()) {
      return true;
    }
    return !statementId.isRealtimeSession()
        && isAllPurposeCluster(connectionContext.getComputeResource());
  }

  @VisibleForTesting
  StatementParameterListItem mapToParameterListItem(ImmutableSqlParameter parameter) {
    return mapToParameterListItem(parameter, parameter.cardinal());
  }

  private StatementParameterListItem mapToParameterListItem(
      ImmutableSqlParameter parameter, int ordinal) {
    Object value = parameter.value();
    String typeString = parameter.type().name();
    if (typeString.equals(DECIMAL) && value instanceof BigDecimal) {
      BigDecimal decimalValue = normalizeDecimal((BigDecimal) value, false);
      typeString = getDecimalTypeString(decimalValue);
      value =
          isDecimalWithinBounds(decimalValue)
              ? decimalValue.toPlainString()
              : decimalValue.toString();
    }
    return new PositionalStatementParameterListItem()
        .setOrdinal(ordinal)
        .setType(typeString)
        .setValue(getParameterValueString(parameter.type(), value));
  }

  /** Handles a failed execution and throws appropriate exception */
  void handleFailedExecution(
      ExecuteStatementResponse response, String statementId, String statement) throws SQLException {
    StatementState statementState = response.getStatus().getState();
    ServiceError error = response.getStatus().getError();

    // Distinguish cancellation from failure — silentExceptions=true so cancellations
    // (common in BI tools like Tableau/Looker) don't emit ERROR-level telemetry
    if (statementState == StatementState.CANCELED) {
      String cancelMessage = String.format("Statement [%s] was cancelled", statementId);
      LOGGER.info(cancelMessage);
      throw new DatabricksSQLException(
          cancelMessage,
          OPERATION_CANCELLED_SQLSTATE,
          DatabricksDriverErrorCode.EXECUTE_STATEMENT_CANCELLED,
          true);
    }

    String errorMessage =
        String.format(
            "Statement execution failed %s -> %s\n%s.", statementId, statement, statementState);
    if (error != null) {
      errorMessage +=
          String.format(
              " Error Message: %s, Error code: %s", error.getMessage(), error.getErrorCode());
    }
    LOGGER.debug(errorMessage);

    String sqlState = response.getStatus().getSqlState();
    if (QUERY_EXECUTION_TIMEOUT_SQLSTATE.equals(sqlState)) {
      throw new DatabricksTimeoutException(
          errorMessage, null, DatabricksDriverErrorCode.OPERATION_TIMEOUT_ERROR);
    }
    String remappedSqlState = classifyTransientSqlState(errorMessage, sqlState);
    if (!Objects.equals(remappedSqlState, sqlState)) {
      LOGGER.info(
          "Remapped SQL state [{}] -> [{}] for transient error pattern in SEA statement [{}]",
          sqlState,
          remappedSqlState,
          statementId);
    }
    throw new DatabricksSQLException(
        errorMessage, remappedSqlState, DatabricksDriverErrorCode.EXECUTE_STATEMENT_FAILED);
  }

  private ExecuteStatementResponse wrapGetStatementResponse(
      GetStatementResponse getStatementResponse) {
    return new ExecuteStatementResponse()
        .setStatementId(getStatementResponse.getStatementId())
        .setStatus(getStatementResponse.getStatus())
        .setManifest(getStatementResponse.getManifest())
        .setResult(getStatementResponse.getResult());
  }

  private void updateSessionVersion(IDatabricksSession session, StatementStatus status) {
    if (session != null && status != null) {
      session.updateSessionVersion(status.getSessionVersion());
    }
  }

  /**
   * Builds actionable error messages for SSL handshake failures. Returns a generic message if the
   * error is not SSL-related.
   */
  private String buildErrorMessage(DatabricksError e) {

    boolean isSSLException =
        Stream.iterate(e.getCause(), Objects::nonNull, Throwable::getCause)
            .anyMatch(cause -> cause instanceof SSLHandshakeException);

    boolean isCertificatePathError =
        e.getMessage().contains("PKIX path building failed")
            || e.getMessage().contains("unable to find valid certification path");

    if (isSSLException && isCertificatePathError) {
      return buildSSLCertificatePathErrorMessage(e);
    }

    String detail = e.getMessage();
    if (detail == null || detail.isEmpty()) {
      return "Error while establishing a connection in databricks";
    }
    String message = "Error while establishing a connection in databricks: " + detail;
    int status = e.getStatusCode();
    return status > 0 ? message + " (HTTP " + status + ")" : message;
  }

  /** Builds the SSL certificate path error message with actionable steps. */
  private String buildSSLCertificatePathErrorMessage(DatabricksError e) {

    String customTruststorePathMessage = "";
    if (connectionContext != null && connectionContext.getSSLTrustStore() != null) {
      customTruststorePathMessage = " in truststore: " + connectionContext.getSSLTrustStore();
    }

    // Get the actual workspace hostname for the openssl command
    // by removing protocol and port from host url
    String workspaceHostname = "<workspace>";
    try {
      if (connectionContext != null && connectionContext.getHostUrl() != null) {
        workspaceHostname = new URL(connectionContext.getHostUrl()).getHost();
      }
    } catch (Exception ex) {
      LOGGER.debug("Could not retrieve workspace hostname for error message", ex);
    }

    return String.format(
        "Unable to find certification path to requested target%s\n\n"
            + "SSL Error: %s\n\n"
            + "Details: TLS handshake failure due to TLS Certificate of server being connected is not in the configured truststore.\n\n"
            + "Next steps:\n"
            + "- Make sure that the connection string has the appropriate Databricks workspace FQDN.\n\n"
            + "- Verify the configured truststore path and make sure the required certificates are imported.\n"
            + "  .   PEM certificate chain of the warehouse endpoint can be fetched using \"openssl s_client -connect %s:443 -showcerts\"\n"
            + "  .   Reference KB article with troubleshooting steps.\n",
        customTruststorePathMessage, e.getMessage(), workspaceHostname);
  }
}
