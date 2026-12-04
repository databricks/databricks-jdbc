package com.databricks.jdbc.dbclient.impl.thrift;

import static com.databricks.jdbc.common.DatabricksJdbcConstants.COMMUNICATION_LINK_FAILURE_SQLSTATE;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.OPERATION_CANCELLED_SQLSTATE;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.QUERY_EXECUTION_TIMEOUT_SQLSTATE;
import static com.databricks.jdbc.common.EnvironmentVariables.*;
import static com.databricks.jdbc.common.util.DatabricksThriftUtil.*;
import static com.databricks.jdbc.common.util.SqlStateClassifier.classifyTransientSqlState;

import com.databricks.jdbc.api.impl.*;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.DatabricksClientConfiguratorManager;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.DatabricksThreadContextHolder;
import com.databricks.jdbc.common.util.DriverUtil;
import com.databricks.jdbc.common.util.ProtocolFeatureUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.common.TimeoutHandler;
import com.databricks.jdbc.dbclient.impl.http.DatabricksHttpClientFactory;
import com.databricks.jdbc.exception.*;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.client.thrift.generated.*;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.TelemetryHelper;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.service.sql.StatementState;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.apache.http.HttpException;
import org.apache.thrift.TBase;
import org.apache.thrift.TException;
import org.apache.thrift.TFieldIdEnum;
import org.apache.thrift.transport.TTransportException;

final class DatabricksThriftAccessor {

  private static final JdbcLogger LOGGER =
      JdbcLoggerFactory.getLogger(DatabricksThriftAccessor.class);
  private static final TSparkGetDirectResults DEFAULT_DIRECT_RESULTS =
      new TSparkGetDirectResults()
          .setMaxRows(DEFAULT_ROW_LIMIT_PER_BLOCK)
          .setMaxBytes(DEFAULT_BYTE_LIMIT);
  private static final short directResultsFieldId =
      TExecuteStatementResp._Fields.DIRECT_RESULTS.getThriftFieldId();
  private static final short operationHandleFieldId =
      TExecuteStatementResp._Fields.OPERATION_HANDLE.getThriftFieldId();
  private static final short statusFieldId =
      TExecuteStatementResp._Fields.STATUS.getThriftFieldId();
  private DatabricksConfig databricksConfig;
  private final boolean enableDirectResults;
  private final int asyncPollIntervalMillis;
  private final int maxRowsPerBlock;
  private final String connectionUuid;
  private final String endpointUrl;
  private final IDatabricksConnectionContext connectionContext;
  private TProtocolVersion serverProtocolVersion = JDBC_THRIFT_VERSION;
  private ThreadLocal<TCLIService.Client> FAKE_SHARED_CLIENT;

  DatabricksThriftAccessor(IDatabricksConnectionContext connectionContext)
      throws DatabricksParsingException, DatabricksValidationException {
    this.enableDirectResults = connectionContext.getDirectResultMode();
    this.databricksConfig =
        DatabricksClientConfiguratorManager.getInstance()
            .getConfigurator(connectionContext)
            .getDatabricksConfig();
    this.endpointUrl = connectionContext.getEndpointURL();
    this.asyncPollIntervalMillis = connectionContext.getAsyncExecPollInterval();
    this.maxRowsPerBlock = connectionContext.getRowsFetchedPerBlock();
    this.connectionUuid = connectionContext.getConnectionUuid();
    this.connectionContext = connectionContext;
    if (DriverUtil.isRunningAgainstFake()) {
      TCLIService.Client client = newThriftClient();
      this.FAKE_SHARED_CLIENT = ThreadLocal.withInitial(() -> client);
    }
  }

  @SuppressWarnings("rawtypes")
  TBase getThriftResponse(TBase request) throws DatabricksSQLException {
    String requestType = request.getClass().getSimpleName();
    LOGGER.debug("Fetching thrift response for request {}", requestType);
    try {
      if (request instanceof TOpenSessionReq) {
        return getThriftClient().OpenSession((TOpenSessionReq) request);
      } else if (request instanceof TCloseSessionReq) {
        return getThriftClient().CloseSession((TCloseSessionReq) request);
      } else if (request instanceof TGetFunctionsReq) {
        return listFunctions((TGetFunctionsReq) request);
      } else if (request instanceof TGetPrimaryKeysReq) {
        return listPrimaryKeys((TGetPrimaryKeysReq) request);
      } else if (request instanceof TGetCrossReferenceReq) {
        return listCrossReferences((TGetCrossReferenceReq) request);
      } else if (request instanceof TGetCatalogsReq) {
        return getCatalogs((TGetCatalogsReq) request);
      } else if (request instanceof TGetTablesReq) {
        return getTables((TGetTablesReq) request);
      } else if (request instanceof TGetTableTypesReq) {
        return getTableTypes((TGetTableTypesReq) request);
      } else if (request instanceof TGetSchemasReq) {
        return listSchemas((TGetSchemasReq) request);
      } else if (request instanceof TGetTypeInfoReq) {
        return getTypeInfo((TGetTypeInfoReq) request);
      } else if (request instanceof TGetColumnsReq) {
        return listColumns((TGetColumnsReq) request);
      }
      String errorMessage =
          String.format(
              "No implementation for fetching thrift response for Request {%s}", requestType);
      LOGGER.error(errorMessage);
      throw new DatabricksSQLFeatureNotSupportedException(errorMessage);
    } catch (TException | SQLException e) {
      Throwable cause = e;
      while (cause != null) {
        if (cause instanceof HttpException) {
          throw new DatabricksHttpException(
              cause.getMessage(), cause, DatabricksDriverErrorCode.INVALID_STATE);
        }
        cause = cause.getCause();
      }
      String errorMessage =
          String.format(
              "Error while receiving response from Thrift server. Request {%s}, Error {%s}",
              requestType, e.getMessage());
      LOGGER.error(e, errorMessage);
      if (e instanceof SQLException) {
        SQLException sqlException = (SQLException) e;
        throw new DatabricksSQLException(
            errorMessage, sqlException.getSQLState(), sqlException.getErrorCode(), sqlException);
      } else {
        throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
      }
    }
  }

  /**
   * Fetch the next set of results for the given operation handle with default settings.
   *
   * @param operationHandle the operation handle
   * @return TFetchResultsResp containing the results
   * @throws DatabricksHttpException if fetch fails
   */
  TFetchResultsResp getResultSetResp(TOperationHandle operationHandle) throws SQLException {
    TFetchResultsReq req = createFetchResultsReqWithDefaults(operationHandle);
    return executeFetchRequest(req);
  }

  /**
   * Fetches results starting from a specific row offset.
   *
   * @param operationHandle the operation handle
   * @param startRowOffset the row offset to start fetching from
   * @return TFetchResultsResp containing the results
   * @throws DatabricksHttpException if fetch fails
   */
  TFetchResultsResp getResultSetResp(TOperationHandle operationHandle, long startRowOffset)
      throws SQLException {
    TFetchResultsReq req = createFetchResultsReqWithDefaults(operationHandle);
    req.setStartRowOffset(startRowOffset);
    return executeFetchRequest(req);
  }

  TCancelOperationResp cancelOperation(TCancelOperationReq req) throws DatabricksHttpException {
    try {
      return getThriftClient().CancelOperation(req);
    } catch (TException e) {
      String errorMessage =
          String.format(
              "Error while canceling operation from Thrift server. StatementId {%s}, Error {%s}",
              StatementId.loggableStatementId(req.getOperationHandle()), e.getMessage());
      LOGGER.error(e, errorMessage);
      throw new DatabricksHttpException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
    }
  }

  TCloseOperationResp closeOperation(TCloseOperationReq req) throws DatabricksHttpException {
    try {
      return getThriftClient().CloseOperation(req);
    } catch (TException e) {
      String errorMessage =
          String.format(
              "Error while closing operation from Thrift server. StatementId {%s}, Error {%s}",
              StatementId.loggableStatementId(req.getOperationHandle()), e.getMessage());
      LOGGER.error(e, errorMessage);
      throw new DatabricksHttpException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
    }
  }

  TFetchResultsResp getMoreResults(IDatabricksStatementInternal parentStatement)
      throws SQLException {
    TFetchResultsReq req =
        createFetchResultsReqWithDefaults(getOperationHandle(parentStatement.getStatementId()));
    setFetchMetadata(req);
    return executeFetchRequest(req);
  }

  DatabricksResultSet execute(
      TExecuteStatementReq request,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session,
      StatementType statementType)
      throws SQLException {

    try {
      // Set direct result configuration
      if (enableDirectResults) {
        // if getDirectResults.maxRows > 0, the server will immediately call FetchResults. Fetch
        // initial rows limited by maxRows.
        // if = 0, server does not call FetchResults.
        TSparkGetDirectResults directResults =
            new TSparkGetDirectResults()
                .setMaxBytes(DEFAULT_BYTE_LIMIT)
                .setMaxRows(maxRowsPerBlock);
        request.setGetDirectResults(directResults);
      }
      TExecuteStatementResp response;
      TFetchResultsResp resultSet;
      response = getThriftClient().ExecuteStatement(request);
      checkResponseForErrors(response);

      StatementId statementId = new StatementId(response.getOperationHandle().operationId);
      LOGGER.debug(
          "Executed statement for statementId {} in session {}",
          statementId.toSQLExecStatementId(),
          session.getSessionId());

      DatabricksThreadContextHolder.setStatementId(statementId);
      if (parentStatement != null) {
        parentStatement.setStatementId(statementId);
      }

      // Get the operation status from direct results if present
      String sessionDebugInfo =
          String.format(
              "Session [%s] with (%s)", session.getSessionId(), session.getComputeResource());

      TGetOperationStatusResp statusResp =
          pollTillOperationFinished(
              response, parentStatement, session, statementId, sessionDebugInfo, statementType);
      boolean isDirectResults = hasResultDataInDirectResults(response);
      if (isDirectResults) {
        // The first response has result data
        // There is no polling in this case as status was already finished
        resultSet = response.getDirectResults().getResultSet();
        resultSet.setResultSetMetadata(response.getDirectResults().getResultSetMetadata());
      } else {
        verifySuccessStatus(
            response.getStatus(), "executeStatement", statementId.toSQLExecStatementId());

        // Fetch the result data after polling
        TFetchResultsReq resultsReq =
            createFetchResultsReqWithDefaults(response.getOperationHandle());
        setFetchMetadata(resultsReq);
        long fetchStartTime = System.nanoTime();
        resultSet = executeFetchRequest(resultsReq);

        long fetchEndTime = System.nanoTime();
        long fetchLatencyNanos = fetchEndTime - fetchStartTime;
        long fetchLatencyMillis = fetchLatencyNanos / 1_000_000;
        LOGGER.debug(
            String.format(
                "Connection [%s] Statement [%s] Session [%s] Thrift fetch latency: %dms",
                connectionUuid,
                statementId.toSQLExecStatementId(),
                sessionDebugInfo,
                fetchLatencyMillis));
      }

      DatabricksResultSet databricksResultSet =
          new DatabricksResultSet(
              getStatementStatus(statusResp),
              statementId,
              resultSet,
              statementType,
              parentStatement,
              session);

      // Mark direct results only if the server confirmed it closed the operation.
      // TSparkDirectResults.closeOperation is optional — a server can return inline
      // data without closing the op (older protocol versions, interactive flows).
      // Without this guard, close() would skip the server RPC and leak the handle.
      if (isDirectResults
          && parentStatement != null
          && response.getDirectResults().isSetCloseOperation()) {
        LOGGER.debug(
            "Statement {} received direct results via Thrift with close confirmation, "
                + "marking as direct results received",
            statementId.toSQLExecStatementId());
        parentStatement.markDirectResultsReceived();
      }

      return databricksResultSet;
    } catch (TException e) {
      String errorMessage =
          String.format(
              "Error while receiving response from Thrift server. Request {%s}, Error {%s}",
              request.getClass().getSimpleName(), e.getMessage());
      LOGGER.error(e, errorMessage);
      throw new DatabricksHttpException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
    }
  }

  private TGetOperationStatusResp pollTillOperationFinished(
      TExecuteStatementResp response,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session,
      StatementId statementId,
      String sessionDebugInfo,
      StatementType statementType)
      throws SQLException, TException {
    int timeoutInSeconds;
    if (parentStatement != null) {
      timeoutInSeconds = parentStatement.getStatement().getQueryTimeout();
    } else if (statementType == StatementType.METADATA) {
      timeoutInSeconds = connectionContext.getMetadataOperationTimeout();
    } else {
      timeoutInSeconds = 0;
    }

    TGetOperationStatusResp statusResp = null;
    if (response.isSetDirectResults()) {
      checkDirectResultsForErrorStatus(
          response.getDirectResults(),
          "executeStatement DirectResults",
          statementId.toSQLExecStatementId());
      statusResp = response.getDirectResults().getOperationStatus();
      checkOperationStatusForErrors(
          statusResp, StatementId.loggableStatementId(response.getOperationHandle()));
    }

    TimeoutHandler timeoutHandler =
        getTimeoutHandler(
            response, timeoutInSeconds, DatabricksDriverErrorCode.STATEMENT_EXECUTION_TIMEOUT);

    // Polling until query operation state is finished
    long pollingStartTime = System.nanoTime();
    TGetOperationStatusReq statusReq =
        new TGetOperationStatusReq()
            .setOperationHandle(response.getOperationHandle())
            .setGetProgressUpdate(false);
    while (shouldContinuePolling(statusResp)) {
      // Check for timeout before continuing
      timeoutHandler.checkTimeout();

      // TTransportException means a transport-level failure (e.g. HTTP 502 Bad Gateway)
      // after retries were exhausted. Other TException subtypes propagate unchanged.
      try {
        statusResp = getOperationStatus(statusReq, statementId);
      } catch (TTransportException e) {
        if (isInterrupted(e)) {
          // Like an interrupted poll sleep below, but a failed cancel can't hide the interrupt.
          cancelAfterInterrupt(response.getOperationHandle(), statementId.toSQLExecStatementId());
          throw new DatabricksSQLException(
              "Query execution interrupted", e, DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR);
        }
        throw buildTransportFailureException(statementId.toSQLExecStatementId(), e);
      }
      checkOperationStatusForErrors(statusResp, statementId.toSQLExecStatementId());
      // Save some time if sleep isn't required by breaking.
      if (!shouldContinuePolling(statusResp)) {
        break;
      }
      try {
        TimeUnit.MILLISECONDS.sleep(asyncPollIntervalMillis);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt(); // Restore interrupt flag
        cancelOperation(
            new TCancelOperationReq().setOperationHandle(response.getOperationHandle()));
        throw new DatabricksSQLException(
            "Query execution interrupted", e, DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR);
      }
    }
    long pollingEndTime = System.nanoTime();
    long pollingLatencyNanos = pollingEndTime - pollingStartTime;
    long pollingLatencyMillis = pollingLatencyNanos / 1_000_000;
    LOGGER.debug(
        String.format(
            "Connection [%s] Statement [%s] Session [%s] Thrift polling latency: %dms",
            connectionUuid,
            statementId.toSQLExecStatementId(),
            sessionDebugInfo,
            pollingLatencyMillis));
    return statusResp;
  }

  DatabricksResultSet executeAsync(
      TExecuteStatementReq request,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session,
      StatementType statementType)
      throws SQLException {

    TExecuteStatementResp response;
    try {
      response = getThriftClient().ExecuteStatement(request);
      if (Arrays.asList(TStatusCode.ERROR_STATUS, TStatusCode.INVALID_HANDLE_STATUS)
          .contains(response.status.statusCode)) {
        LOGGER.error(
            "Received error status {} from Thrift Server for ExecuteStatement",
            response.getStatus());
        String originalSqlState = response.status.sqlState;
        String remappedSqlState =
            classifyTransientSqlState(response.status.errorMessage, originalSqlState);
        if (!Objects.equals(remappedSqlState, originalSqlState)) {
          LOGGER.info(
              "Remapped SQL state [{}] -> [{}] for transient error pattern in async execute response",
              originalSqlState,
              remappedSqlState);
        }
        throw new DatabricksSQLException(response.status.errorMessage, remappedSqlState);
      }
    } catch (DatabricksSQLException | TException e) {

      String errorMessage =
          String.format(
              "Error while receiving response from Thrift server. Request {%s}, Error {%s}",
              request.getClass().getSimpleName(), e.getMessage());
      LOGGER.error(e, errorMessage);
      if (e instanceof DatabricksSQLException) {
        throw new DatabricksHttpException(errorMessage, ((DatabricksSQLException) e).getSQLState());
      } else {
        throw new DatabricksHttpException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
      }
    }
    StatementId statementId = new StatementId(response.getOperationHandle().operationId);
    LOGGER.debug(
        String.format(
            "Executed statement in async for statementId [%s] in session [%s]",
            statementId.toSQLExecStatementId(), session.getSessionId()));
    DatabricksThreadContextHolder.setStatementId(statementId);
    if (parentStatement != null) {
      parentStatement.setStatementId(statementId);
    }
    StatementStatus statementStatus = getAsyncStatus(response.getStatus());

    return new DatabricksResultSet(
        statementStatus, statementId, null, statementType, parentStatement, session);
  }

  DatabricksResultSet getStatementResult(
      TOperationHandle operationHandle,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session)
      throws SQLException {
    LOGGER.debug(
        "getStatementResult for StatementId {}", StatementId.loggableStatementId(operationHandle));

    long getStatementResultStartTime = System.nanoTime();
    StatementId statementId = new StatementId(operationHandle.getOperationId());
    String sessionInfo = session.getSessionId() + " (" + session.getComputeResource() + ")";

    TGetOperationStatusReq request =
        new TGetOperationStatusReq()
            .setOperationHandle(operationHandle)
            .setGetProgressUpdate(false);
    TGetOperationStatusResp response;
    TFetchResultsResp resultSet = null;
    try {
      response = getOperationStatus(request, statementId);
      TOperationState operationState = response.getOperationState();
      if (operationState == TOperationState.CANCELED_STATE) {
        throw cancelledStatementException(statementId.toSQLExecStatementId());
      }
      if (operationState == TOperationState.FINISHED_STATE) {
        verifySuccessStatus(
            response.getStatus(), "getStatementResult", statementId.toSQLExecStatementId());

        long fetchStartTime = System.nanoTime();

        TFetchResultsReq resultsReq = createFetchResultsReqWithDefaults(operationHandle);
        resultsReq.setMaxRows(-1);
        setFetchMetadata(resultsReq);
        resultSet = executeFetchRequest(resultsReq);

        long fetchEndTime = System.nanoTime();
        long fetchLatencyNanos = fetchEndTime - fetchStartTime;
        long fetchLatencyMillis = fetchLatencyNanos / 1_000_000;
        LOGGER.debug(
            "Connection ["
                + connectionUuid
                + "] Statement ["
                + statementId.toSQLExecStatementId()
                + "] Session ["
                + sessionInfo
                + "] Thrift getStatementResult fetch latency: "
                + fetchLatencyMillis
                + "ms");

        long getStatementResultEndTime = System.nanoTime();
        long getStatementResultLatencyNanos =
            getStatementResultEndTime - getStatementResultStartTime;
        long getStatementResultLatencyMillis = getStatementResultLatencyNanos / 1_000_000;
        LOGGER.debug(
            "Connection ["
                + connectionUuid
                + "] Statement ["
                + statementId.toSQLExecStatementId()
                + "] Session ["
                + sessionInfo
                + "] Thrift getStatementResult latency: "
                + getStatementResultLatencyMillis
                + "ms");

        return new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            statementId,
            resultSet,
            StatementType.SQL,
            parentStatement,
            session);
      }
    } catch (TException e) {
      long getStatementResultEndTime = System.nanoTime();
      long getStatementResultLatencyNanos = getStatementResultEndTime - getStatementResultStartTime;
      long getStatementResultLatencyMillis = getStatementResultLatencyNanos / 1_000_000;
      LOGGER.debug(
          "Connection ["
              + connectionUuid
              + "] Statement ["
              + statementId.toSQLExecStatementId()
              + "] Session ["
              + sessionInfo
              + "] Thrift getStatementResult latency (with error): "
              + getStatementResultLatencyMillis
              + "ms");

      String errorMessage =
          String.format(
              "Error while receiving response from Thrift server. StatementId {%s}, Error {%s}",
              StatementId.loggableStatementId(request.getOperationHandle()), e.getMessage());
      LOGGER.error(e, errorMessage);
      throw new DatabricksHttpException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
    }
    StatementStatus executionStatus = getStatementStatus(response);

    long getStatementResultEndTime = System.nanoTime();
    long getStatementResultLatencyNanos = getStatementResultEndTime - getStatementResultStartTime;
    long getStatementResultLatencyMillis = getStatementResultLatencyNanos / 1_000_000;
    LOGGER.debug(
        "Connection ["
            + connectionUuid
            + "] Statement ["
            + statementId.toSQLExecStatementId()
            + "] Session ["
            + sessionInfo
            + "] Thrift getStatementResult latency: "
            + getStatementResultLatencyMillis
            + "ms");

    return new DatabricksResultSet(
        executionStatus, statementId, resultSet, StatementType.SQL, parentStatement, session);
  }

  DatabricksConfig getDatabricksConfig() {
    return databricksConfig;
  }

  void updateConfig(DatabricksConfig newConfig) {
    this.databricksConfig = newConfig;
  }

  private TFetchResultsResp executeFetchRequest(TFetchResultsReq request) throws SQLException {
    TFetchResultsResp response;
    try {
      response = getThriftClient().FetchResults(request);
    } catch (TException e) {
      String errorMessage =
          String.format(
              "Error while fetching results from Thrift server. Request maxRows=%d, "
                  + "maxBytes=%d, Error {%s}",
              request.getMaxRows(), request.getMaxBytes(), e.getMessage());
      throw new DatabricksHttpException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
    }

    String statementId = StatementId.loggableStatementId(request.getOperationHandle());
    verifySuccessStatus(
        response.getStatus(),
        String.format(
            "Error while fetching results Request maxRows=%d, maxBytes=%d. "
                + "Response hasMoreRows=%s",
            request.getMaxRows(), request.getMaxBytes(), response.hasMoreRows),
        statementId);

    return response;
  }

  private TFetchResultsReq createFetchResultsReqWithDefaults(TOperationHandle operationHandle) {
    return new TFetchResultsReq()
        .setOperationHandle(operationHandle)
        .setFetchType((short) 0) // 0 represents Query output. 1 represents Log
        .setMaxRows(maxRowsPerBlock) // Max number of rows that should be returned in the rowset.
        .setMaxBytes(DEFAULT_BYTE_LIMIT);
  }

  private void setFetchMetadata(TFetchResultsReq request) {
    if (ProtocolFeatureUtil.supportsResultSetMetadataFromFetch(serverProtocolVersion)) {
      request.setIncludeResultSetMetadata(true);
    }
  }

  /**
   * Fetches results using FETCH_ABSOLUTE orientation starting from the given row offset.
   *
   * <p>This method is used by the streaming chunk provider to seek to a specific row position and
   * fetch a batch of results.
   *
   * @param operationHandle The operation handle for the statement
   * @param startRowOffset The row offset to start fetching from (0-indexed)
   * @return The fetch results response
   * @throws DatabricksHttpException if the fetch fails
   */
  TFetchResultsResp fetchResultsWithAbsoluteOffset(
      TOperationHandle operationHandle, long startRowOffset) throws SQLException {
    String statementId = StatementId.loggableStatementId(operationHandle);
    LOGGER.debug(
        "Fetching results with FETCH_ABSOLUTE at offset {} for statement {}",
        startRowOffset,
        statementId);

    TFetchResultsReq request =
        new TFetchResultsReq()
            .setOperationHandle(operationHandle)
            .setStartRowOffset(startRowOffset)
            .setFetchType((short) 0) // 0 represents Query output
            .setMaxRows(maxRowsPerBlock)
            .setMaxBytes(DEFAULT_BYTE_LIMIT);

    TFetchResultsResp response;
    try {
      response = getThriftClient().FetchResults(request);
    } catch (TException e) {
      String errorMessage =
          String.format(
              "Error while fetching results from Thrift server with FETCH_ABSOLUTE. "
                  + "startRowOffset=%d, maxRows=%d, Error {%s}",
              startRowOffset, request.getMaxRows(), e.getMessage());
      LOGGER.error(e, errorMessage);
      throw new DatabricksHttpException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
    }

    verifySuccessStatus(
        response.getStatus(),
        String.format(
            "Error while fetching results with FETCH_ABSOLUTE. startRowOffset=%d, hasMoreRows=%s",
            startRowOffset, response.hasMoreRows),
        statementId);

    return response;
  }

  private TFetchResultsResp listFunctions(TGetFunctionsReq request)
      throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetFunctionsResp response = getThriftClient().GetFunctions(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp listPrimaryKeys(TGetPrimaryKeysReq request)
      throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetPrimaryKeysResp response = getThriftClient().GetPrimaryKeys(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp listCrossReferences(TGetCrossReferenceReq request)
      throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetCrossReferenceResp response = getThriftClient().GetCrossReference(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp getTables(TGetTablesReq request) throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetTablesResp response = getThriftClient().GetTables(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp getTableTypes(TGetTableTypesReq request)
      throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetTableTypesResp response = getThriftClient().GetTableTypes(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp getCatalogs(TGetCatalogsReq request) throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetCatalogsResp response = getThriftClient().GetCatalogs(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp listSchemas(TGetSchemasReq request) throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetSchemasResp response = getThriftClient().GetSchemas(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp getTypeInfo(TGetTypeInfoReq request) throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetTypeInfoResp response = getThriftClient().GetTypeInfo(request);
    return fetchMetadataResults(response);
  }

  private TFetchResultsResp listColumns(TGetColumnsReq request) throws TException, SQLException {
    if (enableDirectResults) request.setGetDirectResults(DEFAULT_DIRECT_RESULTS);
    TGetColumnsResp response = getThriftClient().GetColumns(request);
    return fetchMetadataResults(response);
  }

  /** Creates a new thrift client for the given endpoint URL and authentication headers. */
  TCLIService.Client getThriftClient() {
    if (DriverUtil.isRunningAgainstFake()) {
      return FAKE_SHARED_CLIENT.get();
    }
    return newThriftClient();
  }

  private TCLIService.Client newThriftClient() {
    DatabricksHttpTTransport transport =
        new DatabricksHttpTTransport(
            DatabricksHttpClientFactory.getInstance().getClient(connectionContext),
            endpointUrl,
            databricksConfig,
            connectionContext);
    return new TCLIService.Client(DatabricksHttpTTransport.newProtocol(transport));
  }

  /**
   * Fetches the metadata results from the given response object. If the response object contains a
   * directResults field, then the metadata results are fetched from the directResults field.
   * Otherwise, the metadata results are fetched by polling the operation status.
   *
   * @param response Thrift response object
   * @return metadata results {@link TFetchResultsResp}
   * @param <TResp> Thrift response type
   * @param <FResp> Thrift response field type
   * @throws TException if an error occurs while fetching the operation status during polling
   * @throws DatabricksSQLException if an error occurs while fetching the metadata results
   */
  private <TResp extends TBase<TResp, FResp>, FResp extends TFieldIdEnum>
      TFetchResultsResp fetchMetadataResults(TResp response) throws TException, SQLException {
    String contextDescription =
        String.format(
            "%s status [%s]",
            response.getClass().getSimpleName(),
            response.getFieldValue(response.fieldForId(statusFieldId)));
    checkResponseForErrors(response);

    // Get the operation status from direct results if present
    TGetOperationStatusResp statusResp = null;
    FResp directResultsField = response.fieldForId(directResultsFieldId);

    // Get the operation handle from the response
    FResp operationHandleField = response.fieldForId(operationHandleFieldId);
    TOperationHandle operationHandle =
        response.isSet(operationHandleField)
            ? (TOperationHandle) response.getFieldValue(operationHandleField)
            : null;
    String statementId =
        (operationHandle != null) ? StatementId.loggableStatementId(operationHandle) : "null";

    if (response.isSet(directResultsField)) {
      TSparkDirectResults directResults =
          (TSparkDirectResults) response.getFieldValue(directResultsField);
      TGetOperationStatusResp directOperationStatus = directResults.getOperationStatus();
      checkDirectResultsForErrorStatus(
          directResults,
          status ->
              String.format(
                  "%s errorMessage [%s], sqlState [%s], errorCode [%s], "
                      + "operationErrorMessage [%s], operationSqlState [%s]",
                  response.getClass().getSimpleName(),
                  enrichErrorMessage(status),
                  status.getSqlState(),
                  status.isSetErrorCode() ? status.getErrorCode() : null,
                  directOperationStatus == null ? null : directOperationStatus.getErrorMessage(),
                  directOperationStatus == null ? null : directOperationStatus.getSqlState()),
          statementId);
      statusResp = directResults.getOperationStatus();
      checkOperationStatusForErrors(statusResp, statementId);
    }

    LOGGER.debug("Poll for operation status for statementId: {}", statementId);

    // Polling until query operation state is finished
    TGetOperationStatusReq statusReq =
        new TGetOperationStatusReq()
            .setOperationHandle(operationHandle)
            .setGetProgressUpdate(false);
    TimeoutHandler metadataTimeoutHandler =
        new TimeoutHandler(
            connectionContext.getMetadataOperationTimeout(),
            "Metadata operation for statement: " + statementId,
            () -> {
              try {
                if (operationHandle != null) {
                  LOGGER.debug("Canceling metadata operation due to timeout: {}", statementId);
                  cancelOperation(new TCancelOperationReq().setOperationHandle(operationHandle));
                }
              } catch (Exception e) {
                LOGGER.warn("Failed to cancel metadata operation on timeout: {}", e.getMessage());
              }
            },
            DatabricksDriverErrorCode.OPERATION_TIMEOUT_ERROR);
    while (shouldContinuePolling(statusResp)) {
      metadataTimeoutHandler.checkTimeout();
      try {
        statusResp = getThriftClient().GetOperationStatus(statusReq);
      } catch (TTransportException e) {
        if (isInterrupted(e)) {
          // Like an interrupted poll sleep below, but a failed cancel can't hide the interrupt.
          LOGGER.error(
              "Metadata operation interrupted for statement [{}], canceling operation",
              statementId);
          if (operationHandle != null) {
            cancelAfterInterrupt(operationHandle, statementId);
          }
          throw new DatabricksSQLException(
              "Metadata operation interrupted",
              e,
              DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR);
        }
        throw buildTransportFailureException(statementId, e);
      }
      checkOperationStatusForErrors(statusResp, statementId);
      if (!shouldContinuePolling(statusResp)) {
        break;
      }
      try {
        TimeUnit.MILLISECONDS.sleep(asyncPollIntervalMillis);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        LOGGER.error(
            "Metadata operation interrupted for statement [{}], canceling operation", statementId);
        if (operationHandle != null) {
          cancelOperation(new TCancelOperationReq().setOperationHandle(operationHandle));
        }
        throw new DatabricksSQLException(
            "Metadata operation interrupted",
            e,
            DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR);
      }
    }

    if (hasResultDataInDirectResults(response)) {
      // The first response has result data
      // There is no polling in this case as status was already finished
      TSparkDirectResults directResults =
          (TSparkDirectResults) response.getFieldValue(directResultsField);
      return directResults.getResultSet();
    } else {
      // Fetch the result data after polling
      FResp statusField = response.fieldForId(statusFieldId);
      TStatus status = (TStatus) response.getFieldValue(statusField);
      verifySuccessStatus(status, contextDescription, statementId);

      TFetchResultsReq resultsReq = createFetchResultsReqWithDefaults(operationHandle);
      resultsReq.setMaxRows(DEFAULT_ROW_LIMIT_PER_BLOCK);
      return executeFetchRequest(resultsReq);
    }
  }

  /**
   * Check the response for errors.
   *
   * @param response Thrift response object
   * @param <T> Thrift response type
   * @param <F> Thrift response field type
   * @throws DatabricksSQLException if the response contains an error status
   */
  private <T extends TBase<T, F>, F extends TFieldIdEnum> void checkResponseForErrors(
      TBase<T, F> response) throws DatabricksSQLException {
    F operationHandleField = response.fieldForId(operationHandleFieldId);
    F statusField = response.fieldForId(statusFieldId);
    TStatus status = (TStatus) response.getFieldValue(statusField);

    if (!response.isSet(operationHandleField) || isErrorStatusCode(status)) {
      // if the operationHandle has not been set, it is an error from the server.
      LOGGER.error("Error thrift response for {}: {}", response.getClass().getSimpleName(), status);
      String originalSqlState = status.getSqlState();
      String remappedSqlState =
          classifyTransientSqlState(status.getErrorMessage(), originalSqlState);
      if (!Objects.equals(remappedSqlState, originalSqlState)) {
        LOGGER.info(
            "Remapped SQL state [{}] -> [{}] for transient error pattern in thrift response",
            originalSqlState,
            remappedSqlState);
      }
      throw new DatabricksSQLException(
          status.getErrorMessage(),
          remappedSqlState,
          DatabricksDriverErrorCode.EXECUTE_STATEMENT_FAILED);
    }
  }

  private void checkOperationStatusForErrors(TGetOperationStatusResp statusResp, String statementId)
      throws SQLException {
    if (statusResp == null) {
      return;
    }

    // Check TStatus for INVALID_HANDLE_STATUS — this can happen when the server restarts
    // and the operation handle becomes invalid. Without this check, the polling loop would
    // continue indefinitely since operationState may not be set in the response.
    if (statusResp.isSetStatus() && isErrorStatusCode(statusResp.getStatus())) {
      String serverError = enrichErrorMessage(statusResp.getStatus());
      String errorMsg =
          String.format(
              "Operation status check failed with status code: [%s] for statement [%s], "
                  + "error: [%s]",
              statusResp.getStatus().getStatusCode(), statementId, serverError);
      LOGGER.error(errorMsg);
      String originalSqlState = statusResp.isSetSqlState() ? statusResp.getSqlState() : null;
      String remappedSqlState = classifyTransientSqlState(serverError, originalSqlState);
      if (!Objects.equals(remappedSqlState, originalSqlState)) {
        LOGGER.info(
            "Remapped SQL state [{}] -> [{}] for transient error pattern in statement [{}]",
            originalSqlState,
            remappedSqlState,
            statementId);
      }
      throw new DatabricksSQLException(
          errorMsg, remappedSqlState, DatabricksDriverErrorCode.EXECUTE_STATEMENT_FAILED);
    }

    if (statusResp.isSetOperationState()
        && statusResp.getOperationState() == TOperationState.CANCELED_STATE) {
      throw cancelledStatementException(statementId);
    }

    if (statusResp.isSetOperationState() && isErrorOperationState(statusResp.getOperationState())) {
      String serverError = enrichErrorMessage(statusResp.getStatus());
      String errorMsg =
          String.format(
              "Operation failed with error: [%s] for statement [%s], with response [%s]",
              serverError, statementId, statusResp);
      LOGGER.error(errorMsg);

      String sqlState = statusResp.getSqlState();
      if (QUERY_EXECUTION_TIMEOUT_SQLSTATE.equals(sqlState)
          || statusResp.getOperationState() == TOperationState.TIMEDOUT_STATE) {
        throw new DatabricksTimeoutException(
            errorMsg, null, DatabricksDriverErrorCode.OPERATION_TIMEOUT_ERROR);
      }

      String remappedSqlState = classifyTransientSqlState(serverError, sqlState);
      if (!Objects.equals(remappedSqlState, sqlState)) {
        LOGGER.info(
            "Remapped SQL state [{}] -> [{}] for transient error pattern in statement [{}]",
            sqlState,
            remappedSqlState,
            statementId);
      }
      throw new DatabricksSQLException(
          errorMsg, remappedSqlState, DatabricksDriverErrorCode.EXECUTE_STATEMENT_FAILED);
    }
  }

  /**
   * Builds a DatabricksSQLException for transport-level failures (e.g. HTTP 502 Bad Gateway) during
   * polling. Uses SQL state 08S01 (communication link failure) so callers can identify retryable
   * errors.
   */
  private DatabricksSQLException buildTransportFailureException(
      String statementId, TTransportException e) {
    String errorMsg =
        String.format(
            "Lost connection to server while polling statement [%s] (%s). "
                + "This is typically a transient error (e.g. HTTP 502 Bad Gateway) "
                + "indicating the cluster was temporarily unavailable. Cause: %s",
            statementId, e.getClass().getSimpleName(), e.getMessage());
    LOGGER.error(errorMsg, e);
    return new DatabricksSQLException(errorMsg, e, COMMUNICATION_LINK_FAILURE_SQLSTATE);
  }

  private void cancelAfterInterrupt(TOperationHandle operationHandle, String statementId) {
    try {
      cancelOperation(new TCancelOperationReq().setOperationHandle(operationHandle));
    } catch (Exception e) {
      LOGGER.warn(
          "Failed to cancel interrupted operation for statement [{}]: {}",
          statementId,
          e.getMessage());
    }
  }

  /** True when a status poll failed because the thread was interrupted, e.g. in a retry wait. */
  private static boolean isInterrupted(TTransportException e) {
    if (Thread.currentThread().isInterrupted()) {
      return true;
    }
    Throwable cause = e.getCause();
    for (int depth = 0; cause != null && depth < 16; depth++) {
      if (cause instanceof DatabricksSQLException
          && DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR
              .name()
              .equals(((DatabricksSQLException) cause).getSQLState())) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  private boolean shouldContinuePolling(TGetOperationStatusResp statusResp) {
    return statusResp == null
        || !statusResp.isSetOperationState()
        || isPendingOperationState(statusResp.getOperationState());
  }

  private <T extends TBase<T, F>, F extends TFieldIdEnum> boolean hasResultDataInDirectResults(
      TBase<T, F> response) {
    F directResultsField = response.fieldForId(directResultsFieldId);
    if (!response.isSet(directResultsField)) {
      return false;
    }
    TSparkDirectResults directResults =
        (TSparkDirectResults) response.getFieldValue(directResultsField);
    return directResults.isSetResultSet() && directResults.isSetResultSetMetadata();
  }

  private DatabricksSQLException cancelledStatementException(String statementId) {
    String msg = String.format("Statement [%s] was cancelled", statementId);
    LOGGER.info(msg);
    // silentExceptions=true: cancellations are common in BI tools and should not
    // emit ERROR-level telemetry
    return new DatabricksSQLException(
        msg,
        OPERATION_CANCELLED_SQLSTATE,
        DatabricksDriverErrorCode.EXECUTE_STATEMENT_CANCELLED,
        true);
  }

  private boolean isErrorStatusCode(TStatus status) {
    if (status == null || !status.isSetStatusCode()) {
      LOGGER.error("Status code is not set, marking the response as failed");
      return true;
    }
    TStatusCode statusCode = status.getStatusCode();
    return statusCode == TStatusCode.ERROR_STATUS
        || statusCode == TStatusCode.INVALID_HANDLE_STATUS;
  }

  private boolean isErrorOperationState(TOperationState state) {
    return state == TOperationState.ERROR_STATE
        || state == TOperationState.CLOSED_STATE
        || state == TOperationState.TIMEDOUT_STATE;
  }

  private boolean isPendingOperationState(TOperationState state) {
    return state == TOperationState.RUNNING_STATE || state == TOperationState.PENDING_STATE;
  }

  void setServerProtocolVersion(TProtocolVersion protocolVersion) {
    serverProtocolVersion = protocolVersion;
  }

  private TimeoutHandler getTimeoutHandler(
      TExecuteStatementResp response,
      int timeoutInSeconds,
      DatabricksDriverErrorCode internalErrorCode) {
    final TOperationHandle operationHandle = response.getOperationHandle();
    final String statementId = StatementId.loggableStatementId(operationHandle);

    return new TimeoutHandler(
        timeoutInSeconds,
        "Statement ID: " + statementId,
        () -> {
          try {
            LOGGER.debug("Canceling operation due to timeout: {}", statementId);
            cancelOperation(new TCancelOperationReq().setOperationHandle(operationHandle));
          } catch (Exception e) {
            LOGGER.warn("Failed to cancel operation on timeout: {}", e.getMessage());
          }
        },
        internalErrorCode);
  }

  /**
   * Gets the operation status for the given statement. Package-visible to allow heartbeat polling
   * from {@link DatabricksThriftServiceClient#checkStatementAlive}.
   */
  TGetOperationStatusResp getOperationStatus(
      TGetOperationStatusReq statusReq, StatementId statementId) throws TException {
    long operationStatusStartTime = System.nanoTime();
    TGetOperationStatusResp operationStatus = getThriftClient().GetOperationStatus(statusReq);
    long operationStatusEndTime = System.nanoTime();
    long operationStatusLatencyMillis =
        (operationStatusEndTime - operationStatusStartTime) / 1_000_000;
    LOGGER.debug(
        "Statement [{}] Thrift operation status latency: {}ms",
        statementId.toSQLExecStatementId(),
        operationStatusLatencyMillis);
    TelemetryHelper.recordGetOperationStatus(
        connectionContext, statementId.toSQLExecStatementId(), operationStatusLatencyMillis);
    return operationStatus;
  }
}
