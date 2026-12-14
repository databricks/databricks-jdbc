package com.databricks.jdbc.api.impl;

import static com.databricks.jdbc.common.DatabricksJdbcConstants.EMPTY_STRING;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.OPERATION_CANCELLED_SQLSTATE;
import static com.databricks.jdbc.common.util.DatabricksThriftUtil.getArrowMetadata;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.*;

import com.databricks.jdbc.api.IDatabricksResultSet;
import com.databricks.jdbc.api.IExecutionStatus;
import com.databricks.jdbc.api.impl.arrow.ArrowResult;
import com.databricks.jdbc.api.impl.arrow.ChunkProvider;
import com.databricks.jdbc.api.impl.arrow.LazyThriftInlineArrowResult;
import com.databricks.jdbc.api.impl.arrow.StreamingInlineArrowResult;
import com.databricks.jdbc.api.impl.converters.ConverterHelper;
import com.databricks.jdbc.api.impl.converters.JavaTimeConverter;
import com.databricks.jdbc.api.impl.converters.ObjectConverter;
import com.databricks.jdbc.api.impl.thrift.StreamingColumnarResult;
import com.databricks.jdbc.api.impl.volume.VolumeOperationResult;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksResultSetInternal;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.Nullable;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.WarningUtil;
import com.databricks.jdbc.dbclient.IDatabricksClient;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksSQLFeatureNotSupportedException;
import com.databricks.jdbc.exception.DatabricksValidationException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.core.*;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.latency.TelemetryCollector;
import com.databricks.jdbc.telemetry.latency.TelemetryCollectorManager;
import com.databricks.sdk.support.ToStringer;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.primitives.Primitives;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.net.URL;
import java.sql.*;
import java.time.*;
import java.util.Calendar;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.http.entity.InputStreamEntity;

public class DatabricksResultSet implements IDatabricksResultSet, IDatabricksResultSetInternal {

  enum ResultSetType {
    SEA_ARROW_BATCH,
    SEA_ARROW_ENABLED,
    SEA_COLUMNAR_INLINE,
    SEA_INLINE,
    THRIFT_ARROW_ENABLED,
    THRIFT_INLINE,
    UNASSIGNED
  }

  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(DatabricksResultSet.class);
  protected static final String AFFECTED_ROWS_COUNT = "num_affected_rows";
  private static final String REPEAT_COUNT = "repeat";
  private final ExecutionStatus executionStatus;
  private final StatementId statementId;
  private final IExecutionResult executionResult;
  private final DatabricksResultSetMetaData resultSetMetaData;
  private final StatementType statementType;
  private final IDatabricksStatementInternal parentStatement;
  private Long updateCount;
  private boolean isClosed;
  private SQLWarning warnings = null;
  private boolean wasNull;
  private boolean silenceNonTerminalExceptions = false;
  // Off by default: callers may rely on getObject(int, Class) returning a String for classes the
  // driver cannot convert to (EnableStrictGetObjectConversion). Only the session constructors
  // (query results) read the property; metadata and in-memory result sets keep the default.
  private boolean strictGetObjectConversion = false;

  private ResultSetType resultSetType = ResultSetType.UNASSIGNED;

  private boolean complexDatatypeSupport = false;
  // Type map for getObject(int) on in-memory array result sets (Array.getResultSet(Map)); only
  // java.time mappings for DATE/TIMESTAMP columns are applied.
  private Map<String, Class<?>> typeMap = null;
  // Session time zone of the nested Arrow TIMESTAMP values in an in-memory array result set, in
  // which java.time results are reported; null otherwise.
  private ZoneId timestampZone = null;
  private boolean geoSpatialSupport = false;
  private boolean usesBoundedResultContract = false;
  // True when the owning SEA connection targets an all-purpose cluster. Statement IDs recovered via
  // getStatement(rawId) carry no APC target, so the connection compute is also consulted.
  private boolean allPurposeClusterConnection = false;
  // Set when next() exhausts a SEA result whose manifest row count cannot be relied on.
  // This lets isAfterLast() distinguish being ON the last row from moving PAST it.
  private boolean streamingSeaResultExhausted = false;
  private boolean thriftNativeMetadataResult = false;

  // Cached telemetry collector resolved once at construction time to avoid
  // per-row overhead in next(). The connection-to-collector mapping is stable
  // for the lifetime of a result set.
  private final TelemetryCollector cachedTelemetryCollector;
  private boolean iterationTelemetryStarted = false;

  // Client-side maxRows enforcement. This central check in next() is the single
  // enforcement point using the full long precision from getLargeMaxRows().
  // No per-impl maxRows enforcement exists — all implementations delegate to this check.
  private final long maxRowsLimit;
  private long rowsReturned = 0;
  private boolean truncatedByMaxRows = false; // tracks client-side truncation for cursor methods
  // Flag to bypass maxRows check during getUpdateCount() internal iteration,
  // which calls next() to sum affected-row counts for DML statements.
  private boolean countingUpdateRows = false;

  // Constructor for SEA result set
  public DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      ResultData resultData,
      ResultManifest resultManifest,
      StatementType statementType,
      IDatabricksSession session,
      IDatabricksStatementInternal parentStatement)
      throws SQLException {
    this.executionStatus = new ExecutionStatus(statementStatus);
    this.statementId = statementId;
    this.thriftNativeMetadataResult =
        resultManifest != null && Boolean.TRUE.equals(resultManifest.getIsNativeMetadataResult());
    if (resultData != null) {
      this.executionResult =
          ExecutionResultFactory.getResultSet(
              resultData, resultManifest, statementId, session, parentStatement);
      this.resultSetMetaData =
          new DatabricksResultSetMetaData(
              statementId,
              resultManifest,
              resultData.getExternalLinks() != null,
              session.getConnectionContext());
      switch (resultManifest.getFormat()) {
        case ARROW_BATCH:
          this.resultSetType = ResultSetType.SEA_ARROW_BATCH;
          break;
        case ARROW_STREAM:
          this.resultSetType = ResultSetType.SEA_ARROW_ENABLED;
          break;
        case JSON_ARRAY:
          this.resultSetType = ResultSetType.SEA_INLINE;
          break;
        case COLUMN_BASED_SET:
          this.resultSetType = ResultSetType.SEA_COLUMNAR_INLINE;
          break;
        default:
          break;
      }
    } else {
      executionResult = null;
      resultSetMetaData = null;
    }
    this.complexDatatypeSupport = session.getConnectionContext().isComplexDatatypeSupportEnabled();
    this.geoSpatialSupport = session.getConnectionContext().isGeoSpatialSupportEnabled();
    this.usesBoundedResultContract =
        session.getConnectionContext().isBoundedSeaApiEnabled()
            || session.getConnectionContext().isAllPurposeCluster();
    this.allPurposeClusterConnection = session.getConnectionContext().isAllPurposeCluster();
    this.strictGetObjectConversion =
        session.getConnectionContext().isStrictGetObjectConversionEnabled();
    this.statementType = statementType;
    this.updateCount = null;
    this.parentStatement = parentStatement;
    this.cachedTelemetryCollector = resolveTelemetryCollector(parentStatement);
    this.maxRowsLimit = resolveMaxRowsLimit(parentStatement);
    this.isClosed = false;
    this.wasNull = false;
    startHeartbeatIfEnabled();
  }

  @VisibleForTesting
  public DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      StatementType statementType,
      IDatabricksStatementInternal parentStatement,
      IExecutionResult executionResult,
      DatabricksResultSetMetaData resultSetMetaData,
      boolean complexDatatypeSupport) {
    this.executionStatus = new ExecutionStatus(statementStatus);
    this.statementId = statementId;
    this.executionResult = executionResult;
    this.resultSetMetaData = resultSetMetaData;
    this.statementType = statementType;
    this.updateCount = null;
    this.parentStatement = parentStatement;
    this.cachedTelemetryCollector = resolveTelemetryCollector(parentStatement);
    this.maxRowsLimit = resolveMaxRowsLimit(parentStatement);
    this.isClosed = false;
    this.wasNull = false;
    this.complexDatatypeSupport = complexDatatypeSupport;
  }

  // Constructor for thrift result set
  public DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      TFetchResultsResp resultsResp,
      StatementType statementType,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session)
      throws SQLException {
    this.executionStatus = new ExecutionStatus(statementStatus);
    this.statementId = statementId;
    if (resultsResp != null) {
      this.executionResult =
          ExecutionResultFactory.getResultSet(resultsResp, session, parentStatement);
      long rowSize = executionResult.getRowCount();
      List<String> arrowMetadata = getArrowMetadata(resultsResp.getResultSetMetadata());
      this.resultSetMetaData =
          new DatabricksResultSetMetaData(
              statementId,
              resultsResp.getResultSetMetadata(),
              rowSize,
              executionResult.getChunkCount(),
              arrowMetadata,
              session.getConnectionContext());
      switch (resultsResp.getResultSetMetadata().getResultFormat()) {
        case COLUMN_BASED_SET:
          this.resultSetType = ResultSetType.THRIFT_INLINE;
          break;
        case URL_BASED_SET:
        case ARROW_BASED_SET:
          this.resultSetType = ResultSetType.THRIFT_ARROW_ENABLED;
          break;
      }
    } else {
      this.executionResult = null;
      this.resultSetMetaData = null;
    }
    this.complexDatatypeSupport = session.getConnectionContext().isComplexDatatypeSupportEnabled();
    this.geoSpatialSupport = session.getConnectionContext().isGeoSpatialSupportEnabled();
    this.strictGetObjectConversion =
        session.getConnectionContext().isStrictGetObjectConversionEnabled();
    this.statementType = statementType;
    this.updateCount = null;
    this.parentStatement = parentStatement;
    this.cachedTelemetryCollector = resolveTelemetryCollector(parentStatement);
    this.maxRowsLimit = resolveMaxRowsLimit(parentStatement);
    this.isClosed = false;
    this.wasNull = false;
    startHeartbeatIfEnabled();
  }

  /* Constructing results for getUDTs, getTypeInfo, getProcedures metadata calls */
  public DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      List<String> columnNames,
      List<String> columnTypeText,
      int[] columnTypes,
      int[] columnTypePrecisions,
      int[] isNullables,
      Object[][] rows,
      StatementType statementType) {
    this.executionStatus = new ExecutionStatus(statementStatus);
    this.statementId = statementId;
    this.executionResult = ExecutionResultFactory.getResultSet(rows);
    this.resultSetMetaData =
        new DatabricksResultSetMetaData(
            statementId,
            columnNames,
            columnTypeText,
            columnTypes,
            columnTypePrecisions,
            isNullables,
            rows.length);
    this.statementType = statementType;
    this.updateCount = null;
    this.parentStatement = null;
    this.cachedTelemetryCollector = null;
    this.maxRowsLimit = 0;
    this.isClosed = false;
    this.wasNull = false;
  }

  // Constructing metadata result set in thrift flow
  public DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      List<String> columnNames,
      List<String> columnTypeText,
      List<Integer> columnTypes,
      List<Integer> columnTypePrecisions,
      List<Nullable> columnNullables,
      List<List<Object>> rows,
      StatementType statementType) {
    this.executionStatus = new ExecutionStatus(statementStatus);
    this.statementId = statementId;
    this.executionResult = ExecutionResultFactory.getResultSet(rows);
    this.resultSetMetaData =
        new DatabricksResultSetMetaData(
            statementId,
            columnNames,
            columnTypeText,
            columnTypes,
            columnTypePrecisions,
            columnNullables,
            rows.size());
    this.statementType = statementType;
    this.updateCount = null;
    this.parentStatement = null;
    this.cachedTelemetryCollector = null;
    this.maxRowsLimit = 0;
    this.isClosed = false;
    this.wasNull = false;
  }

  // Constructing metadata result set in SEA flow
  public DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      List<ColumnMetadata> columnMetadataList,
      List<List<Object>> rows,
      StatementType statementType) {
    this(statementStatus, statementId, columnMetadataList, rows, statementType, false);
  }

  // In-memory result set whose rows may hold nested complex values (DatabricksArray#getResultSet)
  DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      List<ColumnMetadata> columnMetadataList,
      List<List<Object>> rows,
      StatementType statementType,
      boolean complexDatatypeSupport) {
    this(
        statementStatus,
        statementId,
        columnMetadataList,
        rows,
        /* temporalRows= */ null,
        /* typeMap= */ null,
        /* timestampZone= */ null,
        statementType,
        complexDatatypeSupport);
  }

  // As above. temporalRows holds exact java.time values for DATE/TIMESTAMP cells, read by
  // getObject(col, java.time class) and the numeric getters. typeMap's java.time mappings are
  // applied by getObject(int). timestampZone is the session time zone of nested Arrow TIMESTAMP
  // values: java.time results are reported in it, while the numeric getters keep reading the
  // exact values as is, matching the java.sql values. All three may be null.
  DatabricksResultSet(
      StatementStatus statementStatus,
      StatementId statementId,
      List<ColumnMetadata> columnMetadataList,
      List<List<Object>> rows,
      List<List<Object>> temporalRows,
      Map<String, Class<?>> typeMap,
      ZoneId timestampZone,
      StatementType statementType,
      boolean complexDatatypeSupport) {
    this.executionStatus = new ExecutionStatus(statementStatus);
    this.statementId = statementId;
    this.complexDatatypeSupport = complexDatatypeSupport;
    this.typeMap = typeMap;
    this.timestampZone = timestampZone;
    this.executionResult = ExecutionResultFactory.getResultSet(rows, temporalRows);
    this.resultSetMetaData =
        new DatabricksResultSetMetaData(statementId, columnMetadataList, rows.size());
    this.statementType = statementType;
    this.updateCount = null;
    this.parentStatement = null;
    this.cachedTelemetryCollector = null;
    this.maxRowsLimit = 0;
    this.isClosed = false;
    this.wasNull = false;
  }

  /**
   * Advances the cursor to the next row of the result set. Returns {@code false} when no more rows
   * are available or when the client-side {@code maxRows} limit has been reached.
   *
   * <p>{@code rowsReturned} tracks how many rows have been delivered to the caller through this
   * ResultSet instance. It is only incremented during normal (non-DML-counting) iteration and
   * assumes single-threaded access, which is the standard JDBC contract.
   *
   * @return {@code true} if the new current row is valid; {@code false} if there are no more rows
   * @throws SQLException if the result set is closed or an error occurs
   */
  @Override
  public boolean next() throws SQLException {
    checkIfClosed();
    if (executionResult == null) {
      throw new DatabricksSQLException(
          "Cannot iterate: no result data available. "
              + "For async execution, call getExecutionResult() first.",
          DatabricksDriverErrorCode.INVALID_STATE);
    }
    // No rows are delivered after cancellation takes effect: surface the typed cancelled state
    // (HY008) instead of a server error from a fetch racing the cancel.
    if (parentStatement != null && parentStatement.isCancelConfirmed(statementId)) {
      stopHeartbeat();
      throw cancelledException(null);
    }
    // Client-side maxRows truncation: stop before delegating to the underlying result
    // implementation when the limit has been reached. This is skipped during
    // getUpdateCount() internal iteration (countingUpdateRows) to avoid breaking DML
    // row counting. This is the single maxRows enforcement point for all implementations.
    if (maxRowsLimit > 0 && rowsReturned >= maxRowsLimit && !countingUpdateRows) {
      LOGGER.debug(
          "maxRows limit ({}) reached for statement {}; returning false after {} rows",
          maxRowsLimit,
          StatementId.loggableStatementId(statementId),
          rowsReturned);
      if (!truncatedByMaxRows) {
        truncatedByMaxRows = true;
        if (cachedTelemetryCollector != null) {
          cachedTelemetryCollector.recordResultSetIteration(
              statementId.toSQLExecStatementId(), resultSetMetaData.getChunkCount(), false);
        }
      }
      return false;
    }
    boolean hasNext;
    try {
      hasNext = this.executionResult.next();
    } catch (Exception e) {
      // Stop heartbeat on iteration failure — prevents keeping the warehouse alive
      // for an abandoned ResultSet (up to 10 ticks × interval before self-stop).
      stopHeartbeat();
      // A cancel that races an in-flight fetch surfaces as a server not-found (the operation is
      // already cancelled server-side). When cancel was requested locally, report the typed
      // cancelled state with the original failure as cause. An interrupted reader keeps its
      // THREAD_INTERRUPTED_ERROR and interrupt flag instead.
      if (parentStatement != null
          && parentStatement.isCancelRequested(statementId)
          && !Thread.currentThread().isInterrupted()) {
        throw cancelledException(e);
      }
      throw e;
    }
    // Only count rows for customer iteration, not internal DML counting
    // (getUpdateCount() sets countingUpdateRows=true to iterate over affected-row counts
    // without inflating the user-visible row counter).
    if (hasNext && !countingUpdateRows) {
      rowsReturned++;
    }
    // Iteration telemetry only uses the first call (start time) and end of stream (latency), so
    // skip the per-row calls in between.
    if ((!hasNext || !iterationTelemetryStarted) && cachedTelemetryCollector != null) {
      iterationTelemetryStarted = true;
      cachedTelemetryCollector.recordResultSetIteration(
          statementId.toSQLExecStatementId(), resultSetMetaData.getChunkCount(), hasNext);
    }
    if (!hasNext) {
      stopHeartbeat();
      // An empty result is never AFTER last (JDBC), so only mark exhaustion once a row was visited.
      if (usesExhaustionForCursorState() && executionResult.getCurrentRow() >= 0) {
        streamingSeaResultExhausted = true;
      }
    }
    return hasNext;
  }

  /**
   * Builds the typed cancelled exception for this result set's execution, matching the message,
   * SQLState (HY008), error code (1008) and silent-telemetry contract of the client-side cancel
   * paths. {@code cause} carries the underlying producer failure (e.g. the not-found error from a
   * fetch that raced the cancel); may be null for a read that starts after cancellation.
   */
  private DatabricksSQLException cancelledException(Throwable cause) {
    DatabricksSQLException exception =
        new DatabricksSQLException(
            String.format("Statement [%s] was cancelled", statementId.toSQLExecStatementId()),
            OPERATION_CANCELLED_SQLSTATE,
            DatabricksDriverErrorCode.EXECUTE_STATEMENT_CANCELLED,
            true);
    if (cause != null) {
      exception.initCause(cause);
    }
    return exception;
  }

  @Override
  public void close() throws DatabricksSQLException {
    // Idempotency guard. Besides making close() safe to call more than once, this also breaks the
    // mutual recursion that occurs when closeOnCompletion() is enabled (ES-1978361): closing the
    // ResultSet notifies the parent Statement (handleResultSetClose), which closes the Statement,
    // which closes the ResultSet again. Returning early on the re-entrant call stops the loop.
    if (isClosed) {
      return;
    }
    // Mark closed before notifying the parent Statement, so any re-entrant close() triggered via
    // handleResultSetClose() short-circuits at the guard above instead of recursing.
    isClosed = true;
    stopHeartbeat();
    // Proactively close server operation when ResultSet is closed explicitly.
    closeServerOperation();
    if (executionResult != null) {
      executionResult.close();
    }
    if (parentStatement != null) {
      parentStatement.handleResultSetClose(this);
    }
  }

  /** Proactively closes the server-side operation via the parent statement. */
  private void closeServerOperation() {
    if (parentStatement != null) {
      parentStatement.closeServerOperation();
    }
  }

  /** Starts heartbeat polling if enabled on the connection and this result set is eligible. */
  private void startHeartbeatIfEnabled() {
    if (parentStatement == null || statementId == null) {
      return;
    }
    if (!isHeartbeatEligible()) {
      return;
    }

    try {
      // Use JDBC unwrap() to handle pooled connection wrappers (HikariCP, DBCP)
      java.sql.Connection rawConn = parentStatement.getStatement().getConnection();
      DatabricksConnection conn;
      if (rawConn instanceof DatabricksConnection) {
        conn = (DatabricksConnection) rawConn;
      } else if (rawConn.isWrapperFor(DatabricksConnection.class)) {
        conn = rawConn.unwrap(DatabricksConnection.class);
      } else {
        LOGGER.debug("Cannot start heartbeat: connection is not a DatabricksConnection");
        return;
      }

      ResultHeartbeatManager mgr = conn.getHeartbeatManager();
      if (mgr == null) {
        return; // heartbeat not enabled
      }

      // Capture only what the lambda needs — avoid capturing 'this' to prevent
      // abandoned ResultSets from keeping the warehouse alive via heartbeat.
      // Note: capturing 'client' retains a reference to the session/connection. If the
      // connection is GC'd without close(), heartbeat RPCs will fail and self-stop after
      // maxConsecutiveFailures (10 ticks, ~10 min at 60s interval). Acceptable tradeoff.
      final IDatabricksClient client = conn.getSession().getDatabricksClient();
      final StatementId capturedStatementId = this.statementId;
      final int maxConsecutiveFailures = 10;
      final java.util.concurrent.atomic.AtomicInteger consecutiveFailures =
          new java.util.concurrent.atomic.AtomicInteger(0);
      // Read the stopped flag from the manager on each tick instead of pre-capturing.
      // Pre-capturing caused an orphan-flag bug: startHeartbeat() internally calls
      // stopHeartbeat() which removes and replaces the flag, leaving the lambda with a
      // permanently-true reference. Reading from the manager each tick always gets the
      // current flag.
      final ResultHeartbeatManager capturedMgr = mgr;

      Runnable heartbeatTask =
          () -> {
            // Read current flag each tick — avoids orphan-flag issue
            java.util.concurrent.atomic.AtomicBoolean stopped =
                capturedMgr.getStoppedFlag(capturedStatementId);
            if (stopped.get()) {
              return; // client/session may be closed, skip RPC
            }
            try {
              boolean alive = client.checkStatementAlive(capturedStatementId);
              consecutiveFailures.set(0); // reset on success
              if (!alive) {
                LOGGER.info(
                    "Heartbeat detected terminal state for statement {}, stopping",
                    capturedStatementId.toSQLExecStatementId());
                capturedMgr.stopHeartbeat(capturedStatementId);
              }
            } catch (Throwable e) {
              if (e instanceof VirtualMachineError) {
                capturedMgr.stopHeartbeat(capturedStatementId);
                throw (VirtualMachineError) e;
              }
              if (capturedMgr.getStoppedFlag(capturedStatementId).get()) {
                return;
              }
              if (e instanceof java.sql.SQLFeatureNotSupportedException) {
                LOGGER.debug(
                    "Heartbeat not supported by client for statement {}, stopping",
                    capturedStatementId.toSQLExecStatementId());
                capturedMgr.stopHeartbeat(capturedStatementId);
                return;
              }
              int failures = consecutiveFailures.incrementAndGet();
              if (failures == 1) {
                LOGGER.info(
                    "Heartbeat failed for statement {} (first failure): {}",
                    capturedStatementId.toSQLExecStatementId(),
                    e.getMessage());
              } else {
                LOGGER.debug(
                    "Heartbeat failed for statement {} (failure {}/{}): {}",
                    capturedStatementId.toSQLExecStatementId(),
                    failures,
                    maxConsecutiveFailures,
                    e.getMessage());
              }
              if (failures >= maxConsecutiveFailures) {
                LOGGER.warn(
                    "Heartbeat stopped for statement {} after {} consecutive failures. "
                        + "Server-side results may expire. Last error: {}",
                    capturedStatementId.toSQLExecStatementId(),
                    failures,
                    e.getMessage());
                capturedMgr.stopHeartbeat(capturedStatementId);
              }
            }
          };

      mgr.startHeartbeat(capturedStatementId, heartbeatTask);
      LOGGER.debug(
          "Heartbeat started for statement {} (resultType={}, interval={}s)",
          capturedStatementId.toSQLExecStatementId(),
          resultSetType,
          mgr.getIntervalSeconds());
    } catch (Exception e) {
      LOGGER.debug("Failed to start heartbeat: {}", e.getMessage());
    }
  }

  /** Stops the heartbeat for this result set's statement. Idempotent. */
  private void stopHeartbeat() {
    if (parentStatement == null || statementId == null) {
      return;
    }
    try {
      // Use same unwrap pattern as startHeartbeatIfEnabled() for pooled connections
      java.sql.Connection rawConn = parentStatement.getStatement().getConnection();
      DatabricksConnection conn;
      if (rawConn instanceof DatabricksConnection) {
        conn = (DatabricksConnection) rawConn;
      } else if (rawConn.isWrapperFor(DatabricksConnection.class)) {
        conn = rawConn.unwrap(DatabricksConnection.class);
      } else {
        return;
      }
      ResultHeartbeatManager mgr = conn.getHeartbeatManager();
      if (mgr != null) {
        mgr.stopHeartbeat(statementId);
      }
    } catch (Exception e) {
      LOGGER.debug("Failed to stop heartbeat: {}", e.getMessage());
    }
  }

  /**
   * Determines whether this result set is eligible for heartbeat polling. Package-visible for
   * testing.
   *
   * <p>Heartbeat is NOT needed when:
   *
   * <ul>
   *   <li>No execution result (nothing to fetch, also covers async PENDING/RUNNING with no data)
   *   <li>SEA inline (InlineJsonResult): all rows loaded in memory at construction
   *   <li>Update count (DML): no result rows to keep alive
   *   <li>Direct results (CLOSED state): server already closed, data fully delivered
   *   <li>Async execution (PENDING/RUNNING): user controls polling via getExecutionResult()
   * </ul>
   */
  boolean isHeartbeatEligible() {
    // No execution result — nothing to fetch
    if (executionResult == null) {
      return false;
    }
    if (statementId != null
        && (statementId.isAllPurposeCluster()
            || (allPurposeClusterConnection && !statementId.isRealtimeSession()))) {
      LOGGER.debug("Heartbeat is not supported for APC statements");
      return false;
    }
    // SEA inline — all data loaded in memory at construction
    if (resultSetType == ResultSetType.SEA_INLINE) {
      return false;
    }
    // Update count — no result rows
    if (statementType == StatementType.UPDATE) {
      return false;
    }
    // Check execution state
    if (executionStatus != null) {
      com.databricks.jdbc.api.ExecutionState state = executionStatus.getExecutionState();
      // Direct results — server already closed
      if (state == com.databricks.jdbc.api.ExecutionState.CLOSED) {
        return false;
      }
      // Async execution — user controls polling
      if (state == com.databricks.jdbc.api.ExecutionState.PENDING
          || state == com.databricks.jdbc.api.ExecutionState.RUNNING) {
        return false;
      }
    }
    return true;
  }

  private static TelemetryCollector resolveTelemetryCollector(
      IDatabricksStatementInternal parentStatement) {
    try {
      if (parentStatement != null) {
        IDatabricksConnectionContext connectionContext =
            ((DatabricksConnection) parentStatement.getStatement().getConnection())
                .getConnectionContext();
        if (connectionContext != null) {
          return TelemetryCollectorManager.getInstance().getOrCreateCollector(connectionContext);
        }
      }
    } catch (Exception e) {
      LOGGER.trace("Error resolving telemetry collector: {}", e.getMessage());
    }
    return null;
  }

  private static long resolveMaxRowsLimit(IDatabricksStatementInternal parentStatement) {
    try {
      if (parentStatement != null) {
        // Use getLargeMaxRows() to preserve full long precision.
        // getMaxRows() returns int and silently truncates values > Integer.MAX_VALUE.
        return parentStatement.getLargeMaxRows();
      }
    } catch (SQLException e) {
      // Narrow to SQLException (the only checked exception from getLargeMaxRows).
      LOGGER.warn("Error resolving maxRows limit: {}", e.getMessage());
    }
    return 0;
  }

  @Override
  public boolean wasNull() throws SQLException {
    checkIfClosed();
    return this.wasNull;
  }

  @Override
  public String getString(int columnIndex) throws SQLException {
    if (resultSetType == ResultSetType.SEA_INLINE) {
      return getStringForSeaInline(columnIndex);
    }
    if (resultSetType == ResultSetType.UNASSIGNED) {
      checkIfClosed();
      Object object = getObjectForConversion(columnIndex);
      if (object == null) {
        return null;
      }
      return resultSetMetaData.getColumnConverter(columnIndex).toString(object);
    }
    return getConvertedObject(columnIndex, ObjectConverter::toString, () -> null);
  }

  private String getStringForSeaInline(int columnIndex) throws SQLException {
    checkIfClosed();
    Object object = getObjectInternal(columnIndex);
    if (object == null) {
      return null;
    }
    String metadata = resultSetMetaData.getColumnTypeName(columnIndex);
    if (isComplexType(metadata) && MetadataParser.mayContainTime(metadata)) {
      ComplexDataTypeParser parser = new ComplexDataTypeParser();
      if (parser.hasTime(metadata)) {
        return parser.formatComplexTypeStringForResult(
            object.toString(), metadata.substring(0, metadata.indexOf('<')).trim(), metadata);
      }
    }
    return resultSetMetaData.getColumnConverter(columnIndex).toString(object);
  }

  @Override
  public boolean getBoolean(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toBoolean, () -> false);
  }

  @Override
  public byte getByte(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toByte, () -> (byte) 0);
  }

  @Override
  public short getShort(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toShort, () -> (short) 0, true);
  }

  @Override
  public int getInt(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toInt, () -> 0, true);
  }

  @Override
  public long getLong(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toLong, () -> 0L, true);
  }

  @Override
  public float getFloat(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toFloat, () -> 0.0f);
  }

  @Override
  public double getDouble(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toDouble, () -> 0.0);
  }

  @Override
  public BigDecimal getBigDecimal(int columnIndex, int scale) throws SQLException {
    return getConvertedObject(
        columnIndex,
        (converter, object) -> {
          BigDecimal bd = converter.toBigDecimal(object);
          return applyScaleToBigDecimal(bd, columnIndex, scale);
        },
        () -> null);
  }

  @Override
  public byte[] getBytes(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toByteArray, () -> null);
  }

  @Override
  public Date getDate(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toDate, () -> null);
  }

  @Override
  public Time getTime(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toTime, () -> null);
  }

  @Override
  public Timestamp getTimestamp(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toTimestamp, () -> null);
  }

  @Override
  public InputStream getAsciiStream(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toAsciiStream, () -> null);
  }

  @Override
  public InputStream getUnicodeStream(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toUnicodeStream, () -> null);
  }

  @Override
  public InputStream getBinaryStream(int columnIndex) throws SQLException {
    return getConvertedObject(columnIndex, ObjectConverter::toBinaryStream, () -> null);
  }

  @Override
  public String getString(String columnLabel) throws SQLException {
    return getString(getColumnNameIndex(columnLabel));
  }

  @Override
  public boolean getBoolean(String columnLabel) throws SQLException {
    return getBoolean(getColumnNameIndex(columnLabel));
  }

  @Override
  public byte getByte(String columnLabel) throws SQLException {
    return getByte(getColumnNameIndex(columnLabel));
  }

  @Override
  public short getShort(String columnLabel) throws SQLException {
    return getShort(getColumnNameIndex(columnLabel));
  }

  @Override
  public int getInt(String columnLabel) throws SQLException {
    return getInt(getColumnNameIndex(columnLabel));
  }

  @Override
  public long getLong(String columnLabel) throws SQLException {
    return getLong(getColumnNameIndex(columnLabel));
  }

  @Override
  public float getFloat(String columnLabel) throws SQLException {
    return getFloat(getColumnNameIndex(columnLabel));
  }

  @Override
  public double getDouble(String columnLabel) throws SQLException {
    return getDouble(getColumnNameIndex(columnLabel));
  }

  @Override
  public BigDecimal getBigDecimal(String columnLabel, int scale) throws SQLException {
    return getBigDecimal(getColumnNameIndex(columnLabel), scale);
  }

  @Override
  public byte[] getBytes(String columnLabel) throws SQLException {
    return getBytes(getColumnNameIndex(columnLabel));
  }

  @Override
  public Date getDate(String columnLabel) throws SQLException {
    return getDate(getColumnNameIndex(columnLabel));
  }

  @Override
  public Time getTime(String columnLabel) throws SQLException {
    return getTime(getColumnNameIndex(columnLabel));
  }

  @Override
  public Timestamp getTimestamp(String columnLabel) throws SQLException {
    return getTimestamp(getColumnNameIndex(columnLabel));
  }

  @Override
  public InputStream getAsciiStream(String columnLabel) throws SQLException {
    return getAsciiStream(getColumnNameIndex(columnLabel));
  }

  @Override
  public InputStream getUnicodeStream(String columnLabel) throws SQLException {
    return getUnicodeStream(getColumnNameIndex(columnLabel));
  }

  @Override
  public InputStream getBinaryStream(String columnLabel) throws SQLException {
    return getBinaryStream(getColumnNameIndex(columnLabel));
  }

  @Override
  public SQLWarning getWarnings() throws SQLException {
    checkIfClosed();
    return warnings;
  }

  @Override
  public void clearWarnings() throws SQLException {
    checkIfClosed();
    warnings = null;
  }

  @Override
  public String getCursorName() throws SQLException {
    checkIfClosed();
    return EMPTY_STRING;
  }

  @Override
  public ResultSetMetaData getMetaData() throws SQLException {
    return resultSetMetaData;
  }

  public boolean isThriftNativeMetadataResult() {
    return thriftNativeMetadataResult;
  }

  /**
   * Checks if the given type name represents a geospatial type (GEOMETRY or GEOGRAPHY).
   *
   * @param typeName The type name to check
   * @return true if the type name starts with GEOMETRY or GEOGRAPHY, false otherwise
   */
  private static boolean isGeospatialType(String typeName) {
    return typeName.startsWith(GEOMETRY) || typeName.startsWith(GEOGRAPHY);
  }

  @Override
  public Object getObject(int columnIndex) throws SQLException {
    checkIfClosed();
    Object obj = getObjectInternal(columnIndex);
    if (obj == null) {
      return null;
    }
    int columnType = resultSetMetaData.getColumnType(columnIndex);
    String columnTypeName = resultSetMetaData.getColumnTypeName(columnIndex);
    if (typeMap != null) {
      // Only in-memory array result sets have a type map; skip the lookup for everything else.
      Class<?> javaTimeType = JavaTimeConverter.getJavaTimeMapping(typeMap, columnTypeName);
      if (javaTimeType != null) {
        return getJavaTimeObject(columnIndex, javaTimeType);
      }
    }
    // Geospatial types: handle independently of complex datatype flag
    if (isGeospatialType(columnTypeName)) {
      return handleGeospatialType(obj, columnTypeName);
    }
    // separate handling for complex data types
    if (isComplexType(columnTypeName)) {
      return handleComplexDataTypes(obj, columnTypeName);
    }
    // VARIANT types should only accept String objects
    if (VARIANT.equals(columnTypeName)) {
      if (!(obj instanceof String)) {
        throw new DatabricksValidationException(
            "VARIANT type only supports String objects, got: " + obj.getClass().getSimpleName());
      }
    }
    // TODO: Add separate handling for INTERVAL JSON_ARRAY result format.
    return ConverterHelper.convertSqlTypeToJavaType(columnType, obj);
  }

  private Object handleGeospatialType(Object obj, String columnName) throws DatabricksSQLException {
    if (resultSetType == ResultSetType.SEA_INLINE) {
      obj = convertGeospatialForSEAInline(obj, columnName);
    }
    return obj;
  }

  private Object convertGeospatialForSEAInline(Object obj, String columnName)
      throws DatabricksSQLException {
    if (columnName.startsWith(GEOMETRY)) {
      return ConverterHelper.getConverterForColumnType(Types.OTHER, GEOMETRY)
          .toDatabricksGeometry(obj);
    } else if (columnName.startsWith(GEOGRAPHY)) {
      return ConverterHelper.getConverterForColumnType(Types.OTHER, GEOGRAPHY)
          .toDatabricksGeography(obj);
    }
    return obj;
  }

  private Object handleComplexDataTypes(Object obj, String columnName)
      throws DatabricksSQLException {
    if (resultSetType == ResultSetType.SEA_INLINE) {
      obj = convertToComplexDataTypesForSEAInline(obj, columnName);
    }
    return complexDatatypeSupport ? obj : obj.toString();
  }

  private Object convertToComplexDataTypesForSEAInline(Object obj, String columnName)
      throws DatabricksSQLException {
    ComplexDataTypeParser parser =
        new ComplexDataTypeParser(complexDatatypeSupport && geoSpatialSupport);
    if (columnName.startsWith(ARRAY)) {
      return parser.parseJsonStringToDbArray(obj.toString(), columnName);
    } else if (columnName.startsWith(MAP)) {
      return parser.parseJsonStringToDbMap(obj.toString(), columnName);
    } else if (columnName.startsWith(STRUCT)) {
      return parser.parseJsonStringToDbStruct(obj.toString(), columnName);
    }
    throw new DatabricksParsingException(
        "Unexpected metadata format. Type is not a COMPLEX: " + columnName,
        DatabricksDriverErrorCode.JSON_PARSING_ERROR,
        silenceNonTerminalExceptions);
  }

  @Override
  public Object getObject(String columnLabel) throws SQLException {
    checkIfClosed();
    return getObject(getColumnNameIndex(columnLabel));
  }

  @Override
  public int findColumn(String columnLabel) throws SQLException {
    checkIfClosed();
    int columnIndex = getColumnNameIndex(columnLabel);
    if (columnIndex == -1) {
      LOGGER.error("Column not found: {}", columnLabel);
      throw new DatabricksSQLException(
          "Column not found: " + columnLabel,
          DatabricksDriverErrorCode.RESULT_SET_ERROR,
          silenceNonTerminalExceptions);
    }
    return columnIndex;
  }

  @Override
  public Reader getCharacterStream(int columnIndex) throws SQLException {
    checkIfClosed();
    Object obj = getObjectForConversion(columnIndex);
    if (obj == null) {
      return null;
    }
    int columnType = resultSetMetaData.getColumnType(columnIndex);
    ObjectConverter converter = ConverterHelper.getConverterForSqlType(columnType);
    return converter.toCharacterStream(obj);
  }

  @Override
  public Reader getCharacterStream(String columnLabel) throws SQLException {
    return getCharacterStream(getColumnNameIndex(columnLabel));
  }

  @Override
  public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
    return getBigDecimal(columnIndex, resultSetMetaData.getScale(columnIndex));
  }

  @Override
  public BigDecimal getBigDecimal(String columnLabel) throws SQLException {
    return getBigDecimal(getColumnNameIndex(columnLabel));
  }

  @Override
  public boolean isBeforeFirst() throws SQLException {
    checkIfClosed();
    return executionResult.getCurrentRow() == -1;
  }

  /**
   * {@inheritDoc}
   *
   * <p><b>Limitation:</b> For lazy/streaming result sets ({@link LazyThriftResult}, {@link
   * StreamingColumnarResult}, {@link LazyThriftInlineArrowResult}, {@link
   * StreamingInlineArrowResult}), this method cannot reliably determine the cursor position. The
   * total row count remains unknown until all rows are fetched, preventing accurate detection of
   * whether the cursor is after the last row. This is specific to Databricks JDBC dialect.
   */
  @Override
  public boolean isAfterLast() throws SQLException {
    checkIfClosed();
    // Account for client-side maxRows truncation
    if (truncatedByMaxRows) {
      return true;
    }
    // Streaming SEA cursors remain on their final row after exhaustion, and their manifests may
    // omit total_row_count. Track the failed next() call to distinguish ON last from AFTER last.
    if (usesExhaustionForCursorState()) {
      return streamingSeaResultExhausted;
    }
    return executionResult.getCurrentRow() >= resultSetMetaData.getTotalRows();
  }

  @Override
  public boolean isFirst() throws SQLException {
    checkIfClosed();
    // Exhausted cursors keep their final row index; after next() returns false they are AFTER last.
    if (usesExhaustionForCursorState() && streamingSeaResultExhausted) {
      return false;
    }
    return executionResult.getCurrentRow() == 0;
  }

  /**
   * {@inheritDoc}
   *
   * <p>This method uses different strategies based on the result set type:
   *
   * <ul>
   *   <li>For lazy/streaming result types ({@link LazyThriftResult}, {@link
   *       StreamingColumnarResult}, {@link LazyThriftInlineArrowResult}, {@link
   *       StreamingInlineArrowResult}): Checks if there are no more rows available (using {@code
   *       hasNext()}), since the total row count is unknown until all rows are fetched.
   *   <li>For other result types: Compares the current row position against the known total row
   *       count.
   * </ul>
   *
   * @return {@code true} if the cursor is on the last row, {@code false} otherwise
   * @throws SQLException if the result set is closed or an error occurs
   */
  @Override
  public boolean isLast() throws SQLException {
    checkIfClosed();
    // Account for client-side maxRows truncation: if the next next() call would
    // hit the limit, this is the last row the caller will see.
    if (maxRowsLimit > 0 && rowsReturned >= maxRowsLimit) {
      return true;
    }
    // Exhausted cursors keep their final row index; after next() returns false they are AFTER last.
    if (usesExhaustionForCursorState() && streamingSeaResultExhausted) {
      return false;
    }
    if (executionResult instanceof LazyThriftResult
        || executionResult instanceof StreamingColumnarResult
        || executionResult instanceof LazyThriftInlineArrowResult
        || executionResult instanceof StreamingInlineArrowResult) {
      return executionResult.getCurrentRow() >= 0 && !executionResult.hasNext();
    }
    // SEA Arrow manifests may omit total_row_count, so use provider state.
    if (executionResult instanceof ArrowResult
        && (usesBoundedResultContract || !resultSetMetaData.hasKnownTotalRows())) {
      return executionResult.getCurrentRow() >= 0 && !executionResult.hasNext();
    }
    return executionResult.getCurrentRow() == resultSetMetaData.getTotalRows() - 1;
  }

  private boolean usesExhaustionForCursorState() {
    return resultSetType == ResultSetType.SEA_COLUMNAR_INLINE
        || (executionResult instanceof ArrowResult
            && (usesBoundedResultContract || !resultSetMetaData.hasKnownTotalRows()));
  }

  @Override
  public void beforeFirst() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC does not support random access (beforeFirst)");
  }

  @Override
  public void afterLast() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC does not support random access (afterLast)");
  }

  @Override
  public boolean first() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC does not support random access (first)");
  }

  @Override
  public boolean last() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC does not support random access (last)");
  }

  @Override
  public int getRow() throws SQLException {
    checkIfClosed();
    // JDBC spec: getRow() returns 0 when cursor is not on a valid row (after last)
    if (truncatedByMaxRows) {
      return 0;
    }
    // Exhausted cursors keep their final row index; after next() returns false they are AFTER last.
    if (usesExhaustionForCursorState() && streamingSeaResultExhausted) {
      return 0;
    }
    return (int) executionResult.getCurrentRow() + 1;
  }

  @Override
  public boolean absolute(int row) throws SQLException {
    checkIfClosed();
    if (row < 1 || row < executionResult.getCurrentRow()) {
      throw new DatabricksSQLFeatureNotSupportedException(
          "Invalid operation for forward only ResultSets");
    }
    while (executionResult.getCurrentRow() < row - 1) {
      if (!next()) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean relative(int rows) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC does not support random access (relative)");
  }

  @Override
  public boolean previous() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC does not support random access (previous)");
  }

  @Override
  public void setFetchDirection(int direction) throws SQLException {
    checkIfClosed();
    // Only allow forward direction
    if (direction != ResultSet.FETCH_FORWARD) {
      throw new DatabricksSQLFeatureNotSupportedException(
          "Databricks JDBC only supports FETCH_FORWARD direction");
    }
  }

  @Override
  public int getFetchDirection() throws SQLException {
    checkIfClosed();
    return ResultSet.FETCH_FORWARD;
  }

  @Override
  public void setFetchSize(int rows) throws SQLException {
    /* As we fetch chunks of data together,
    setting fetchSize is an overkill.
    Hence, we don't support it.*/
    LOGGER.debug("public void setFetchSize(int rows = {})", rows);
    checkIfClosed();
    String warningString = "As FetchSize is not supported in the Databricks JDBC, ignoring it";
    LOGGER.debug(warningString);
    warnings = WarningUtil.addWarning(warnings, warningString);
  }

  @Override
  public int getFetchSize() throws SQLException {
    LOGGER.debug("public int getFetchSize()");
    checkIfClosed();
    String warningString =
        "As FetchSize is not supported in the Databricks JDBC, we don't set it in the first place";
    LOGGER.debug(warningString);
    warnings = WarningUtil.addWarning(warnings, warningString);
    return 0;
  }

  @Override
  public int getType() throws SQLException {
    checkIfClosed();
    return ResultSet.TYPE_FORWARD_ONLY;
  }

  @Override
  public int getConcurrency() throws SQLException {
    checkIfClosed();
    return ResultSet.CONCUR_READ_ONLY;
  }

  @Override
  public boolean rowUpdated() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support the function : rowUpdated");
  }

  @Override
  public boolean rowInserted() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support the function : rowInserted");
  }

  @Override
  public boolean rowDeleted() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support the function : rowDeleted");
  }

  @Override
  public void updateNull(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNull");
  }

  @Override
  public void updateBoolean(int columnIndex, boolean x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBoolean");
  }

  @Override
  public void updateByte(int columnIndex, byte x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateByte");
  }

  @Override
  public void updateShort(int columnIndex, short x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateShort");
  }

  @Override
  public void updateInt(int columnIndex, int x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateInt");
  }

  @Override
  public void updateLong(int columnIndex, long x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateLong");
  }

  @Override
  public void updateFloat(int columnIndex, float x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateFloat");
  }

  @Override
  public void updateDouble(int columnIndex, double x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateDouble");
  }

  @Override
  public void updateBigDecimal(int columnIndex, BigDecimal x) throws SQLException {
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBigDecimal");
  }

  @Override
  public void updateString(int columnIndex, String x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateString");
  }

  @Override
  public void updateBytes(int columnIndex, byte[] x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBytes");
  }

  @Override
  public void updateDate(int columnIndex, Date x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateDate");
  }

  @Override
  public void updateTime(int columnIndex, Time x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateTime");
  }

  @Override
  public void updateTimestamp(int columnIndex, Timestamp x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateTimestamp");
  }

  @Override
  public void updateAsciiStream(int columnIndex, InputStream x, int length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateAsciiStream");
  }

  @Override
  public void updateBinaryStream(int columnIndex, InputStream x, int length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBinaryStream");
  }

  @Override
  public void updateCharacterStream(int columnIndex, Reader x, int length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateCharacterStream");
  }

  @Override
  public void updateObject(int columnIndex, Object x, int scaleOrLength) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject");
  }

  @Override
  public void updateObject(int columnIndex, Object x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject");
  }

  @Override
  public void updateObject(int columnIndex, Object x, SQLType targetSqlType, int scaleOrLength)
      throws SQLException {
    LOGGER.debug(
        "public void updateObject(int columnIndex = {}, Object x = {}, SQLType targetSqlType = {}, int scaleOrLength = {})",
        columnIndex,
        x,
        targetSqlType,
        scaleOrLength);
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject(int columnIndex, Object x, SQLType targetSqlType, int scaleOrLength)");
  }

  @Override
  public void updateObject(String columnLabel, Object x, SQLType targetSqlType, int scaleOrLength)
      throws SQLException {
    LOGGER.debug(
        "public void updateObject(String columnLabel = {}, Object x = {}, SQLType targetSqlType = {}, int scaleOrLength = {})",
        columnLabel,
        x,
        targetSqlType,
        scaleOrLength);
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject(String columnLabel, Object x, SQLType targetSqlType, int scaleOrLength)");
  }

  public void updateObject(int columnIndex, Object x, SQLType targetSqlType) throws SQLException {
    LOGGER.debug(
        "public void updateObject(int columnIndex = {}, Object x = {}, SQLType targetSqlType = {})",
        columnIndex,
        x,
        targetSqlType);
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject(int columnIndex, Object x, SQLType targetSqlType)");
  }

  public void updateObject(String columnLabel, Object x, SQLType targetSqlType)
      throws SQLException {
    LOGGER.debug(
        "public void updateObject(String columnLabel = {}, Object x = {}, SQLType targetSqlType = {})",
        columnLabel,
        x,
        targetSqlType);
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject(String columnLabel, Object x, SQLType targetSqlType)");
  }

  @Override
  public void updateNull(String columnLabel) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNull");
  }

  @Override
  public void updateBoolean(String columnLabel, boolean x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBoolean");
  }

  @Override
  public void updateByte(String columnLabel, byte x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateByte");
  }

  @Override
  public void updateShort(String columnLabel, short x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateShort");
  }

  @Override
  public void updateInt(String columnLabel, int x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateInt");
  }

  @Override
  public void updateLong(String columnLabel, long x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateLong");
  }

  @Override
  public void updateFloat(String columnLabel, float x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateFloat");
  }

  @Override
  public void updateDouble(String columnLabel, double x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateDouble");
  }

  @Override
  public void updateBigDecimal(String columnLabel, BigDecimal x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBigDecimal");
  }

  @Override
  public void updateString(String columnLabel, String x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateString");
  }

  @Override
  public void updateBytes(String columnLabel, byte[] x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBytes");
  }

  @Override
  public void updateDate(String columnLabel, Date x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateDate");
  }

  @Override
  public void updateTime(String columnLabel, Time x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateTime");
  }

  @Override
  public void updateTimestamp(String columnLabel, Timestamp x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateTimestamp");
  }

  @Override
  public void updateAsciiStream(String columnLabel, InputStream x, int length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateAsciiStream");
  }

  @Override
  public void updateBinaryStream(String columnLabel, InputStream x, int length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBinaryStream");
  }

  @Override
  public void updateCharacterStream(String columnLabel, Reader reader, int length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateCharacterStream");
  }

  @Override
  public void updateObject(String columnLabel, Object x, int scaleOrLength) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject");
  }

  @Override
  public void updateObject(String columnLabel, Object x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateObject");
  }

  @Override
  public void insertRow() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support insert function : insertRow");
  }

  @Override
  public void updateRow() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateRow");
  }

  @Override
  public void deleteRow() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support deleteRow.");
  }

  @Override
  public void refreshRow() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : refreshRow");
  }

  @Override
  public void cancelRowUpdates() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support any row updates in the first place.");
  }

  @Override
  public void moveToInsertRow() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support moveToInsertRow.");
  }

  @Override
  public void moveToCurrentRow() throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support deleteRow.");
  }

  @Override
  public Statement getStatement() throws SQLException {
    checkIfClosed();
    /*
     *Retrieves the Statement object that produced this ResultSet object.
     *In case the resultSet is produced as a response of meta-data operations, this method returns null.
     */
    return (parentStatement != null) ? parentStatement.getStatement() : null;
  }

  /**
   * {@inheritDoc}
   *
   * <p>On a DATE, TIMESTAMP or string column, a {@code java.time} mapping (e.g. {@code
   * Map.of("DATE", LocalDate.class)}) returns the value as {@link #getObject(int, Class)} does, and
   * an unsupported one throws {@code UNSUPPORTED_OPERATION}, the same as the type maps of nested
   * arrays and structs. On a TIME column, keys match as for nested values (case-insensitively, and
   * {@code TIME} for any TIME type): a {@link LocalTime} mapping returns the exact value, and any
   * other {@code java.time} class returns {@code java.sql.Time}, as {@link #getObject(int)} does.
   * For other mappings and columns, a failed conversion returns null and adds a warning.
   */
  @Override
  public Object getObject(int columnIndex, Map<String, Class<?>> map) throws SQLException {
    checkIfClosed();
    Class<?> javaTimeType = getMappedJavaTimeType(columnIndex, map);
    if (javaTimeType != null) {
      return getJavaTimeObject(columnIndex, javaTimeType);
    }
    Object obj = getObjectForConversion(columnIndex);
    if (obj == null) {
      return null;
    }
    int columnSqlType = resultSetMetaData.getColumnType(columnIndex);
    String columnTypeText = resultSetMetaData.getColumnTypeName(columnIndex);
    if (columnSqlType == Types.TIME
        && JavaTimeConverter.mapsTimeToOtherJavaTimeType(map, columnTypeText)) {
      return ConverterHelper.convertSqlTypeToJavaType(columnSqlType, obj);
    }
    Class<?> returnObjectType = map.get(columnTypeText);
    if (returnObjectType != null) {
      try {
        if (isIntegralType(returnObjectType)) {
          // Match getLong()/getInt(): epoch days and milliseconds come from the exact value.
          obj = getExactTemporalValue(columnIndex, columnSqlType, obj);
        }
        return ConverterHelper.convertSqlTypeToSpecificJavaType(
            returnObjectType, columnSqlType, obj);
      } catch (Exception e) {
        addWarningAndLog(
            "Exception occurred while converting object into corresponding return object type using getObject(int columnIndex, Map<String, Class<?>> map). Returning null. Exception: "
                + e.getMessage());
        return null;
      }
    }
    addWarningAndLog(
        "Corresponding return object type not found while using getObject(int columnIndex, Map<String, Class<?>> map). Returning null. Object type: "
            + columnTypeText);
    return null;
  }

  @Override
  public Ref getRef(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getRef(int columnIndex)");
  }

  @Override
  public Blob getBlob(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getBlob(int columnIndex)");
  }

  @Override
  public Clob getClob(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getClob(int columnIndex)");
  }

  @Override
  /**
   * Retrieves the SQL `Array` from the specified column index in the result set.
   *
   * @param columnIndex the index of the column in the result set (1-based)
   * @return an `Array` object if the column contains an array; `null` if the value is SQL `NULL`
   * @throws SQLException if the column is not of `ARRAY` type or if any SQL error occurs
   */
  public Array getArray(int columnIndex) throws SQLException {
    LOGGER.debug("Getting Array from column index: {}", columnIndex);
    if (!complexDatatypeSupport) {
      LOGGER.error(
          "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it.");
      throw new DatabricksSQLException(
          "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it.",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_ARRAY_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    if (this.resultSetType.equals(ResultSetType.THRIFT_INLINE)
        || this.resultSetType.equals(ResultSetType.SEA_COLUMNAR_INLINE)
        || this.resultSetType.equals(ResultSetType.SEA_INLINE)) {
      LOGGER.error("Complex data types are not supported in inline mode");
      throw new DatabricksSQLException(
          "Complex data types are not supported in inline mode",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_ARRAY_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    checkIfClosed();
    Object obj = getObjectInternal(columnIndex);
    if (obj != null && !(obj instanceof DatabricksArray)) {
      throw new DatabricksSQLException(
          "Column "
              + columnIndex
              + " is not an ARRAY; cannot use getArray() (actual type: "
              + obj.getClass().getSimpleName()
              + ")",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_ARRAY_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    return (DatabricksArray) obj;
  }

  /**
   * Retrieves the SQL `Struct` from the specified column index in the result set.
   *
   * @param columnIndex the index of the column in the result set (1-based)
   * @return a `Struct` object if the column contains a struct; `null` if the value is SQL `NULL`
   * @throws SQLException if the column is not of `STRUCT` type or if any SQL error occurs
   */
  @Override
  public Struct getStruct(int columnIndex) throws SQLException {
    LOGGER.debug("Getting Struct from column index: {}", columnIndex);
    if (!complexDatatypeSupport) {
      LOGGER.error(
          "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it.");
      throw new DatabricksSQLException(
          "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it.",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_STRUCT_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    if (this.resultSetType.equals(ResultSetType.THRIFT_INLINE)
        || this.resultSetType.equals(ResultSetType.SEA_COLUMNAR_INLINE)
        || this.resultSetType.equals(ResultSetType.SEA_INLINE)) {
      LOGGER.error("Complex data types are not supported in inline mode");
      throw new DatabricksSQLException(
          "Complex data types are not supported in inline mode",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_STRUCT_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    checkIfClosed();
    Object obj = getObjectInternal(columnIndex);
    if (obj != null && !(obj instanceof DatabricksStruct)) {
      throw new DatabricksSQLException(
          "Column "
              + columnIndex
              + " is not a STRUCT; cannot use getStruct() (actual type: "
              + obj.getClass().getSimpleName()
              + ")",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_STRUCT_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    return (DatabricksStruct) obj;
  }

  /**
   * Retrieves the SQL {@code Map} from the specified column index in the result set.
   *
   * @param columnIndex the index of the column in the result set (1-based)
   * @return a {@code Map<String, Object>} if the column contains a map; {@code null} if the value
   *     is SQL {@code NULL}
   * @throws SQLException if the column is not of {@code MAP} type or if any SQL error occurs
   */
  @Override
  public Map getMap(int columnIndex) throws SQLException {
    LOGGER.debug("Getting Map from column index: {}", columnIndex);
    if (!complexDatatypeSupport) {
      LOGGER.error(
          "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it.");
      throw new DatabricksSQLException(
          "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it.",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    if (this.resultSetType.equals(ResultSetType.THRIFT_INLINE)
        || this.resultSetType.equals(ResultSetType.SEA_COLUMNAR_INLINE)
        || this.resultSetType.equals(ResultSetType.SEA_INLINE)) {
      LOGGER.error("Complex data types are not supported in inline mode");
      throw new DatabricksSQLException(
          "Complex data types are not supported in inline mode",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    checkIfClosed();
    Object obj = getObjectInternal(columnIndex);
    if (obj != null && !(obj instanceof DatabricksMap)) {
      throw new DatabricksSQLException(
          "Column "
              + columnIndex
              + " is not a MAP; cannot use getMap() (actual type: "
              + obj.getClass().getSimpleName()
              + ")",
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR,
          silenceNonTerminalExceptions);
    }
    return (Map<String, Object>) obj;
  }

  @Override
  public Object getObject(String columnLabel, Map<String, Class<?>> map) throws SQLException {
    return getObject(getColumnNameIndex(columnLabel), map);
  }

  @Override
  public Ref getRef(String columnLabel) throws SQLException {
    checkIfClosed();
    return getRef(getColumnNameIndex(columnLabel));
  }

  @Override
  public Blob getBlob(String columnLabel) throws SQLException {
    checkIfClosed();
    return getBlob(getColumnNameIndex(columnLabel));
  }

  @Override
  public Clob getClob(String columnLabel) throws SQLException {
    checkIfClosed();
    return getClob(getColumnNameIndex(columnLabel));
  }

  @Override
  public Array getArray(String columnLabel) throws SQLException {
    checkIfClosed();
    return getArray(getColumnNameIndex(columnLabel));
  }

  public Struct getStruct(String columnLabel) throws SQLException {
    checkIfClosed();
    return getStruct(getColumnNameIndex(columnLabel));
  }

  public Map getMap(String columnLabel) throws SQLException {
    checkIfClosed();
    return getMap(getColumnNameIndex(columnLabel));
  }

  @Override
  public Date getDate(int columnIndex, Calendar cal) throws SQLException {
    Date date = getDate(columnIndex);
    if (date != null && cal != null) {
      Calendar useCal = (Calendar) cal.clone();

      // Convert Date to LocalDate
      LocalDate ld = date.toLocalDate();

      // Set date fields in calendar (set time to midnight)
      useCal.set(Calendar.YEAR, ld.getYear());
      useCal.set(Calendar.MONTH, ld.getMonthValue() - 1); // Calendar months are 0-based
      useCal.set(Calendar.DAY_OF_MONTH, ld.getDayOfMonth());
      useCal.set(Calendar.HOUR_OF_DAY, 0);
      useCal.set(Calendar.MINUTE, 0);
      useCal.set(Calendar.SECOND, 0);
      useCal.set(Calendar.MILLISECOND, 0);

      return new Date(useCal.getTimeInMillis());
    }
    return date;
  }

  @Override
  public Date getDate(String columnLabel, Calendar cal) throws SQLException {
    checkIfClosed();
    return getDate(getColumnNameIndex(columnLabel), cal);
  }

  @Override
  public Time getTime(int columnIndex, Calendar cal) throws SQLException {
    Time time = getTime(columnIndex);
    if (time != null && cal != null) {
      Calendar useCal = (Calendar) cal.clone();

      // Convert Time to LocalTime
      LocalTime lt = time.toLocalTime();

      // Reset date to epoch (1970-01-01)
      useCal.set(Calendar.YEAR, 1970);
      useCal.set(Calendar.MONTH, Calendar.JANUARY);
      useCal.set(Calendar.DAY_OF_MONTH, 1);
      // Set time fields in calendar (keeping current date)
      useCal.set(Calendar.HOUR_OF_DAY, lt.getHour());
      useCal.set(Calendar.MINUTE, lt.getMinute());
      useCal.set(Calendar.SECOND, lt.getSecond());
      useCal.set(Calendar.MILLISECOND, (int) Math.floorMod(time.getTime(), 1_000L));

      return new Time(useCal.getTimeInMillis());
    }
    return time;
  }

  @Override
  public Time getTime(String columnLabel, Calendar cal) throws SQLException {
    checkIfClosed();
    return getTime(getColumnNameIndex(columnLabel), cal);
  }

  @Override
  public Timestamp getTimestamp(int columnIndex, Calendar cal) throws SQLException {
    Timestamp timestamp = getTimestamp(columnIndex);
    if (timestamp != null && cal != null) {
      Calendar useCal = (Calendar) cal.clone();
      // Convert timestamp to LocalDateTime
      LocalDateTime ldt = timestamp.toLocalDateTime();

      // Set the calendar fields using LocalDateTime components
      useCal.set(Calendar.YEAR, ldt.getYear());
      useCal.set(Calendar.MONTH, ldt.getMonthValue() - 1); // Calendar months are 0-based
      useCal.set(Calendar.DAY_OF_MONTH, ldt.getDayOfMonth());
      useCal.set(Calendar.HOUR_OF_DAY, ldt.getHour());
      useCal.set(Calendar.MINUTE, ldt.getMinute());
      useCal.set(Calendar.SECOND, ldt.getSecond());
      useCal.set(Calendar.MILLISECOND, 0);

      var ts = new Timestamp(useCal.getTimeInMillis());
      ts.setNanos(timestamp.getNanos());
      return ts;
    }
    return timestamp;
  }

  @Override
  public Timestamp getTimestamp(String columnLabel, Calendar cal) throws SQLException {
    return getTimestamp(getColumnNameIndex(columnLabel), cal);
  }

  @Override
  public URL getURL(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getURL(int columnIndex)");
  }

  @Override
  public URL getURL(String columnLabel) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getURL(String columnLabel)");
  }

  @Override
  public void updateRef(int columnIndex, Ref x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateRef(int columnIndex, Ref x)");
  }

  @Override
  public void updateRef(String columnLabel, Ref x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateRef(String columnLabel, Ref x)");
  }

  @Override
  public void updateBlob(int columnIndex, Blob x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateBlob(int columnIndex, Blob x)");
  }

  @Override
  public void updateBlob(String columnLabel, Blob x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateBlob(String columnLabel, Blob x)");
  }

  @Override
  public void updateClob(int columnIndex, Clob x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateClob(int columnIndex, Clob x)");
  }

  @Override
  public void updateClob(String columnLabel, Clob x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateClob(String columnLabel, Clob x)");
  }

  @Override
  public void updateArray(int columnIndex, Array x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateArray(int columnIndex, Array x)");
  }

  @Override
  public void updateArray(String columnLabel, Array x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateArray(String columnLabel, Array x)");
  }

  @Override
  public RowId getRowId(int columnIndex) throws SQLException {
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getRowId(int columnIndex)");
  }

  @Override
  public RowId getRowId(String columnLabel) throws SQLException {
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getRowId(String columnLabel)");
  }

  @Override
  public void updateRowId(int columnIndex, RowId x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateRowId(int columnIndex, RowId x)");
  }

  @Override
  public void updateRowId(String columnLabel, RowId x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - updateRowId(String columnLabel, RowId x)");
  }

  @Override
  public int getHoldability() throws SQLException {
    checkIfClosed();
    return ResultSet.CLOSE_CURSORS_AT_COMMIT;
  }

  @Override
  public boolean isClosed() throws SQLException {
    return isClosed;
  }

  @Override
  public void updateNString(int columnIndex, String nString) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNString");
  }

  @Override
  public void updateNString(String columnLabel, String nString) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNString");
  }

  @Override
  public void updateNClob(int columnIndex, NClob nClob) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNClob");
  }

  @Override
  public void updateNClob(String columnLabel, NClob nClob) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNClob");
  }

  @Override
  public NClob getNClob(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getNClob(int columnIndex)");
  }

  @Override
  public NClob getNClob(String columnLabel) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getNClob(String columnLabel)");
  }

  @Override
  public SQLXML getSQLXML(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getSQLXML(int columnIndex)");
  }

  @Override
  public SQLXML getSQLXML(String columnLabel) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getSQLXML(String columnLabel)");
  }

  @Override
  public void updateSQLXML(int columnIndex, SQLXML xmlObject) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateSQLXML");
  }

  @Override
  public void updateSQLXML(String columnLabel, SQLXML xmlObject) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateSQLXML");
  }

  @Override
  public String getNString(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getNString(int columnIndex)");
  }

  @Override
  public String getNString(String columnLabel) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getNString(String columnLabel)");
  }

  @Override
  public Reader getNCharacterStream(int columnIndex) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getNCharacterStream(int columnIndex)");
  }

  @Override
  public Reader getNCharacterStream(String columnLabel) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Not implemented in DatabricksResultSet - getNCharacterStream(String columnLabel)");
  }

  @Override
  public void updateNCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNCharacterStream");
  }

  @Override
  public void updateNCharacterStream(String columnLabel, Reader reader, long length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNCharacterStream");
  }

  @Override
  public void updateAsciiStream(int columnIndex, InputStream x, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateAsciiStream");
  }

  @Override
  public void updateBinaryStream(int columnIndex, InputStream x, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBinaryStream");
  }

  @Override
  public void updateCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateCharacterStream");
  }

  @Override
  public void updateAsciiStream(String columnLabel, InputStream x, long length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateAsciiStream");
  }

  @Override
  public void updateBinaryStream(String columnLabel, InputStream x, long length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBinaryStream");
  }

  @Override
  public void updateCharacterStream(String columnLabel, Reader reader, long length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateCharacterStream");
  }

  @Override
  public void updateBlob(int columnIndex, InputStream inputStream, long length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBlob");
  }

  @Override
  public void updateBlob(String columnLabel, InputStream inputStream, long length)
      throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBlob");
  }

  @Override
  public void updateClob(int columnIndex, Reader reader, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateClob");
  }

  @Override
  public void updateClob(String columnLabel, Reader reader, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateClob");
  }

  @Override
  public void updateNClob(int columnIndex, Reader reader, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNClob");
  }

  @Override
  public void updateNClob(String columnLabel, Reader reader, long length) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNClob");
  }

  @Override
  public void updateNCharacterStream(int columnIndex, Reader x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNCharacterStream");
  }

  @Override
  public void updateNCharacterStream(String columnLabel, Reader reader) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNCharacterStream");
  }

  @Override
  public void updateAsciiStream(int columnIndex, InputStream x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateAsciiStream");
  }

  @Override
  public void updateBinaryStream(int columnIndex, InputStream x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBinaryStream");
  }

  @Override
  public void updateCharacterStream(int columnIndex, Reader x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateCharacterStream");
  }

  @Override
  public void updateAsciiStream(String columnLabel, InputStream x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateAsciiStream");
  }

  @Override
  public void updateBinaryStream(String columnLabel, InputStream x) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBinaryStream");
  }

  @Override
  public void updateCharacterStream(String columnLabel, Reader reader) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateCharacterStream");
  }

  @Override
  public void updateBlob(int columnIndex, InputStream inputStream) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBlob");
  }

  @Override
  public void updateBlob(String columnLabel, InputStream inputStream) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateBlob");
  }

  @Override
  public void updateClob(int columnIndex, Reader reader) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateClob");
  }

  @Override
  public void updateClob(String columnLabel, Reader reader) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateClob");
  }

  @Override
  public void updateNClob(int columnIndex, Reader reader) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNClob");
  }

  @Override
  public void updateNClob(String columnLabel, Reader reader) throws SQLException {
    checkIfClosed();
    throw new DatabricksSQLFeatureNotSupportedException(
        "Databricks JDBC has ResultSet as CONCUR_READ_ONLY. Doesn't support update function : updateNClob");
  }

  @Override
  public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
    if (!strictGetObjectConversion) {
      return getObjectWithoutTypeCheck(columnIndex, type);
    }
    // JDBC: return an instance of type or throw. The default path instead returns a String for
    // classes the converters do not handle (e.g. UUID), and a Timestamp for Calendar.
    checkIfClosed();
    if (type == null) {
      throw unsupportedGetObjectConversion("getObject(int, Class) requires a non-null type");
    }
    Object value = getObjectWithoutTypeCheck(columnIndex, type);
    if (value != null && !Primitives.wrap(type).isInstance(value)) {
      throw unsupportedGetObjectConversion(
          String.format(
              "Cannot convert a %s column to %s",
              resultSetMetaData.getColumnTypeName(columnIndex), type.getName()));
    }
    return (T) value;
  }

  private static DatabricksSQLException unsupportedGetObjectConversion(String message) {
    return new DatabricksSQLException(
        message,
        DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(),
        DatabricksDriverErrorCode.UNSUPPORTED_OPERATION);
  }

  private <T> T getObjectWithoutTypeCheck(int columnIndex, Class<T> type) throws SQLException {
    checkIfClosed();
    if (type == LocalTime.class) {
      checkColumnIndex(columnIndex);
      if (columnIndex > resultSetMetaData.getColumnCount()) {
        throw new DatabricksSQLException(
            "Column index out of bounds: " + (columnIndex - 1),
            DatabricksDriverErrorCode.INVALID_STATE,
            silenceNonTerminalExceptions);
      }
    }
    if (JavaTimeConverter.isJavaTimeType(type)
        || (type == LocalTime.class
            && resultSetMetaData.getColumnType(columnIndex) == Types.TIME)) {
      return type.cast(getJavaTimeObject(columnIndex, type));
    }
    Object obj = getObjectForConversion(columnIndex);
    if (obj == null) {
      return null;
    }
    int columnSqlType = resultSetMetaData.getColumnType(columnIndex);
    if (isIntegralType(type)) {
      // Match getLong()/getInt(): epoch days and milliseconds come from the exact value.
      obj = getExactTemporalValue(columnIndex, columnSqlType, obj);
    }
    try {
      return (T)
          ConverterHelper.convertSqlTypeToSpecificJavaType(
              type, columnSqlType, resultSetMetaData.getColumnTypeName(columnIndex), obj);
    } catch (Exception e) {
      if (columnSqlType == Types.TIME
          && e instanceof DatabricksSQLException
          && ((DatabricksSQLException) e).getErrorCode()
              == DatabricksDriverErrorCode.RESULT_SET_ERROR.getCode()) {
        throw (DatabricksSQLException) e;
      }
      String errorMessage =
          String.format(
              "Exception occurred while converting object into corresponding return object type using getObject(int columnIndex, Class<T> type). ErrorMessage: %s",
              e.getMessage());
      LOGGER.error(errorMessage);
      throw new DatabricksSQLException(errorMessage, e, DatabricksDriverErrorCode.INVALID_STATE);
    }
  }

  @Override
  public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
    return getObject(getColumnNameIndex(columnLabel), type);
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    LOGGER.debug("public <T> T unwrap(Class<T> iface)");
    if (iface.isInstance(this)) {
      return (T) this;
    }
    throw new DatabricksValidationException(
        String.format(
            "Class {%s} cannot be wrapped from {%s}", this.getClass().getName(), iface.getName()));
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    LOGGER.debug("public boolean isWrapperFor(Class<?> iface)");
    return iface.isInstance(this);
  }

  @Override
  public String getStatementId() {
    return statementId.toPublicString();
  }

  @Override
  public StatementStatus getStatementStatus() {
    return executionStatus.getSdkStatus();
  }

  @Override
  public IExecutionStatus getExecutionStatus() {
    return executionStatus;
  }

  @Override
  public long getUpdateCount() throws SQLException {
    checkIfClosed();
    if (updateCount != null) {
      return updateCount;
    }
    if (this.statementType == StatementType.METADATA || this.statementType == StatementType.QUERY) {
      updateCount = 0L;
    } else if (hasUpdateCount()) {
      long rowsUpdated = 0;
      countingUpdateRows = true;
      try {
        while (next()) {
          rowsUpdated += this.getLong(AFFECTED_ROWS_COUNT);
        }
      } finally {
        countingUpdateRows = false;
      }
      updateCount = rowsUpdated;
    } else {
      updateCount = 0L;
    }
    return updateCount;
  }

  long[] getBatchUpdateCounts(int expectedCount) throws SQLException {
    checkIfClosed();
    if (resultSetMetaData.getColumnNameIndex(AFFECTED_ROWS_COUNT) < 1) {
      throw new DatabricksSQLException(
          "Native batch result is missing column " + AFFECTED_ROWS_COUNT,
          DatabricksDriverErrorCode.RESULT_SET_ERROR);
    }

    long[] counts = new long[expectedCount];
    int index = 0;
    boolean hasRepeatCount = resultSetMetaData.getColumnNameIndex(REPEAT_COUNT) > 0;
    countingUpdateRows = true;
    try {
      while (next()) {
        long repeatCount = hasRepeatCount ? getLong(REPEAT_COUNT) : 1;
        if (repeatCount < 1 || repeatCount > expectedCount - index) {
          throw new DatabricksSQLException(
              "Native batch returned an invalid repeat count: " + repeatCount,
              DatabricksDriverErrorCode.RESULT_SET_ERROR);
        }
        long affectedRows = getLong(AFFECTED_ROWS_COUNT);
        for (long repeated = 0; repeated < repeatCount; repeated++) {
          counts[index++] = affectedRows;
        }
      }
    } finally {
      countingUpdateRows = false;
    }

    if (index != expectedCount) {
      throw new DatabricksSQLException(
          String.format(
              "Native batch returned %d update counts for %d parameter sets", index, expectedCount),
          DatabricksDriverErrorCode.RESULT_SET_ERROR);
    }
    return counts;
  }

  @Override
  public boolean hasUpdateCount() throws SQLException {
    checkIfClosed();
    if (this.statementType == StatementType.UPDATE) {
      return true;
    }
    boolean hasAffectedRowsColumn =
        this.resultSetMetaData.getColumnNameIndex(AFFECTED_ROWS_COUNT) > -1;
    if (executionResult instanceof ArrowResult
        && (usesBoundedResultContract || !resultSetMetaData.hasKnownTotalRows())) {
      return hasAffectedRowsColumn;
    }
    return hasAffectedRowsColumn && this.resultSetMetaData.getTotalRows() == 1;
  }

  @Override
  public InputStreamEntity getVolumeOperationInputStream() throws SQLException {
    checkIfClosed();
    if (executionResult instanceof VolumeOperationResult) {
      return ((VolumeOperationResult) executionResult).getVolumeOperationInputStream();
    }
    throw new DatabricksValidationException("Invalid volume operation");
  }

  @Override
  public void setSilenceNonTerminalExceptions() {
    silenceNonTerminalExceptions = true;
  }

  @Override
  public void unsetSilenceNonTerminalExceptions() {
    silenceNonTerminalExceptions = false;
  }

  private void addWarningAndLog(String warningMessage) {
    LOGGER.warn(warningMessage);
    warnings = WarningUtil.addWarning(warnings, warningMessage);
  }

  private Object getObjectInternal(int columnIndex) throws SQLException {
    checkColumnIndex(columnIndex);
    Object object = executionResult.getObject(columnIndex - 1);
    this.wasNull = object == null;
    return object;
  }

  /**
   * Returns the value of a DATE or TIMESTAMP column as a {@code java.time} type, or of a TIME
   * column as a {@link LocalTime}. The value is built from the source value instead of from {@code
   * java.sql.Date}/{@code java.sql.Timestamp}, so BC and pre-1582 values are exact for Arrow
   * results. Unsupported combinations, such as an {@link Instant} from a TIMESTAMP_NTZ column,
   * throw an {@code UNSUPPORTED_OPERATION} error.
   */
  private Object getJavaTimeObject(int columnIndex, Class<?> type) throws SQLException {
    Object object = getTemporalObjectInternal(columnIndex);
    if (object == null) {
      return null;
    }
    return JavaTimeConverter.convert(
        type,
        resultSetMetaData.getColumnType(columnIndex),
        getTemporalTypeName(columnIndex),
        ComplexDataTypeParser.inTimestampZone(object, timestampZone));
  }

  private Object getTemporalObjectInternal(int columnIndex) throws SQLException {
    checkColumnIndex(columnIndex);
    Object object = executionResult.getTemporalObject(columnIndex - 1);
    this.wasNull = object == null;
    return object;
  }

  /**
   * Returns the {@code java.time} class that {@code map} assigns to the column's type name, matched
   * case-insensitively as for nested values, for DATE, TIME (LocalTime only), TIMESTAMP and string
   * columns. A TIMESTAMP_NTZ column reported as TIMESTAMP ({@code EnableTimestampNtzTypeName=0})
   * also matches the key {@code TIMESTAMP_NTZ}. Returns null otherwise, including for an invalid
   * column index (which the caller reports), so other columns keep the overload's null-with-warning
   * behavior.
   */
  private Class<?> getMappedJavaTimeType(int columnIndex, Map<String, Class<?>> map)
      throws SQLException {
    if (map == null
        || columnIndex <= 0
        || columnIndex > resultSetMetaData.getColumnCount()
        || !JavaTimeConverter.isSupportedColumnType(resultSetMetaData.getColumnType(columnIndex))) {
      return null;
    }
    Class<?> mapped =
        JavaTimeConverter.findJavaTimeMapping(
            map, resultSetMetaData.getColumnTypeName(columnIndex));
    if (mapped == null && resultSetMetaData.isTimestampNtz(columnIndex)) {
      mapped = JavaTimeConverter.findJavaTimeMapping(map, TIMESTAMP_NTZ);
    }
    return mapped;
  }

  private static boolean isIntegralType(Class<?> type) {
    return type == Long.class
        || type == long.class
        || type == Integer.class
        || type == int.class
        || type == Short.class
        || type == short.class
        || type == BigInteger.class;
  }

  private void checkColumnIndex(int columnIndex) throws DatabricksSQLException {
    if (columnIndex <= 0) {
      throw new DatabricksSQLException(
          "Invalid column index",
          DatabricksDriverErrorCode.INVALID_STATE,
          silenceNonTerminalExceptions);
    }
  }

  private int getColumnNameIndex(String columnName) {
    return this.resultSetMetaData.getColumnNameIndex(columnName);
  }

  private void checkIfClosed() throws SQLException {
    if (this.isClosed) {
      throw new DatabricksSQLException(
          "Operation not allowed - ResultSet is closed",
          DatabricksDriverErrorCode.RESULT_SET_CLOSED);
    }
  }

  private Object getObjectForConversion(int columnIndex) throws SQLException {
    Object value = getObjectInternal(columnIndex);
    if (value != null
        && resultSetType == ResultSetType.UNASSIGNED
        && resultSetMetaData.getColumnType(columnIndex) == Types.TIME) {
      return getTemporalObjectInternal(columnIndex);
    }
    return value;
  }

  @FunctionalInterface
  private interface ConverterFunction<T> {
    T apply(ObjectConverter converter, Object obj) throws SQLException;
  }

  private <T> T getConvertedObject(
      int columnIndex, ConverterFunction<T> convertMethod, Supplier<T> defaultValue)
      throws SQLException {
    return getConvertedObject(columnIndex, convertMethod, defaultValue, false);
  }

  /**
   * Converts the value at columnIndex with convertMethod. When {@code exactTemporal} is true, DATE
   * and TIMESTAMP values are read with {@link IExecutionResult#getTemporalObject} instead of as
   * {@code java.sql.Date}/{@code java.sql.Timestamp}, so numeric conversions (epoch days and
   * milliseconds) are exact for BC and pre-1582 values.
   */
  private <T> T getConvertedObject(
      int columnIndex,
      ConverterFunction<T> convertMethod,
      Supplier<T> defaultValue,
      boolean exactTemporal)
      throws SQLException {
    checkIfClosed();
    Object obj = getObjectForConversion(columnIndex);
    if (obj == null) {
      return defaultValue.get();
    }
    if (exactTemporal) {
      obj = getExactTemporalValue(columnIndex, resultSetMetaData.getColumnType(columnIndex), obj);
    }

    return convertMethod.apply(resultSetMetaData.getColumnConverter(columnIndex), obj);
  }

  /**
   * Returns the value to use for epoch days and milliseconds. A {@code java.sql.Date} or {@code
   * java.sql.Timestamp} is exact after the 1582 Gregorian cutover and is returned as is; before it,
   * the exact value from {@link IExecutionResult#getTemporalObject} is returned instead.
   */
  private Object getExactTemporalValue(int columnIndex, int columnSqlType, Object legacyValue)
      throws SQLException {
    if ((columnSqlType != Types.DATE && columnSqlType != Types.TIMESTAMP)
        || !(legacyValue instanceof java.util.Date)
        || !JavaTimeConverter.mayBeCalendarShifted((java.util.Date) legacyValue)) {
      return legacyValue;
    }
    Object exact = executionResult.getTemporalObject(columnIndex - 1);
    if (exact instanceof OffsetDateTime
        && legacyValue instanceof Timestamp
        && ((Timestamp) legacyValue).toInstant().equals(((OffsetDateTime) exact).toInstant())) {
      // The java.sql value already holds the exact instant, e.g. text ending in 'Z', which
      // java.sql reads as an instant; keep it so the meaning stays the same.
      return legacyValue;
    }
    return exact != null ? exact : legacyValue;
  }

  /**
   * Returns the column type name for {@link JavaTimeConverter}: TIMESTAMP_NTZ for TIMESTAMP_NTZ
   * columns even when the metadata reports them as TIMESTAMP (EnableTimestampNtzTypeName=0).
   */
  private String getTemporalTypeName(int columnIndex) throws SQLException {
    return resultSetMetaData.isTimestampNtz(columnIndex)
        ? TIMESTAMP_NTZ
        : resultSetMetaData.getColumnTypeName(columnIndex);
  }

  private BigDecimal applyScaleToBigDecimal(BigDecimal bigDecimal, int columnIndex, int scale)
      throws SQLException {
    if (bigDecimal == null) {
      return null;
    }
    // Double/Float columns do not have scale defined, hence, return them at full scale
    if (resultSetMetaData.getColumnType(columnIndex) == Types.DOUBLE
        || resultSetMetaData.getColumnType(columnIndex) == Types.FLOAT) {
      return bigDecimal;
    }
    return bigDecimal.setScale(scale, RoundingMode.HALF_UP);
  }

  @VisibleForTesting
  public Optional<ChunkProvider> getChunkProvider() {
    if (executionResult instanceof ArrowResult) {
      return Optional.ofNullable(((ArrowResult) executionResult).getChunkProvider());
    }
    return Optional.empty();
  }

  @Override
  public String toString() {
    return (new ToStringer(DatabricksResultSet.class))
        .add("statementStatus", this.executionStatus)
        .add("statementId", StatementId.loggableStatementId(this.statementId))
        .add("statementType", this.statementType)
        .add("updateCount", this.updateCount)
        .add("isClosed", this.isClosed)
        .add("wasNull", this.wasNull)
        .add("resultSetType", this.resultSetType)
        .toString();
  }
}
