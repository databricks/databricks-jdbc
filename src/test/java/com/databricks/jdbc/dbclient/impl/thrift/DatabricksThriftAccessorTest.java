package com.databricks.jdbc.dbclient.impl.thrift;

import static com.databricks.jdbc.common.DatabricksJdbcConstants.QUERY_EXECUTION_TIMEOUT_SQLSTATE;
import static com.databricks.jdbc.common.EnvironmentVariables.DEFAULT_BYTE_LIMIT;
import static com.databricks.jdbc.common.EnvironmentVariables.DEFAULT_ROW_LIMIT_PER_BLOCK;
import static com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode.EXECUTE_STATEMENT_FAILED;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.DatabricksResultSet;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.DatabricksClientConfiguratorManager;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.dbclient.impl.common.ClientConfigurator;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksHttpException;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksTimeoutException;
import com.databricks.jdbc.exception.DatabricksValidationException;
import com.databricks.jdbc.log.LogCapture;
import com.databricks.jdbc.model.client.thrift.generated.*;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.service.sql.StatementState;
import java.io.InterruptedIOException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.thrift.TBase;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class DatabricksThriftAccessorTest {

  @Mock TCLIService.Client thriftClient;
  @Mock IDatabricksSession session;
  @Mock IDatabricksConnectionContext connectionContext;
  @Mock IDatabricksStatementInternal parentStatement;
  private static DatabricksThriftAccessor accessor;
  private static final String TEST_STMT_ID =
      "01efc77c-7c8b-1a8e-9ecb-a9a6e6aa050a|338d529d-8272-46eb-8482-cb419466839d";
  private static final short STATUS_FIELD_ID =
      TExecuteStatementResp._Fields.STATUS.getThriftFieldId();
  private static final short OPERATION_HANDLE_FIELD_ID =
      TExecuteStatementResp._Fields.OPERATION_HANDLE.getThriftFieldId();
  private static final short DIRECT_RESULTS_FIELD_ID =
      TExecuteStatementResp._Fields.DIRECT_RESULTS.getThriftFieldId();
  private static final THandleIdentifier handleIdentifier =
      StatementId.deserialize(TEST_STMT_ID).toOperationIdentifier();
  private static final TOperationHandle tOperationHandle =
      new TOperationHandle().setOperationId(handleIdentifier).setHasResultSet(false);
  private static final TRowSet rowSet = new TRowSet().setResultLinks(new ArrayList<>(2));
  private static final TFetchResultsResp fetchResultsResponse =
      new TFetchResultsResp()
          .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
          .setResultSetMetadata(
              new TGetResultSetMetadataResp().setResultFormat(TSparkRowSetType.COLUMN_BASED_SET))
          .setResults(rowSet);
  private static final TSparkDirectResults directResults =
      new TSparkDirectResults()
          .setResultSet(fetchResultsResponse)
          .setResultSetMetadata(
              new TGetResultSetMetadataResp()
                  .setResultFormat(TSparkRowSetType.COLUMN_BASED_SET)
                  .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS)))
          .setOperationStatus(
              new TGetOperationStatusResp()
                  .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
                  .setOperationState(TOperationState.FINISHED_STATE));
  private static final TGetOperationStatusReq operationStatusReq =
      new TGetOperationStatusReq().setOperationHandle(tOperationHandle).setGetProgressUpdate(false);
  private static final TGetOperationStatusResp operationStatusFinishedResp =
      new TGetOperationStatusResp()
          .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
          .setOperationState(TOperationState.FINISHED_STATE);
  private static final TGetOperationStatusResp operationStatusRunningResp =
      new TGetOperationStatusResp()
          .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
          .setOperationState(TOperationState.RUNNING_STATE);

  private MockedStatic<DatabricksClientConfiguratorManager> configuratorManagerStatic;
  private DatabricksClientConfiguratorManager configuratorManager;

  @BeforeEach
  void initConfiguratorManager() throws DatabricksParsingException, DatabricksValidationException {
    configuratorManagerStatic = mockStatic(DatabricksClientConfiguratorManager.class);
    configuratorManager = mock(DatabricksClientConfiguratorManager.class);
    configuratorManagerStatic
        .when(DatabricksClientConfiguratorManager::getInstance)
        .thenReturn(configuratorManager);
    ClientConfigurator mockConfigurator = mock(ClientConfigurator.class);
    lenient().when(mockConfigurator.getDatabricksConfig()).thenReturn(new DatabricksConfig());
    lenient()
        .when(configuratorManager.getConfigurator(any(IDatabricksConnectionContext.class)))
        .thenReturn(mockConfigurator);
    // Provide common defaults used in constructor and various tests
    lenient()
        .when(connectionContext.getRowsFetchedPerBlock())
        .thenReturn(DEFAULT_ROW_LIMIT_PER_BLOCK);
    lenient().when(connectionContext.getAsyncExecPollInterval()).thenReturn(1000);
    lenient().when(connectionContext.getEndpointURL()).thenReturn("http://localhost");
  }

  @AfterEach
  void cleanupConfiguratorManager() {
    if (configuratorManagerStatic != null) {
      configuratorManagerStatic.close();
    }
  }

  void setup(Boolean directResultsEnabled)
      throws DatabricksParsingException, DatabricksValidationException {
    lenient().when(connectionContext.getDirectResultMode()).thenReturn(directResultsEnabled);
    lenient()
        .when(connectionContext.getRowsFetchedPerBlock())
        .thenReturn(DEFAULT_ROW_LIMIT_PER_BLOCK);
    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();
  }

  @Test
  void testOpenSession() throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TOpenSessionReq request = new TOpenSessionReq();
    TOpenSessionResp response = new TOpenSessionResp();
    when(thriftClient.OpenSession(request)).thenReturn(response);
    assertEquals(accessor.getThriftResponse(request), response);
  }

  @Test
  void testCloseSession() throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TCloseSessionReq request = new TCloseSessionReq();
    TCloseSessionResp response = new TCloseSessionResp();
    when(thriftClient.CloseSession(request)).thenReturn(response);
    assertEquals(accessor.getThriftResponse(request), response);
  }

  @Test
  void testExecute() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.FetchResults(getFetchResultsRequest(true))).thenReturn(fetchResultsResponse);
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet =
        accessor.execute(request, parentStatement, session, StatementType.SQL);
    assertEquals(resultSet.getStatementStatus().getState(), StatementState.SUCCEEDED);
  }

  @Test
  void testExecuteAsync() throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet =
        accessor.executeAsync(request, parentStatement, session, StatementType.SQL);
    assertEquals(resultSet.getStatementStatus().getState(), StatementState.RUNNING);
  }

  @Test
  void testExecuteAsync_error()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);

    TExecuteStatementReq request = new TExecuteStatementReq();
    when(thriftClient.ExecuteStatement(request)).thenThrow(new TException("failed"));
    assertThrows(
        DatabricksHttpException.class,
        () -> accessor.executeAsync(request, null, session, StatementType.SQL));
  }

  @Test
  void testExecuteAsync_SQLState()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);

    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.ERROR_STATUS).setSqlState("42601"));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.executeAsync(request, null, session, StatementType.SQL));
    assertEquals("42601", exception.getSQLState());
  }

  @Test
  void testExecuteAsyncErrorStatusDiagnosticsExcludeHandles() throws Exception {
    setup(true);
    TSessionHandle sessionHandle = spy(new TSessionHandle(handleIdentifier.deepCopy()));
    TOperationHandle operationHandle = spy(tOperationHandle.deepCopy());
    lenient()
        .doThrow(new AssertionError("Session handle must not be dumped"))
        .when(sessionHandle)
        .toString();
    lenient()
        .doThrow(new AssertionError("Operation handle must not be dumped"))
        .when(operationHandle)
        .toString();
    TExecuteStatementReq request = new TExecuteStatementReq().setSessionHandle(sessionHandle);
    TExecuteStatementResp response =
        new TExecuteStatementResp()
            .setOperationHandle(operationHandle)
            .setStatus(
                new TStatus(TStatusCode.ERROR_STATUS)
                    .setSqlState("42601")
                    .setErrorMessage("invalid SQL"));
    when(thriftClient.ExecuteStatement(request)).thenReturn(response);

    try (LogCapture logs = new LogCapture()) {
      DatabricksHttpException error =
          assertThrows(
              DatabricksHttpException.class,
              () -> accessor.executeAsync(request, parentStatement, session, StatementType.SQL));
      assertTrue(error.getMessage().contains("Request {TExecuteStatementReq}"));
      assertTrue(error.getMessage().contains("invalid SQL"));
      assertFalse(error.getMessage().contains("secret:"));
      assertTrue(logs.getOutput().contains("invalid SQL"));
      assertFalse(logs.getOutput().contains("secret:"));
      assertEquals("42601", error.getSQLState());
      assertEquals(0, error.getErrorCode());
    }
  }

  @Test
  void testExecuteThrowsThriftError()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    when(thriftClient.ExecuteStatement(request)).thenThrow(TException.class);
    assertThrows(
        DatabricksHttpException.class,
        () -> accessor.execute(request, null, session, StatementType.SQL));
  }

  @Test
  void testExecuteWithParentStatement()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet =
        accessor.execute(request, parentStatement, session, StatementType.SQL);
    assertEquals(resultSet.getStatementStatus().getState(), StatementState.SUCCEEDED);
  }

  @Test
  void testExecuteWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet = accessor.execute(request, null, session, StatementType.SQL);
    assertEquals(resultSet.getStatementStatus().getState(), StatementState.SUCCEEDED);
  }

  @Test
  void testExecuteWithoutDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    lenient().when(connectionContext.getDirectResultMode()).thenReturn(false);
    lenient()
        .when(connectionContext.getRowsFetchedPerBlock())
        .thenReturn(DEFAULT_ROW_LIMIT_PER_BLOCK);
    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet = accessor.execute(request, null, session, StatementType.SQL);
    assertEquals(resultSet.getStatementStatus().getState(), StatementState.SUCCEEDED);
  }

  @Test
  void testExecute_throwsException()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    when(connectionContext.getDirectResultMode()).thenReturn(false);
    when(connectionContext.getRowsFetchedPerBlock()).thenReturn(DEFAULT_ROW_LIMIT_PER_BLOCK);
    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(new TOperationHandle())
            .setStatus(
                new TStatus()
                    .setStatusCode(TStatusCode.ERROR_STATUS)
                    .setErrorMessage("Test Error Message"));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    DatabricksSQLException e =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, null, session, StatementType.SQL));
    assert (e.getMessage().contains("Test Error Message"));
  }

  @Test
  void testExecuteThrowsSQLExceptionWithSqlState()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(
                new TStatus()
                    .setStatusCode(TStatusCode.ERROR_STATUS) // Simulate an error
                    .setErrorMessage("Error executing statement")
                    .setSqlState("42000")); // Example SQL state

    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, null, session, StatementType.SQL));

    assertEquals("Error executing statement", exception.getMessage());
    assertEquals("42000", exception.getSQLState());
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), exception.getErrorCode());
  }

  @Test
  void testCancelOperation() throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TCancelOperationReq request =
        new TCancelOperationReq()
            .setOperationHandle(
                new TOperationHandle()
                    .setOperationId(handleIdentifier)
                    .setOperationType(TOperationType.UNKNOWN));
    TCancelOperationResp response =
        new TCancelOperationResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.CancelOperation(request)).thenReturn(response);
    assertEquals(accessor.cancelOperation(request), response);
  }

  @Test
  void testCloseOperation() throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TCloseOperationReq request =
        new TCloseOperationReq()
            .setOperationHandle(
                new TOperationHandle()
                    .setOperationId(handleIdentifier)
                    .setOperationType(TOperationType.UNKNOWN));
    TCloseOperationResp response =
        new TCloseOperationResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.CloseOperation(request)).thenReturn(response);
    assertEquals(accessor.closeOperation(request), response);
  }

  @Test
  void testCancelOperation_error()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);

    TCancelOperationReq request =
        new TCancelOperationReq()
            .setOperationHandle(
                new TOperationHandle()
                    .setOperationId(handleIdentifier)
                    .setOperationType(TOperationType.UNKNOWN));
    when(thriftClient.CancelOperation(request)).thenThrow(new TException("failed"));
    assertThrows(DatabricksHttpException.class, () -> accessor.cancelOperation(request));
  }

  @Test
  void testCloseOperation_error()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);

    TCloseOperationReq request =
        new TCloseOperationReq()
            .setOperationHandle(
                new TOperationHandle()
                    .setOperationId(handleIdentifier)
                    .setOperationType(TOperationType.UNKNOWN));
    when(thriftClient.CloseOperation(request)).thenThrow(new TException("failed"));
    assertThrows(DatabricksHttpException.class, () -> accessor.closeOperation(request));
  }

  @Test
  void testIncludeResultSetMetadataNotSetForOldProtocol() throws TException, SQLException {
    TOperationHandle operationHandle =
        new TOperationHandle()
            .setOperationId(handleIdentifier)
            .setHasResultSet(false)
            .setOperationType(TOperationType.UNKNOWN);
    DatabricksThriftAccessor accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();
    accessor.setServerProtocolVersion(TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V4);
    TFetchResultsReq expectedReq = getFetchResultsRequest(false);
    expectedReq.setOperationHandle(operationHandle);

    when(thriftClient.FetchResults(expectedReq))
        .thenReturn(fetchResultsResponse); // request has no includeResultSetMetadata
    when(parentStatement.getStatementId()).thenReturn(StatementId.deserialize(TEST_STMT_ID));
    accessor.getMoreResults(parentStatement);

    accessor.setServerProtocolVersion(TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V9);
    expectedReq = getFetchResultsRequest(true);
    expectedReq.setOperationHandle(operationHandle);
    when(thriftClient.FetchResults(expectedReq))
        .thenReturn(fetchResultsResponse); // request has includeResultSetMetadata
    accessor.getMoreResults(parentStatement);
  }

  @Test
  void testGetStatementResult_success() throws Exception {
    when(connectionContext.getDirectResultMode()).thenReturn(false);
    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    TFetchResultsReq fetchReq =
        new TFetchResultsReq()
            .setOperationHandle(tOperationHandle)
            .setFetchType((short) 0) // 0 represents Query output. 1 represents Log
            .setMaxRows(-1)
            .setIncludeResultSetMetadata(true)
            .setMaxBytes(DEFAULT_BYTE_LIMIT);
    when(thriftClient.FetchResults(fetchReq)).thenReturn(fetchResultsResponse);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet = accessor.getStatementResult(tOperationHandle, null, session);
    assertEquals(StatementState.SUCCEEDED, resultSet.getStatementStatus().getState());
    assertNotNull(resultSet.getMetaData());
  }

  @Test
  void testGetStatementResult_pending() throws Exception {
    when(connectionContext.getDirectResultMode()).thenReturn(false);
    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();
    TGetOperationStatusResp resp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.STILL_EXECUTING_STATUS))
            .setOperationState(TOperationState.RUNNING_STATE);
    when(thriftClient.GetOperationStatus(operationStatusReq)).thenReturn(resp);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet = accessor.getStatementResult(tOperationHandle, null, session);
    assertEquals(StatementState.RUNNING, resultSet.getStatementStatus().getState());
    assertNull(resultSet.getMetaData());
  }

  @Test
  void testGetStatementResultTransportErrorExcludesHandle() throws Exception {
    setup(false);
    TOperationHandle handle = spy(tOperationHandle.deepCopy());
    lenient()
        .doThrow(new AssertionError("Operation handle must not be dumped"))
        .when(handle)
        .toString();
    TException failure = new TException("RPC failed");
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class))).thenThrow(failure);

    try (LogCapture logs = new LogCapture()) {
      DatabricksHttpException error =
          assertThrows(
              DatabricksHttpException.class,
              () -> accessor.getStatementResult(handle, parentStatement, session));
      assertEquals(
          String.format(
              "Error while receiving response from Thrift server. StatementId {%s}, Error {RPC failed}",
              StatementId.loggableStatementId(handle)),
          error.getMessage());
      assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), error.getSQLState());
      assertEquals(0, error.getErrorCode());
      assertSame(failure, error.getCause());
      assertTrue(logs.getOutput().contains(StatementId.loggableStatementId(handle)));
      assertFalse(logs.getOutput().contains("secret:"));
      assertFalse(logs.getOutput().contains(TEST_STMT_ID.split("\\|")[1]));
    }
  }

  @Test
  void testGetStatementResult_cancelled_throwsWithHY008() throws Exception {
    when(connectionContext.getDirectResultMode()).thenReturn(false);
    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();

    // Server returns CANCELED_STATE with OK_STATUS and null errorMessage
    TGetOperationStatusResp cancelledResp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setOperationState(TOperationState.CANCELED_STATE);
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenReturn(cancelledResp);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.getStatementResult(tOperationHandle, null, session));

    assertEquals("HY008", exception.getSQLState());
    assertTrue(exception.getMessage().contains("was cancelled"));
    assertEquals(1008, exception.getErrorCode()); // EXECUTE_STATEMENT_CANCELLED stable code
  }

  @Test
  void testPollingPath_cancelledDuringExecution_throwsWithHY008() throws Exception {
    setup(false);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp executeResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(executeResp);

    // First poll returns RUNNING, second returns CANCELED (simulates cancel during execution)
    TGetOperationStatusResp runningResp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.STILL_EXECUTING_STATUS))
            .setOperationState(TOperationState.RUNNING_STATE);
    TGetOperationStatusResp cancelledResp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setOperationState(TOperationState.CANCELED_STATE);
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(runningResp)
        .thenReturn(cancelledResp);

    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, parentStatement, session, StatementType.SQL));

    assertEquals("HY008", exception.getSQLState());
    assertTrue(exception.getMessage().contains("was cancelled"));
    assertEquals(1008, exception.getErrorCode()); // EXECUTE_STATEMENT_CANCELLED stable code
  }

  @Test
  void testPollingPath_errorStatusWithNullMessage_includesErrorCode() throws Exception {
    setup(false);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp executeResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(executeResp);

    // Server returns ERROR_STATUS with null errorMessage but populated errorCode
    TStatus errorStatus = new TStatus().setStatusCode(TStatusCode.ERROR_STATUS).setErrorCode(502);
    TGetOperationStatusResp errorResp =
        new TGetOperationStatusResp()
            .setStatus(errorStatus)
            .setOperationState(TOperationState.RUNNING_STATE);
    when(thriftClient.GetOperationStatus(operationStatusReq)).thenReturn(errorResp);

    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, parentStatement, session, StatementType.SQL));

    // Verify the enriched message includes errorCode instead of "error: [null]"
    assertTrue(exception.getMessage().contains("errorCode=502"));
    assertFalse(exception.getMessage().contains("error: [null]"));
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), exception.getErrorCode());
  }

  @Test
  void testListPrimaryKeys() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TGetPrimaryKeysReq request = new TGetPrimaryKeysReq();
    TGetPrimaryKeysResp tGetPrimaryKeysResp =
        new TGetPrimaryKeysResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetPrimaryKeys(request)).thenReturn(tGetPrimaryKeysResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListPrimaryKeysWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetPrimaryKeysReq request = new TGetPrimaryKeysReq();
    TGetPrimaryKeysResp tGetPrimaryKeysResp =
        new TGetPrimaryKeysResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetPrimaryKeys(request)).thenReturn(tGetPrimaryKeysResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListFunctions() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TGetFunctionsReq request = new TGetFunctionsReq();
    TGetFunctionsResp tGetFunctionsResp =
        new TGetFunctionsResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetFunctions(request)).thenReturn(tGetFunctionsResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListFunctionsWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetFunctionsReq request = new TGetFunctionsReq();
    TGetFunctionsResp tGetFunctionsResp =
        new TGetFunctionsResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetFunctions(request)).thenReturn(tGetFunctionsResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListSchemas() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TGetSchemasReq request = new TGetSchemasReq();
    TGetSchemasResp tGetSchemasResp =
        new TGetSchemasResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetSchemas(request)).thenReturn(tGetSchemasResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListSchemasWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetSchemasReq request = new TGetSchemasReq();
    TGetSchemasResp tGetSchemasResp =
        new TGetSchemasResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetSchemas(request)).thenReturn(tGetSchemasResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListColumns() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TGetColumnsReq request = new TGetColumnsReq();
    TGetColumnsResp tGetColumnsResp =
        new TGetColumnsResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetColumns(request)).thenReturn(tGetColumnsResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListColumnsWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetColumnsReq request = new TGetColumnsReq();
    TGetColumnsResp tGetColumnsResp =
        new TGetColumnsResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetColumns(request)).thenReturn(tGetColumnsResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListCatalogs() throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetCatalogsReq request = new TGetCatalogsReq();
    TGetCatalogsResp tGetCatalogsResp =
        new TGetCatalogsResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetCatalogs(request)).thenReturn(tGetCatalogsResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListCatalogsWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetCatalogsReq request = new TGetCatalogsReq();
    TGetCatalogsResp tGetCatalogsResp =
        new TGetCatalogsResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetCatalogs(request)).thenReturn(tGetCatalogsResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListTables() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TGetTablesReq request = new TGetTablesReq();
    TGetTablesResp tGetTablesResp =
        new TGetTablesResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetTables(request)).thenReturn(tGetTablesResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListTablesWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetTablesReq request = new TGetTablesReq();
    TGetTablesResp tGetTablesResp =
        new TGetTablesResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetTables(request)).thenReturn(tGetTablesResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListTableTypes() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TGetTableTypesReq request = new TGetTableTypesReq();
    TGetTableTypesResp tGetTableTypesResp =
        new TGetTableTypesResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetTableTypes(request)).thenReturn(tGetTableTypesResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testListTableTypesWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetTableTypesReq request = new TGetTableTypesReq();
    TGetTableTypesResp tGetTableTypesResp =
        new TGetTableTypesResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetTableTypes(request)).thenReturn(tGetTableTypesResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testTypeInfo() throws TException, SQLException, DatabricksValidationException {
    setup(false);
    TGetTypeInfoReq request = new TGetTypeInfoReq();
    TGetTypeInfoResp tGetTypeInfoResp =
        new TGetTypeInfoResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);
    when(thriftClient.GetTypeInfo(request)).thenReturn(tGetTypeInfoResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testTypeInfoWithDirectResults()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TGetTypeInfoReq request = new TGetTypeInfoReq();
    TGetTypeInfoResp tGetTypeInfoResp =
        new TGetTypeInfoResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(directResults);
    when(thriftClient.GetTypeInfo(request)).thenReturn(tGetTypeInfoResp);
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    assertEquals(actualResponse, fetchResultsResponse);
  }

  @Test
  void testAccessorWhenFetchResultsThrowsError()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(false);

    TGetTablesReq request = new TGetTablesReq();
    TGetTablesResp tGetTablesResp =
        new TGetTablesResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.GetTables(request)).thenReturn(tGetTablesResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenThrow(new TException());
    assertThrows(DatabricksSQLException.class, () -> accessor.getThriftResponse(request));
  }

  @Test
  void testAccessorDuringThriftError()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);

    TGetTablesReq request = new TGetTablesReq();
    when(thriftClient.GetTables(request)).thenThrow(new TException());
    assertThrows(DatabricksSQLException.class, () -> accessor.getThriftResponse(request));
  }

  @Test
  void testAccessorDuringHTTPError()
      throws TException, DatabricksParsingException, DatabricksValidationException {
    setup(true);

    TGetTablesReq request = new TGetTablesReq();
    TGetTablesResp tGetTablesResp =
        new TGetTablesResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.ERROR_STATUS).setSqlState("08000"));
    when(thriftClient.GetTables(request)).thenReturn(tGetTablesResp);
    DatabricksSQLException sqlException =
        assertThrows(DatabricksSQLException.class, () -> accessor.getThriftResponse(request));
    assertEquals("08000", sqlException.getSQLState());
  }

  @Test
  void testExecute_setsStatementIdEvenIfStatusRequestFails()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();

    // Prepare successful execute statement response
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));

    // Make execute statement succeed but get operation status fail
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenThrow(new TTransportException("Retry failure. HTTP response code: 502"));
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    // Prepare parent statement for verification
    StatementId expectedStatementId = new StatementId(tOperationHandle.getOperationId());

    try {
      accessor.execute(request, parentStatement, session, StatementType.SQL);
      fail("Expected exception due to GetOperationStatus failure");
    } catch (DatabricksSQLException e) {
      // Verify that statement ID was set on parent statement despite the failure
      verify(parentStatement).setStatementId(eq(expectedStatementId));

      // Verify the error indicates a transient communication failure
      assertTrue(e.getMessage().contains("Lost connection to server while polling"));
      assertTrue(e.getMessage().contains("TTransportException"));
      assertTrue(e.getMessage().contains("502"));
      assertEquals("08S01", e.getSQLState());
    }
  }

  /** The transport failure DatabricksHttpRetryHandler raises when its retry wait is interrupted. */
  private static TTransportException interruptedRetryWait() {
    return new TTransportException(
        "Failed to flush data to server",
        new DatabricksHttpException(
            "Interrupted while waiting to retry GET_OPERATION_STATUS",
            new InterruptedIOException("Interrupted while waiting to retry GET_OPERATION_STATUS"),
            DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR));
  }

  @Test
  void testExecute_interruptedStatusRetryWaitCancelsTheOperation() throws Exception {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    when(thriftClient.ExecuteStatement(request))
        .thenReturn(
            new TExecuteStatementResp()
                .setOperationHandle(tOperationHandle)
                .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS)));
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenThrow(interruptedRetryWait());
    // A failed cancel does not replace the interrupt error.
    when(thriftClient.CancelOperation(any(TCancelOperationReq.class)))
        .thenThrow(new TTransportException("cancel failed"));
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    DatabricksSQLException e =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, parentStatement, session, StatementType.SQL));

    assertEquals(DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR.name(), e.getSQLState());
    assertEquals(1014, DatabricksDriverErrorCode.valueOf(e.getSQLState()).getCode());
    verify(thriftClient)
        .CancelOperation(new TCancelOperationReq().setOperationHandle(tOperationHandle));
  }

  @Test
  void testMetadata_interruptedStatusRetryWaitCancelsTheOperation() throws Exception {
    setup(true);
    TGetCatalogsReq request = new TGetCatalogsReq();
    when(thriftClient.GetCatalogs(request))
        .thenReturn(
            new TGetCatalogsResp()
                .setOperationHandle(tOperationHandle)
                .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS)));
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenThrow(interruptedRetryWait());
    when(thriftClient.CancelOperation(any(TCancelOperationReq.class)))
        .thenThrow(new TTransportException("cancel failed"));

    DatabricksSQLException e =
        assertThrows(DatabricksSQLException.class, () -> accessor.getThriftResponse(request));

    assertEquals(DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR.name(), e.getSQLState());
    assertEquals(1014, DatabricksDriverErrorCode.valueOf(e.getSQLState()).getCode());
    verify(thriftClient)
        .CancelOperation(new TCancelOperationReq().setOperationHandle(tOperationHandle));
  }

  /** Walks the cause chain of a non-poll failure to the interrupted-wait error. */
  private static void assertInterruptedRetryWaitCause(SQLException e) {
    Throwable cause = e;
    while (cause != null
        && !(cause instanceof DatabricksHttpException
            && DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR
                .name()
                .equals(((DatabricksHttpException) cause).getSQLState()))) {
      cause = cause.getCause();
    }
    DatabricksHttpException interrupted =
        assertInstanceOf(DatabricksHttpException.class, cause, "no interrupt cause in " + e);
    assertEquals(
        DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR.name(), interrupted.getSQLState());
    assertEquals(1014, DatabricksDriverErrorCode.valueOf(interrupted.getSQLState()).getCode());
  }

  @Test
  void interruptedRetryWaitOnOpenSessionRaisesTheInterruptError() throws Exception {
    setup(true);
    when(thriftClient.OpenSession(any(TOpenSessionReq.class))).thenThrow(interruptedRetryWait());

    SQLException e =
        assertThrows(SQLException.class, () -> accessor.getThriftResponse(new TOpenSessionReq()));

    assertInterruptedRetryWaitCause(e);
  }

  @Test
  void interruptedRetryWaitOnFetchResultsRaisesTheInterruptError() throws Exception {
    setup(true);
    when(thriftClient.FetchResults(any(TFetchResultsReq.class))).thenThrow(interruptedRetryWait());

    SQLException e =
        assertThrows(SQLException.class, () -> accessor.getResultSetResp(tOperationHandle));

    assertInterruptedRetryWaitCause(e);
  }

  @Test
  void testExecuteWithTimeout() throws TException, SQLException, DatabricksValidationException {
    // Set the async poll interval to 200 ms
    when(connectionContext.getAsyncExecPollInterval()).thenReturn(200);

    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();

    // Create statement execution mocks
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(true))).thenReturn(fetchResultsResponse);
    // Mock the behavior where the first few status checks show the operation is still running
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusRunningResp)
        .thenReturn(operationStatusRunningResp)
        .thenReturn(operationStatusFinishedResp);

    // Set a 10-second (long enough) timeout on the statement
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(10);

    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);

    DatabricksResultSet resultSet =
        accessor.execute(request, parentStatement, session, StatementType.SQL);

    assertEquals(resultSet.getStatementStatus().getState(), StatementState.SUCCEEDED);

    // Verify that cancelStatement was not called (no timeout occurred)
    verify(thriftClient, never()).CancelOperation(any());
  }

  @Test
  void testExecuteWithTimeoutExpired() throws TException, SQLException {
    // Set the async poll interval to 1 second to facilitate testing
    when(connectionContext.getAsyncExecPollInterval()).thenReturn(1000);

    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();

    // Create statement execution mocks
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    // Mock the behavior where the first few status checks show the operation is still running
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusRunningResp)
        .thenReturn(operationStatusRunningResp)
        .thenReturn(operationStatusFinishedResp);

    // Set a short timeout on the statement
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(1);

    // Create statement cancel mock
    TCancelOperationResp cancelResp =
        new TCancelOperationResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.CancelOperation(any(TCancelOperationReq.class))).thenReturn(cancelResp);

    // The execute method should throw a timeout exception since the operation does not complete
    // within 1 second. The polling interval is 1 second, and multiple polling attempts are made
    DatabricksTimeoutException exception;
    try (LogCapture logs = new LogCapture()) {
      exception =
          assertThrows(
              DatabricksTimeoutException.class,
              () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
      assertTrue(logs.getOutput().contains(StatementId.loggableStatementId(tOperationHandle)));
      assertFalse(logs.getOutput().contains("secret:"));
      assertFalse(logs.getOutput().contains(TEST_STMT_ID.split("\\|")[1]));
    }

    assertTrue(exception.getMessage().contains("timed-out after 1 seconds"));
    assertTrue(exception.getMessage().contains(StatementId.loggableStatementId(tOperationHandle)));
    assertFalse(exception.getMessage().contains("secret:"));
    assertFalse(exception.getMessage().contains(TEST_STMT_ID.split("\\|")[1]));
    assertEquals(
        DatabricksDriverErrorCode.STATEMENT_EXECUTION_TIMEOUT.name(), exception.getSQLState());
    assertEquals(0, exception.getErrorCode());

    // Verify that cancel was called
    verify(thriftClient).CancelOperation(any(TCancelOperationReq.class));
  }

  @Test
  void testServerSideTimeoutThrowsTimeoutException() throws TException, SQLException {

    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();

    // Create statement execution mocks
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);

    // Mock server-side timeout: server returns ERROR_STATE with sqlState="57KD0"
    TGetOperationStatusResp operationStatusErrorResp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setOperationState(TOperationState.ERROR_STATE)
            .setSqlState(QUERY_EXECUTION_TIMEOUT_SQLSTATE) // Server-side timeout SQL state
            .setErrorMessage("Statement has timed out after 10 seconds.");

    when(thriftClient.GetOperationStatus(operationStatusReq)).thenReturn(operationStatusErrorResp);

    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(300); // Long timeout, server times out first

    // Verify that DatabricksTimeoutException is thrown
    assertThrows(
        DatabricksTimeoutException.class,
        () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
  }

  @Test
  void testTimedOutStateInDirectResultsThrowsTimeoutException()
      throws TException, SQLException, DatabricksValidationException {
    // Reproduces the interactive cluster scenario: server enforces queryTimeout and returns
    // TIMEDOUT_STATE directly in directResults before the client polling loop starts (e.g. query
    // is queued under load and times out while waiting). Previously isErrorOperationState excluded
    // TIMEDOUT_STATE, causing the driver to fall through to executeFetchRequest and throw
    // DatabricksHttpException instead.
    setup(true);

    TExecuteStatementReq request = new TExecuteStatementReq();
    TSparkDirectResults timedOutDirectResults =
        new TSparkDirectResults()
            .setOperationStatus(
                new TGetOperationStatusResp()
                    .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
                    .setOperationState(TOperationState.TIMEDOUT_STATE)
                    .setErrorMessage("Query timed out after 1 seconds"));
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setDirectResults(timedOutDirectResults);
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);

    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(300); // Long client timeout — server fires first

    assertThrows(
        DatabricksTimeoutException.class,
        () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
  }

  @Test
  void testTimedOutStateDuringPollingThrowsTimeoutException()
      throws TException, SQLException, DatabricksValidationException {
    // Server returns RUNNING_STATE initially, then TIMEDOUT_STATE during polling —
    // e.g. cluster enforces its own max query duration while client timeout is longer.
    setup(true);

    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);

    TGetOperationStatusResp timedOutStatusResp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS))
            .setOperationState(TOperationState.TIMEDOUT_STATE)
            .setErrorMessage("Query timed out after 1 seconds");
    when(thriftClient.GetOperationStatus(operationStatusReq)).thenReturn(timedOutStatusResp);

    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(300); // Long client timeout — server fires first

    assertThrows(
        DatabricksTimeoutException.class,
        () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
  }

  @Test
  void testFetchResultsWithCustomMaxRowsPerBlock()
      throws TException, SQLException, DatabricksValidationException {
    int customMaxRows = 500000;
    IDatabricksConnectionContext mockConnectionContext = mock(IDatabricksConnectionContext.class);
    when(mockConnectionContext.getDirectResultMode()).thenReturn(true);
    when(mockConnectionContext.getRowsFetchedPerBlock()).thenReturn(customMaxRows);
    // Ensure configurator manager returns a configurator for this separate mock context
    ClientConfigurator customMockConfigurator = mock(ClientConfigurator.class);
    when(customMockConfigurator.getDatabricksConfig()).thenReturn(new DatabricksConfig());
    when(configuratorManager.getConfigurator(mockConnectionContext))
        .thenReturn(customMockConfigurator);
    lenient().when(mockConnectionContext.getAsyncExecPollInterval()).thenReturn(1000);
    lenient().when(mockConnectionContext.getEndpointURL()).thenReturn("http://localhost");
    accessor = spy(new DatabricksThriftAccessor(mockConnectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();

    TExecuteStatementReq executeRequest = new TExecuteStatementReq();
    TExecuteStatementResp executeResponse =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));

    TFetchResultsReq expectedFetchRequest =
        new TFetchResultsReq()
            .setOperationHandle(tOperationHandle)
            .setFetchType((short) 0)
            .setMaxRows(customMaxRows)
            .setMaxBytes(DEFAULT_BYTE_LIMIT)
            .setIncludeResultSetMetadata(true);

    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);
    when(thriftClient.ExecuteStatement(executeRequest)).thenReturn(executeResponse);
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(expectedFetchRequest)).thenReturn(fetchResultsResponse);
    when(session.getConnectionContext()).thenReturn(mockConnectionContext);
    when(mockConnectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);

    accessor.execute(executeRequest, parentStatement, session, StatementType.SQL);

    // Verify that FetchResults was called with the correct maxRows value
    verify(thriftClient).FetchResults(expectedFetchRequest);
  }

  @Test
  void testPollingThrowsOnInvalidHandleStatus()
      throws TException, SQLException, DatabricksValidationException {
    setup(false);

    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);

    // Simulate server restart: GetOperationStatus returns INVALID_HANDLE_STATUS
    // without setting operationState
    TGetOperationStatusResp invalidHandleResp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.INVALID_HANDLE_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq)).thenReturn(invalidHandleResp);

    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
    assertTrue(exception.getMessage().contains("INVALID_HANDLE_STATUS"));
  }

  @Test
  void testMetadataPollingThrowsOnInvalidHandleStatus()
      throws TException, SQLException, DatabricksValidationException {
    setup(false);
    lenient().when(connectionContext.getMetadataOperationTimeout()).thenReturn(300);

    TGetSchemasReq request = new TGetSchemasReq();
    TGetSchemasResp tGetSchemasResp =
        new TGetSchemasResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetSchemas(request)).thenReturn(tGetSchemasResp);

    // Simulate server restart: GetOperationStatus returns INVALID_HANDLE_STATUS
    TGetOperationStatusResp invalidHandleResp =
        new TGetOperationStatusResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.INVALID_HANDLE_STATUS));
    when(thriftClient.GetOperationStatus(operationStatusReq)).thenReturn(invalidHandleResp);

    DatabricksSQLException exception =
        assertThrows(DatabricksSQLException.class, () -> accessor.getThriftResponse(request));
    assertTrue(exception.getMessage().contains("INVALID_HANDLE_STATUS"));
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), exception.getErrorCode());
  }

  @Test
  void testMetadataPollingTimesOut()
      throws TException, SQLException, DatabricksValidationException {
    // Set the async poll interval to 200ms for faster test
    when(connectionContext.getAsyncExecPollInterval()).thenReturn(200);
    // Set metadata timeout to 1 second
    when(connectionContext.getMetadataOperationTimeout()).thenReturn(1);

    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();

    TGetTablesReq request = new TGetTablesReq();
    TGetTablesResp tGetTablesResp =
        new TGetTablesResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetTables(request)).thenReturn(tGetTablesResp);

    // Simulate operation that stays running forever
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusRunningResp);

    // Create cancel mock
    TCancelOperationResp cancelResp =
        new TCancelOperationResp()
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.CancelOperation(any(TCancelOperationReq.class))).thenReturn(cancelResp);

    // getThriftResponse wraps SQLException into DatabricksSQLException, so the timeout
    // exception is wrapped. Verify that the root cause message contains the timeout info.
    DatabricksSQLException exception =
        assertThrows(DatabricksSQLException.class, () -> accessor.getThriftResponse(request));
    assertTrue(exception.getMessage().contains("timed-out after 1 seconds"));

    // Verify cancel was called
    verify(thriftClient).CancelOperation(any(TCancelOperationReq.class));
  }

  @Test
  void testMetadataPollingWithSleepBetweenPolls()
      throws TException, SQLException, DatabricksValidationException {
    // Set poll interval to 200ms
    when(connectionContext.getAsyncExecPollInterval()).thenReturn(200);
    when(connectionContext.getMetadataOperationTimeout()).thenReturn(300);

    accessor = spy(new DatabricksThriftAccessor(connectionContext));
    doReturn(thriftClient).when(accessor).getThriftClient();

    TGetColumnsReq request = new TGetColumnsReq();
    TGetColumnsResp tGetColumnsResp =
        new TGetColumnsResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));
    when(thriftClient.GetColumns(request)).thenReturn(tGetColumnsResp);

    // Simulate: first poll returns running, second returns finished
    when(thriftClient.GetOperationStatus(operationStatusReq))
        .thenReturn(operationStatusRunningResp)
        .thenReturn(operationStatusFinishedResp);
    when(thriftClient.FetchResults(getFetchResultsRequest(false))).thenReturn(fetchResultsResponse);

    long startTime = System.currentTimeMillis();
    TFetchResultsResp actualResponse = (TFetchResultsResp) accessor.getThriftResponse(request);
    long elapsed = System.currentTimeMillis() - startTime;

    assertEquals(actualResponse, fetchResultsResponse);
    // Verify sleep happened — elapsed time should be at least ~200ms
    assertTrue(elapsed >= 150, "Expected at least 150ms elapsed due to poll sleep, got " + elapsed);
  }

  @Test
  void testExecute_remapsUcErrorOnStatusCodeBranchToCommunicationLinkFailure()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));

    String ucErrorMessage =
        "Error running query: [UC_CLIENT_EXCEPTION] Failed to contact the Unity Catalog server. "
            + "HTTP/1.1 504 Gateway Timeout, DEADLINE_EXCEEDED";
    // ERROR_STATUS triggers the status-code branch in checkOperationStatusForErrors first.
    TGetOperationStatusResp ucErrorResp =
        new TGetOperationStatusResp()
            .setStatus(
                new TStatus()
                    .setStatusCode(TStatusCode.ERROR_STATUS)
                    .setErrorMessage(ucErrorMessage)
                    .setSqlState("XXUCC"))
            .setSqlState("XXUCC")
            .setOperationState(TOperationState.ERROR_STATE);

    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenReturn(ucErrorResp);
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    DatabricksSQLException e =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
    assertEquals("08S01", e.getSQLState(), "Expected UC error to be remapped to 08S01");
    assertNotEquals("XXUCC", e.getSQLState(), "Expected XXUCC to have been remapped");
    assertTrue(e.getMessage().contains("UC_CLIENT_EXCEPTION"));
  }

  @Test
  void testExecute_remapsUcErrorOnOperationStateBranchToCommunicationLinkFailure()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));

    String ucErrorMessage =
        "Error running query: [UC_CLIENT_EXCEPTION] Failed to contact the Unity Catalog server. "
            + "HTTP/1.1 504 Gateway Timeout, DEADLINE_EXCEEDED";
    // SUCCESS_STATUS on TStatus skips the status-code branch and falls through to the
    // operation-state branch (the second classifier call site in checkOperationStatusForErrors).
    TGetOperationStatusResp ucErrorResp =
        new TGetOperationStatusResp()
            .setStatus(
                new TStatus()
                    .setStatusCode(TStatusCode.SUCCESS_STATUS)
                    .setErrorMessage(ucErrorMessage)
                    .setSqlState("XXUCC"))
            .setSqlState("XXUCC")
            .setOperationState(TOperationState.ERROR_STATE)
            .setDisplayMessage("Retry the query")
            .setDiagnosticInfo("Server diagnostic information")
            .setErrorDetailsJson("Server error details");

    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenReturn(ucErrorResp);
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    DatabricksSQLException e =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
    assertEquals(
        "08S01",
        e.getSQLState(),
        "Expected UC error on operation-state branch to be remapped to 08S01");
    assertTrue(e.getMessage().contains("Retry the query"));
    assertTrue(e.getMessage().contains("Server diagnostic information"));
    assertTrue(e.getMessage().contains("Server error details"));
  }

  @Test
  void testExecute_remapsConcurrentModificationOnOperationStateBranchToSerializationFailure()
      throws TException, SQLException, DatabricksValidationException {
    setup(true);
    TExecuteStatementReq request = new TExecuteStatementReq();
    TExecuteStatementResp tExecuteStatementResp =
        new TExecuteStatementResp()
            .setOperationHandle(tOperationHandle)
            .setStatus(new TStatus().setStatusCode(TStatusCode.SUCCESS_STATUS));

    String cmeErrorMessage =
        "Error running query: java.util.ConcurrentModificationException: "
            + "mutation occurred during iteration";
    TGetOperationStatusResp cmeErrorResp =
        new TGetOperationStatusResp()
            .setStatus(
                new TStatus()
                    .setStatusCode(TStatusCode.SUCCESS_STATUS)
                    .setErrorMessage(cmeErrorMessage)
                    .setSqlState("42000"))
            .setSqlState("42000")
            .setOperationState(TOperationState.ERROR_STATE);

    when(thriftClient.ExecuteStatement(request)).thenReturn(tExecuteStatementResp);
    when(thriftClient.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenReturn(cmeErrorResp);
    Statement statement = mock(Statement.class);
    when(parentStatement.getStatement()).thenReturn(statement);
    when(statement.getQueryTimeout()).thenReturn(0);

    DatabricksSQLException e =
        assertThrows(
            DatabricksSQLException.class,
            () -> accessor.execute(request, parentStatement, session, StatementType.SQL));
    assertEquals(
        "40001",
        e.getSQLState(),
        "Expected ConcurrentModificationException with 42000 to be remapped to 40001");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), e.getErrorCode());
  }

  private static Stream<Arguments> metadataRpcs() {
    return Stream.of(
        Arguments.of(new TGetFunctionsReq(), new TGetFunctionsResp()),
        Arguments.of(new TGetPrimaryKeysReq(), new TGetPrimaryKeysResp()),
        Arguments.of(new TGetCrossReferenceReq(), new TGetCrossReferenceResp()),
        Arguments.of(new TGetTablesReq(), new TGetTablesResp()),
        Arguments.of(new TGetTableTypesReq(), new TGetTableTypesResp()),
        Arguments.of(new TGetCatalogsReq(), new TGetCatalogsResp()),
        Arguments.of(new TGetSchemasReq(), new TGetSchemasResp()),
        Arguments.of(new TGetTypeInfoReq(), new TGetTypeInfoResp()),
        Arguments.of(new TGetColumnsReq(), new TGetColumnsResp()));
  }

  @ParameterizedTest
  @MethodSource("metadataRpcs")
  @SuppressWarnings({"rawtypes", "unchecked"})
  void testMetadataDiagnosticsDoNotSerializeResponses(TBase request, TBase response)
      throws Exception {
    thriftClient =
        mock(
            TCLIService.Client.class,
            invocation -> {
              if (invocation.getArguments().length == 1 && invocation.getArgument(0) == request) {
                return response;
              }
              throw new AssertionError(
                  "Unexpected Thrift RPC: " + invocation.getMethod().getName());
            });
    setup(true);
    TSessionHandle sessionHandle = spy(new TSessionHandle(handleIdentifier.deepCopy()));
    lenient()
        .doThrow(new AssertionError("Metadata session handle must not be dumped"))
        .when(sessionHandle)
        .toString();
    request.setFieldValue(
        request.fieldForId(TGetFunctionsReq._Fields.SESSION_HANDLE.getThriftFieldId()),
        sessionHandle);
    TOperationHandle handle = spy(tOperationHandle.deepCopy());
    lenient()
        .doThrow(new AssertionError("Operation handle must not be dumped"))
        .when(handle)
        .toString();
    TSparkDirectResults results = spy(directResults.deepCopy());
    lenient()
        .doThrow(new AssertionError("Metadata must not render direct results"))
        .when(results)
        .toString();
    response.setFieldValue(
        response.fieldForId(STATUS_FIELD_ID), new TStatus(TStatusCode.SUCCESS_STATUS));
    response.setFieldValue(response.fieldForId(OPERATION_HANDLE_FIELD_ID), handle);
    response.setFieldValue(response.fieldForId(DIRECT_RESULTS_FIELD_ID), results);
    results
        .getResultSet()
        .setResults(
            new TRowSet()
                .setColumns(
                    List.of(
                        TColumn.stringVal(
                            new TStringColumn()
                                .setValues(
                                    List.of("private-column-name", "private-column-comment"))))));
    assertSame(results.getResultSet(), accessor.getThriftResponse(request));

    results.getOperationStatus().setErrorMessage("operation failure detail").setSqlState("HY000");
    results
        .getResultSet()
        .setStatus(
            new TStatus(TStatusCode.ERROR_STATUS)
                .setSqlState(QUERY_EXECUTION_TIMEOUT_SQLSTATE)
                .setErrorMessage("metadata timed out")
                .setErrorCode(123)
                .setDisplayMessage("metadata display detail")
                .setInfoMessages(List.of("internal-metadata-stack"))
                .setErrorDetailsJson("private-metadata-details"));
    try (LogCapture logs = new LogCapture()) {
      SQLException error =
          assertThrows(SQLException.class, () -> accessor.getThriftResponse(request));
      assertTrue(error.getMessage().contains(response.getClass().getSimpleName()));
      assertTrue(error.getMessage().contains("metadata timed out"));
      assertTrue(
          error.getMessage().contains("sqlState [" + QUERY_EXECUTION_TIMEOUT_SQLSTATE + "]"));
      assertTrue(error.getMessage().contains("errorCode [123]"));
      assertTrue(error.getMessage().contains("operationErrorMessage [operation failure detail]"));
      assertTrue(error.getMessage().contains("operationSqlState [HY000]"));
      assertTrue(error.getMessage().contains(StatementId.loggableStatementId(handle)));
      assertEquals(QUERY_EXECUTION_TIMEOUT_SQLSTATE, error.getSQLState());
      assertInstanceOf(DatabricksTimeoutException.class, error.getCause());
      assertEquals(0, error.getErrorCode());
      assertFalse(logs.getOutput().isEmpty());
      assertFalse(logs.getOutput().contains("secret:"));
      assertFalse(logs.getOutput().contains(TEST_STMT_ID.split("\\|")[1]));
      for (String excluded :
          List.of(
              "private-column-name",
              "private-column-comment",
              "metadata display detail",
              "internal-metadata-stack",
              "private-metadata-details")) {
        assertFalse(error.getMessage().contains(excluded));
        assertFalse(logs.getOutput().contains(excluded));
      }
    }

    for (String missingMessage : new String[] {null, ""}) {
      results.getResultSet().getStatus().setErrorMessage(missingMessage);
      try (LogCapture logs = new LogCapture()) {
        SQLException error =
            assertThrows(SQLException.class, () -> accessor.getThriftResponse(request));
        for (String detail :
            List.of(
                "errorCode=123",
                "metadata display detail",
                "internal-metadata-stack",
                "private-metadata-details",
                "operationErrorMessage [operation failure detail]",
                "operationSqlState [HY000]")) {
          assertTrue(error.getMessage().contains(detail));
        }
        assertEquals(QUERY_EXECUTION_TIMEOUT_SQLSTATE, error.getSQLState());
        assertInstanceOf(DatabricksTimeoutException.class, error.getCause());
        assertEquals(0, error.getErrorCode());
        for (String excluded :
            List.of("private-column-name", "private-column-comment", "secret:")) {
          assertFalse(error.getMessage().contains(excluded));
          assertFalse(logs.getOutput().contains(excluded));
        }
      }
    }
    assertArrayEquals(
        tOperationHandle.getOperationId().getSecret(), handle.getOperationId().getSecret());
    response.setFieldValue(
        response.fieldForId(STATUS_FIELD_ID),
        new TStatus(TStatusCode.ERROR_STATUS)
            .setSqlState("42000")
            .setErrorMessage("metadata RPC failed"));
    try (LogCapture logs = new LogCapture()) {
      SQLException error =
          assertThrows(SQLException.class, () -> accessor.getThriftResponse(request));
      assertTrue(error.getMessage().contains("metadata RPC failed"));
      assertEquals("42000", error.getSQLState());
      assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), error.getErrorCode());
      assertFalse(logs.getOutput().contains("secret:"));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testExecutionErrorsDoNotDumpSessionRequests(boolean async) throws Exception {
    setup(true);
    TSessionHandle handle = spy(new TSessionHandle(handleIdentifier.deepCopy()));
    lenient()
        .doThrow(new AssertionError("Session handle must not be dumped"))
        .when(handle)
        .toString();
    TExecuteStatementReq request = new TExecuteStatementReq().setSessionHandle(handle);
    when(thriftClient.ExecuteStatement(request)).thenThrow(new TException("RPC failed"));
    try (LogCapture logs = new LogCapture()) {
      DatabricksHttpException error =
          assertThrows(
              DatabricksHttpException.class,
              () -> {
                if (async) {
                  accessor.executeAsync(request, parentStatement, session, StatementType.SQL);
                } else {
                  accessor.execute(request, parentStatement, session, StatementType.SQL);
                }
              });
      assertTrue(error.getMessage().contains("RPC failed"));
      assertFalse(error.getMessage().contains("secret:"));
      assertFalse(logs.getOutput().isEmpty());
      assertFalse(logs.getOutput().contains("secret:"));
      assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), error.getSQLState());
      assertEquals(0, error.getErrorCode());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testOperationErrorsDoNotDumpHandles(boolean cancel) throws Exception {
    setup(true);
    TOperationHandle handle = spy(tOperationHandle.deepCopy());
    lenient()
        .doThrow(new AssertionError("Operation handle must not be dumped"))
        .when(handle)
        .toString();
    if (cancel) {
      when(thriftClient.CancelOperation(any())).thenThrow(new TException("cancel failed"));
    } else {
      when(thriftClient.CloseOperation(any())).thenThrow(new TException("close failed"));
    }
    try (LogCapture logs = new LogCapture()) {
      DatabricksHttpException error =
          assertThrows(
              DatabricksHttpException.class,
              () -> {
                if (cancel) {
                  accessor.cancelOperation(new TCancelOperationReq(handle));
                } else {
                  accessor.closeOperation(new TCloseOperationReq(handle));
                }
              });
      assertTrue(error.getMessage().contains(StatementId.loggableStatementId(handle)));
      assertFalse(logs.getOutput().contains("secret:"));
      assertFalse(logs.getOutput().contains(TEST_STMT_ID.split("\\|")[1]));
      assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), error.getSQLState());
      assertEquals(0, error.getErrorCode());
    }
  }

  private TFetchResultsReq getFetchResultsRequest(boolean includeMetadata)
      throws DatabricksValidationException {
    TFetchResultsReq request =
        new TFetchResultsReq()
            .setOperationHandle(tOperationHandle)
            .setFetchType((short) 0)
            .setMaxRows(connectionContext.getRowsFetchedPerBlock())
            .setMaxBytes(DEFAULT_BYTE_LIMIT);
    if (includeMetadata) {
      request.setIncludeResultSetMetadata(true);
    }
    return request;
  }
}
