package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.AllPurposeCluster;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.exception.DatabricksBatchUpdateException;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class PreparedStatementBatchExecutorTest {

  private static final String INSERT_SQL = "INSERT INTO target (id, name) VALUES (?, ?)";
  private static final String UPDATE_SQL = "UPDATE target SET name = ? WHERE id = ?";

  @Mock private DatabricksConnection connection;
  @Mock private IDatabricksConnectionContext connectionContext;
  @Mock private PreparedStatementBatchExecutor.StatementExecutor statementExecutor;
  @Mock private PreparedStatementBatchExecutor.NativeBatchExecutor nativeBatchExecutor;
  @Mock private DatabricksResultSet firstResultSet;
  @Mock private DatabricksResultSet secondResultSet;

  @Test
  void emptyBatchDoesNotExecuteStatements() throws Exception {
    PreparedStatementBatchExecutor executor = newExecutor(INSERT_SQL, false);

    assertArrayEquals(new long[0], executor.executeBatch(List.of()));
    verifyNoInteractions(connection, statementExecutor);
  }

  @Test
  void disabledBatchedInsertsExecuteEachParameterSetIndividually() throws Exception {
    setBatchedInsertsEnabled(false);
    List<BatchParameterSet> batch = createBatch(2);
    when(statementExecutor.execute(eq(INSERT_SQL), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet, secondResultSet);
    when(firstResultSet.getUpdateCount()).thenReturn(3L);
    when(secondResultSet.getUpdateCount()).thenReturn(5L);

    long[] counts = newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch);

    assertArrayEquals(new long[] {3, 5}, counts);
    verify(statementExecutor)
        .execute(INSERT_SQL, batch.get(0).getParameterBindings(), StatementType.UPDATE, false);
    verify(statementExecutor)
        .execute(INSERT_SQL, batch.get(1).getParameterBindings(), StatementType.UPDATE, false);
    verify(nativeBatchExecutor, never()).isSupported();
  }

  @Test
  void ineligibleSqlFallsBackToIndividualExecution() throws Exception {
    List<BatchParameterSet> batch = createBatch(1);
    when(statementExecutor.execute(eq(UPDATE_SQL), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);
    when(firstResultSet.getUpdateCount()).thenReturn(7L);

    long[] counts = newExecutor(UPDATE_SQL, false, nativeBatchExecutor).executeBatch(batch);

    assertArrayEquals(new long[] {7}, counts);
    verify(statementExecutor)
        .execute(UPDATE_SQL, batch.get(0).getParameterBindings(), StatementType.UPDATE, false);
    verify(nativeBatchExecutor, never()).isSupported();
  }

  @Test
  void nativeBatchingHandsOrderedParameterSetsToNativeExecutor() throws Exception {
    when(connection.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(true);
    when(nativeBatchExecutor.isSupported()).thenReturn(true);
    List<BatchParameterSet> batch = createBatch(2);
    when(nativeBatchExecutor.execute(INSERT_SQL, batch)).thenReturn(new long[] {2, 3});

    long[] counts = newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch);

    assertArrayEquals(new long[] {2, 3}, counts);
    assertEquals(List.of(1, 2), indexes(batch.get(0)));
    assertEquals(List.of(1, 2), indexes(batch.get(1)));
    verify(nativeBatchExecutor).execute(INSERT_SQL, batch);
    verifyNoInteractions(statementExecutor);
  }

  @Test
  void unsupportedNativeExecutorFallsBackToLegacyExecution() throws Exception {
    setBatchedInsertsEnabled(true);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(true);
    when(nativeBatchExecutor.isSupported()).thenReturn(false);
    List<BatchParameterSet> batch = createBatch(2);
    when(statementExecutor.execute(
            eq(multiRowInsert(2)), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);

    long[] counts = newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch);

    assertArrayEquals(new long[] {1, 1}, counts);
    verify(nativeBatchExecutor).isSupported();
    verify(nativeBatchExecutor, never()).execute(anyString(), eq(batch));
    verify(statementExecutor)
        .execute(eq(multiRowInsert(2)), anyMap(), eq(StatementType.UPDATE), eq(false));
  }

  @Test
  void unboundParameterCompatibilityErrorFallsBackToLegacyExecution() throws Exception {
    setBatchedInsertsEnabled(false);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(true);
    when(connectionContext.getComputeResource()).thenReturn(new Warehouse("warehouse"));
    when(nativeBatchExecutor.isSupported()).thenReturn(true);
    List<BatchParameterSet> batch = createBatch(1);
    when(nativeBatchExecutor.execute(INSERT_SQL, batch))
        .thenThrow(
            new SQLException("[UNBOUND_SQL_PARAMETER] Native batching is unsupported", "42P02", 0));
    when(statementExecutor.execute(eq(INSERT_SQL), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);
    when(firstResultSet.getUpdateCount()).thenReturn(4L);

    long[] counts = newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch);

    assertArrayEquals(new long[] {4}, counts);
    verify(statementExecutor)
        .execute(INSERT_SQL, batch.get(0).getParameterBindings(), StatementType.UPDATE, false);
  }

  @Test
  void unboundParameterCompatibilityErrorDoesNotFallbackOnAllPurposeCluster() throws Exception {
    when(connection.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(true);
    when(connectionContext.getComputeResource())
        .thenReturn(new AllPurposeCluster("org", "cluster"));
    when(nativeBatchExecutor.isSupported()).thenReturn(true);
    List<BatchParameterSet> batch = createBatch(1);
    SQLException cause =
        new SQLException("[UNBOUND_SQL_PARAMETER] Native batching is unsupported", "42P02", 0);
    when(nativeBatchExecutor.execute(INSERT_SQL, batch)).thenThrow(cause);

    DatabricksBatchUpdateException exception =
        assertThrows(
            DatabricksBatchUpdateException.class,
            () -> newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch));

    assertSame(cause, exception.getCause());
    assertArrayEquals(new long[] {Statement.EXECUTE_FAILED}, exception.getLargeUpdateCounts());
    verifyNoInteractions(statementExecutor);
  }

  @Test
  void nonCompatibilityNativeErrorDoesNotFallback() throws Exception {
    when(connection.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(true);
    when(nativeBatchExecutor.isSupported()).thenReturn(true);
    List<BatchParameterSet> batch = createBatch(2);
    SQLException cause =
        new SQLException("[PARAMETER_BATCH_ERROR] Too many parameters", "22023", 7);
    when(nativeBatchExecutor.execute(INSERT_SQL, batch)).thenThrow(cause);

    DatabricksBatchUpdateException exception =
        assertThrows(
            DatabricksBatchUpdateException.class,
            () -> newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch));

    assertEquals("22023", exception.getSQLState());
    assertEquals(7, exception.getErrorCode());
    assertSame(cause, exception.getCause());
    assertArrayEquals(
        new long[] {Statement.EXECUTE_FAILED, Statement.EXECUTE_FAILED},
        exception.getLargeUpdateCounts());
    verifyNoInteractions(statementExecutor);
  }

  @Test
  void resultExtractionFailureThrowsDedicatedException() throws Exception {
    when(connection.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(true);
    when(nativeBatchExecutor.isSupported()).thenReturn(true);
    List<BatchParameterSet> batch = createBatch(2);
    SQLException cause = new SQLException("Missing update-count column", "RESULT_SET_ERROR", 11);
    when(nativeBatchExecutor.execute(INSERT_SQL, batch))
        .thenThrow(new NativeBatchResultException(cause));

    NativeBatchResultException exception =
        assertThrows(
            NativeBatchResultException.class,
            () -> newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch));

    assertEquals("RESULT_SET_ERROR", exception.getSQLState());
    assertSame(cause, exception.getCause());
    assertTrue(exception.getMessage().contains("Inserted rows may already be committed"));
    verifyNoInteractions(statementExecutor);
  }

  @Test
  void unboundSqlStateWithoutCompatibilityMarkerDoesNotFallback() throws Exception {
    when(connection.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(true);
    when(nativeBatchExecutor.isSupported()).thenReturn(true);
    List<BatchParameterSet> batch = createBatch(1);
    SQLException cause = new SQLException("A different unbound parameter error", "42P02", 3);
    when(nativeBatchExecutor.execute(INSERT_SQL, batch)).thenThrow(cause);

    DatabricksBatchUpdateException exception =
        assertThrows(
            DatabricksBatchUpdateException.class,
            () -> newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch));

    assertSame(cause, exception.getCause());
    verifyNoInteractions(statementExecutor);
  }

  @Test
  void eligibleInsertIsRewrittenWithFlattenedParameters() throws Exception {
    setBatchedInsertsEnabled(true);
    List<BatchParameterSet> batch = createBatch(2);
    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<Integer, ImmutableSqlParameter>> parametersCaptor =
        ArgumentCaptor.forClass(Map.class);
    when(statementExecutor.execute(
            sqlCaptor.capture(), parametersCaptor.capture(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);

    long[] counts = newExecutor(INSERT_SQL, false).executeBatch(batch);

    assertArrayEquals(new long[] {1, 1}, counts);
    assertEquals("INSERT INTO target (`id`, `name`) VALUES (?, ?), (?, ?)", sqlCaptor.getValue());
    assertEquals(4, parametersCaptor.getValue().size());
    assertEquals(1, parametersCaptor.getValue().get(1).cardinal());
    assertEquals(2, parametersCaptor.getValue().get(2).cardinal());
    assertEquals(1, parametersCaptor.getValue().get(3).cardinal());
    assertEquals(2, parametersCaptor.getValue().get(4).cardinal());
  }

  @Test
  void apcV9UsesLegacyMultiRowRewriteWhenEnabled() throws Exception {
    setApcProtocolVersion(42249L);
    setBatchedInsertsEnabled(true);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(false);
    List<BatchParameterSet> batch = createBatch(2);
    when(statementExecutor.execute(
            eq(multiRowInsert(2)), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);

    assertArrayEquals(
        new long[] {1, 1}, newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(batch));

    verify(statementExecutor)
        .execute(eq(multiRowInsert(2)), anyMap(), eq(StatementType.UPDATE), eq(false));
  }

  @Test
  void apcV7UsesInterpolatedMultiRowRewriteWhenEnabled() throws Exception {
    setApcProtocolVersion(42247L);
    setBatchedInsertsEnabled(true);
    when(connectionContext.getBatchInsertSize()).thenReturn(2);
    when(connectionContext.isNativeBatchingEnabled()).thenReturn(false);
    when(statementExecutor.execute(anyString(), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);
    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<Integer, ImmutableSqlParameter>> parametersCaptor =
        ArgumentCaptor.forClass(Map.class);

    assertArrayEquals(
        new long[] {1, 1},
        newExecutor(INSERT_SQL, false, nativeBatchExecutor).executeBatch(createBatch(2)));

    verify(statementExecutor)
        .execute(
            sqlCaptor.capture(), parametersCaptor.capture(), eq(StatementType.UPDATE), eq(false));
    assertEquals(
        "INSERT INTO target (`id`, `name`) VALUES (1, 'name-1'), (2, 'name-2')",
        sqlCaptor.getValue());
    assertTrue(parametersCaptor.getValue().isEmpty());
  }

  @Test
  void parameterizedRewriteUsesTheExisting256ParameterChunkLimit() throws Exception {
    setBatchedInsertsEnabled(true);
    when(statementExecutor.execute(anyString(), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);

    long[] counts = newExecutor(INSERT_SQL, false).executeBatch(createBatch(129));

    assertEquals(129, counts.length);
    verify(statementExecutor)
        .execute(eq(multiRowInsert(128)), anyMap(), eq(StatementType.UPDATE), eq(false));
    verify(statementExecutor)
        .execute(eq(multiRowInsert(1)), anyMap(), eq(StatementType.UPDATE), eq(false));
  }

  @Test
  void interpolatedRewriteUsesConfiguredBatchInsertSize() throws Exception {
    setBatchedInsertsEnabled(true);
    when(connectionContext.getBatchInsertSize()).thenReturn(2);
    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<Integer, ImmutableSqlParameter>> parametersCaptor =
        ArgumentCaptor.forClass(Map.class);
    when(statementExecutor.execute(
            sqlCaptor.capture(), parametersCaptor.capture(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);

    long[] counts = newExecutor(INSERT_SQL, true).executeBatch(createBatch(3));

    assertArrayEquals(new long[] {1, 1, 1}, counts);
    assertEquals(2, sqlCaptor.getAllValues().size());
    assertEquals(
        "INSERT INTO target (`id`, `name`) VALUES (1, 'name-1'), (2, 'name-2')",
        sqlCaptor.getAllValues().get(0));
    assertEquals(
        "INSERT INTO target (`id`, `name`) VALUES (3, 'name-3')", sqlCaptor.getAllValues().get(1));
    assertTrue(parametersCaptor.getAllValues().stream().allMatch(Map::isEmpty));
  }

  @Test
  void rewrittenBatchFailureMarksEveryParameterSetFailed() throws Exception {
    setBatchedInsertsEnabled(true);
    when(statementExecutor.execute(anyString(), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenThrow(new SQLException("rewrite failed"));

    DatabricksBatchUpdateException exception =
        assertThrows(
            DatabricksBatchUpdateException.class,
            () -> newExecutor(INSERT_SQL, false).executeBatch(createBatch(3)));

    assertArrayEquals(
        new long[] {Statement.EXECUTE_FAILED, Statement.EXECUTE_FAILED, Statement.EXECUTE_FAILED},
        exception.getLargeUpdateCounts());
  }

  @Test
  void supportManyParametersKeepsNativeBindingsForIndividualExecution() throws Exception {
    List<BatchParameterSet> batch = createBatch(1);
    when(statementExecutor.execute(eq(UPDATE_SQL), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);
    when(firstResultSet.getUpdateCount()).thenReturn(1L);

    assertArrayEquals(new long[] {1}, newExecutor(UPDATE_SQL, true).executeBatch(batch));

    verify(statementExecutor)
        .execute(UPDATE_SQL, batch.get(0).getParameterBindings(), StatementType.UPDATE, false);
  }

  @Test
  void apcV8SupportManyParametersKeepsNativeBindingsForIndividualExecution() throws Exception {
    setApcProtocolVersion(ApcParameterCapabilities.NATIVE_PARAMETERS_VERSION);
    List<BatchParameterSet> batch = createBatch(1);
    when(statementExecutor.execute(eq(UPDATE_SQL), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);
    when(firstResultSet.getUpdateCount()).thenReturn(1L);

    assertArrayEquals(
        new long[] {1}, newExecutor(UPDATE_SQL, true, nativeBatchExecutor).executeBatch(batch));

    verify(statementExecutor)
        .execute(UPDATE_SQL, batch.get(0).getParameterBindings(), StatementType.UPDATE, false);
  }

  @Test
  void apcV7SupportManyParametersInterpolatesIndividualExecution() throws Exception {
    setApcProtocolVersion(ApcParameterCapabilities.NATIVE_PARAMETERS_VERSION - 1);
    when(statementExecutor.execute(anyString(), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet);
    when(firstResultSet.getUpdateCount()).thenReturn(1L);

    assertArrayEquals(
        new long[] {1},
        newExecutor(UPDATE_SQL, true, nativeBatchExecutor).executeBatch(createBatch(1)));

    verify(statementExecutor)
        .execute(
            "UPDATE target SET name = 1 WHERE id = 'name-1'",
            new java.util.HashMap<>(),
            StatementType.UPDATE,
            false);
  }

  @Test
  void individualFailurePreservesEarlierCountAndMarksRemainingSetsFailed() throws Exception {
    setBatchedInsertsEnabled(false);
    when(statementExecutor.execute(eq(INSERT_SQL), anyMap(), eq(StatementType.UPDATE), eq(false)))
        .thenReturn(firstResultSet)
        .thenThrow(new SQLException("individual failed"));
    when(firstResultSet.getUpdateCount()).thenReturn(4L);

    DatabricksBatchUpdateException exception =
        assertThrows(
            DatabricksBatchUpdateException.class,
            () -> newExecutor(INSERT_SQL, false).executeBatch(createBatch(3)));

    assertArrayEquals(
        new long[] {4, Statement.EXECUTE_FAILED, Statement.EXECUTE_FAILED},
        exception.getLargeUpdateCounts());
  }

  private PreparedStatementBatchExecutor newExecutor(String sql, boolean interpolateParameters) {
    return new PreparedStatementBatchExecutor(
        sql, connection, interpolateParameters, statementExecutor);
  }

  private PreparedStatementBatchExecutor newExecutor(
      String sql,
      boolean interpolateParameters,
      PreparedStatementBatchExecutor.NativeBatchExecutor nativeExecutor) {
    return new PreparedStatementBatchExecutor(
        sql, connection, interpolateParameters, statementExecutor, nativeExecutor);
  }

  private void setBatchedInsertsEnabled(boolean enabled) {
    when(connection.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.isBatchedInsertsEnabled()).thenReturn(enabled);
  }

  private void setApcProtocolVersion(long version) {
    IDatabricksSession session = org.mockito.Mockito.mock(IDatabricksSession.class);
    when(connection.getSession()).thenReturn(session);
    when(session.getSessionInfo())
        .thenReturn(
            ImmutableSessionInfo.builder()
                .sessionId("session")
                .computeResource(new AllPurposeCluster("org", "cluster"))
                .negotiatedProtocolVersion(version)
                .build());
  }

  private List<BatchParameterSet> createBatch(int rowCount) {
    List<BatchParameterSet> batch = new ArrayList<>();
    for (int row = 1; row <= rowCount; row++) {
      DatabricksParameterMetaData parameterMetaData = new DatabricksParameterMetaData(INSERT_SQL);
      parameterMetaData.put(1, parameter(1, row, ColumnInfoTypeName.INT));
      parameterMetaData.put(2, parameter(2, "name-" + row, ColumnInfoTypeName.STRING));
      batch.add(BatchParameterSet.from(parameterMetaData.getParameterBindings()));
    }
    return batch;
  }

  private ImmutableSqlParameter parameter(
      int cardinal, Object value, ColumnInfoTypeName columnInfoTypeName) {
    return ImmutableSqlParameter.builder()
        .cardinal(cardinal)
        .value(value)
        .type(columnInfoTypeName)
        .build();
  }

  private String multiRowInsert(int rows) {
    return "INSERT INTO target (`id`, `name`) VALUES "
        + String.join(", ", java.util.Collections.nCopies(rows, "(?, ?)"));
  }

  private List<Integer> indexes(BatchParameterSet parameterSet) {
    return parameterSet.getParameters().stream()
        .map(ImmutableSqlParameter::cardinal)
        .collect(java.util.stream.Collectors.toList());
  }
}
