package com.databricks.jdbc.api.impl;

import static com.databricks.jdbc.TestConstants.*;
import static java.sql.JDBCType.DECIMAL;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.AllPurposeCluster;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.common.util.SQLInterpolator;
import com.databricks.jdbc.dbclient.impl.sqlexec.DatabricksSdkClient;
import com.databricks.jdbc.dbclient.impl.thrift.DatabricksThriftServiceClient;
import com.databricks.jdbc.exception.DatabricksBatchUpdateException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksSQLFeatureNotSupportedException;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.google.common.primitives.UnsignedLong;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Duration;
import java.util.Calendar;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAccumulator;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class DatabricksPreparedStatementTest {

  @ParameterizedTest
  @MethodSource("com.databricks.jdbc.common.util.TemporalParameterTestData#values")
  void testTemporalSetObject(
      Object value, com.databricks.jdbc.model.core.ColumnInfoTypeName type, String expected)
      throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(new DatabricksConnection(context, client), "SELECT ?");
    statement.setObject(1, value);
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    assertEquals(
        value == null ? com.databricks.jdbc.model.core.ColumnInfoTypeName.NULL : type,
        metadata.getParameterBindings().get(1).type());
    if (type == com.databricks.jdbc.model.core.ColumnInfoTypeName.TIMESTAMP) {
      for (int sqlType : new int[] {Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE}) {
        statement.setObject(1, value, sqlType);
        assertEquals(type, metadata.getParameterBindings().get(1).type());
        statement.setObject(1, value, sqlType, 6);
        assertEquals(type, metadata.getParameterBindings().get(1).type());
        statement.setObject(1, value, JDBCType.valueOf(sqlType));
        assertEquals(type, metadata.getParameterBindings().get(1).type());
        statement.setObject(1, value, JDBCType.valueOf(sqlType), 6);
        assertEquals(type, metadata.getParameterBindings().get(1).type());
      }
    }
    assertSame(value, metadata.getParameterBindings().get(1).value());
    assertEquals(
        expected,
        DatabricksTypeUtil.getParameterValueString(
            metadata.getParameterBindings().get(1).type(),
            metadata.getParameterBindings().get(1).value()));
  }

  @ParameterizedTest
  @MethodSource("com.databricks.jdbc.common.util.TemporalParameterTestData#bindingMatrix")
  void testTemporalBindingMatrix(
      Object value,
      Integer sqlType,
      com.databricks.jdbc.model.core.ColumnInfoTypeName type,
      String expected)
      throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(new DatabricksConnection(context, client), "SELECT ?");
    for (int overload = 0; overload < (sqlType == null ? 1 : 4); overload++) {
      if (sqlType == null) {
        statement.setObject(1, value);
      } else {
        switch (overload) {
          case 0:
            statement.setObject(1, value, sqlType);
            break;
          case 1:
            statement.setObject(1, value, sqlType, 6);
            break;
          case 2:
            statement.setObject(1, value, JDBCType.valueOf(sqlType));
            break;
          default:
            statement.setObject(1, value, JDBCType.valueOf(sqlType), 6);
        }
      }
      DatabricksParameterMetaData metadata =
          (DatabricksParameterMetaData) statement.getParameterMetaData();
      assertEquals(type, metadata.getParameterBindings().get(1).type());
      assertSame(value, metadata.getParameterBindings().get(1).value());
      assertEquals(
          expected,
          DatabricksTypeUtil.getParameterValueString(
              metadata.getParameterBindings().get(1).type(),
              metadata.getParameterBindings().get(1).value()));
      if (type != com.databricks.jdbc.model.core.ColumnInfoTypeName.STRING) {
        assertEquals(
            "SELECT '" + expected + "'",
            SQLInterpolator.interpolateSQL("SELECT ?", metadata.getParameterBindings()));
      }
    }
  }

  private static final String WAREHOUSE_ID = "99999999";
  private static final String STATEMENT =
      "SELECT * FROM orders WHERE user_id = ? AND shard = ? AND region_code = ? AND namespace = ?";
  private static final String UPDATE_STATEMENT = "UPDATE orders SET status = ? WHERE user_id = ?";
  private static final String BATCH_STATEMENT =
      "INSERT INTO orders (user_id, shard, region_code, namespace) VALUES (?, ?, ?, ?)";
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;";
  private static final String JDBC_URL_WITH_BATCHED_INSERTS =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;EnableBatchedInserts=1;";
  private static final String JDBC_URL_WITH_MANY_PARAMETERS =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;supportManyParameters=1;";
  private static final String JDBC_CLUSTER_URL_WITH_MANY_PARAMETERS =
      VALID_CLUSTER_URL + ";supportManyParameters=1;";
  @Mock DatabricksResultSet resultSet;
  @Mock DatabricksSdkClient client;
  @Mock DatabricksThriftServiceClient thriftClient;
  @Mock DatabricksConnection connection;
  @Mock DatabricksSession session;
  private static final String INTERPOLATED_INITIAL_STATEMENT =
      "SELECT * FROM orders WHERE user_id = ? AND data = ?";
  private static final String INTERPOLATED_PROCESSED_STATEMENT =
      "SELECT * FROM orders WHERE user_id = 1 AND data = 'test'";
  private static final String INTERPOLATED_PROCESSED_STATEMENT_WITH_BYTES =
      "SELECT * FROM orders WHERE user_id = 1 AND data = X'01020304'";

  void setupMocks() throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    when(connection.getConnectionContext()).thenReturn(connectionContext);
  }

  @Test
  public void testExecuteStatement() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, STATEMENT);
    statement.setLong(1, 100);
    statement.setShort(2, (short) 10);
    statement.setByte(3, (byte) 15);
    statement.setString(4, "value");
    when(client.executeStatement(
            eq(STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    DatabricksResultSet newResultSet = (DatabricksResultSet) statement.executeQuery();
    assertFalse(statement.isClosed());
    assertEquals(resultSet, newResultSet);
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testApcBelowV8InterpolatesParameters() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(VALID_CLUSTER_URL, new Properties());
    DatabricksConnection apcConnection = mock(DatabricksConnection.class);
    IDatabricksSession apcSession = mock(IDatabricksSession.class);
    AllPurposeCluster cluster = new AllPurposeCluster("9999999999999999", "9999999999999999999");
    when(apcConnection.getConnectionContext()).thenReturn(context);
    when(apcConnection.getSession()).thenReturn(apcSession);
    when(apcSession.getSessionInfo())
        .thenReturn(
            ImmutableSessionInfo.builder()
                .sessionId("session")
                .computeResource(cluster)
                .negotiatedProtocolVersion(42247L)
                .build());
    when(apcSession.getConnectionContext()).thenReturn(context);
    when(apcSession.getComputeResource()).thenReturn(cluster);
    when(apcSession.getDatabricksClient()).thenReturn(client);
    when(client.executeStatement(
            eq("SELECT 7"),
            eq(cluster),
            eq(Collections.emptyMap()),
            eq(StatementType.QUERY),
            eq(apcSession),
            any(),
            any()))
        .thenReturn(resultSet);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(apcConnection, "SELECT ?");
    statement.setInt(1, 7);

    assertSame(resultSet, statement.executeQuery());
  }

  @Test
  public void testApcBelowV8GetMetaDataWithBoundParameterUsesDescribeQuery() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(VALID_CLUSTER_URL, new Properties());
    DatabricksConnection apcConnection = mock(DatabricksConnection.class);
    IDatabricksSession apcSession = mock(IDatabricksSession.class);
    AllPurposeCluster cluster = new AllPurposeCluster("9999999999999999", "9999999999999999999");
    when(apcConnection.getConnectionContext()).thenReturn(context);
    when(apcConnection.getSession()).thenReturn(apcSession);
    when(apcSession.getSessionInfo())
        .thenReturn(
            ImmutableSessionInfo.builder()
                .sessionId("session")
                .computeResource(cluster)
                .negotiatedProtocolVersion(42247L)
                .build());
    when(apcSession.getConnectionContext()).thenReturn(context);
    when(apcSession.getComputeResource()).thenReturn(cluster);
    when(apcSession.getDatabricksClient()).thenReturn(client);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getString(1)).thenReturn("a");
    when(resultSet.getString(2)).thenReturn("int");
    when(client.executeStatement(
            eq("DESCRIBE QUERY SELECT '?' AS a"),
            eq(cluster),
            eq(Collections.emptyMap()),
            eq(StatementType.QUERY),
            eq(apcSession),
            any(),
            any()))
        .thenReturn(resultSet);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(apcConnection, "SELECT ? AS a");
    statement.setInt(1, 7);

    ResultSetMetaData metaData = statement.getMetaData();
    assertNotNull(metaData);
    assertEquals(1, metaData.getColumnCount());
    assertEquals("a", metaData.getColumnName(1));
  }

  @Test
  public void testApcV10ExecuteBatchUsesNativeBatch() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(
            VALID_CLUSTER_URL + ";EnableNativeBatching=1", new Properties());
    DatabricksConnection apcConnection = mock(DatabricksConnection.class);
    IDatabricksSession apcSession = mock(IDatabricksSession.class);
    AllPurposeCluster cluster = new AllPurposeCluster("9999999999999999", "9999999999999999999");
    when(apcConnection.getConnectionContext()).thenReturn(context);
    when(apcConnection.getSession()).thenReturn(apcSession);
    when(apcSession.getSessionInfo())
        .thenReturn(
            ImmutableSessionInfo.builder()
                .sessionId("session")
                .computeResource(cluster)
                .negotiatedProtocolVersion(ApcParameterCapabilities.NATIVE_BATCH_VERSION)
                .build());
    when(apcSession.getConnectionContext()).thenReturn(context);
    when(apcSession.getComputeResource()).thenReturn(cluster);
    when(apcSession.getDatabricksClient()).thenReturn(client);
    String sql = "INSERT INTO target (id, name) VALUES (?, ?)";
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<BatchParameterSet>> parameterSetsCaptor =
        ArgumentCaptor.forClass(List.class);
    when(client.executeStatementBatch(
            eq(sql),
            eq(cluster),
            parameterSetsCaptor.capture(),
            eq(StatementType.UPDATE),
            eq(apcSession),
            any()))
        .thenReturn(resultSet);
    when(resultSet.getBatchUpdateCounts(2)).thenReturn(new long[] {1, 3});
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(apcConnection, sql);
    statement.setInt(1, 1);
    statement.setString(2, "first");
    statement.addBatch();
    statement.setInt(1, 2);
    statement.setString(2, "second");
    statement.addBatch();

    assertArrayEquals(new int[] {1, 3}, statement.executeBatch());

    List<BatchParameterSet> parameterSets = parameterSetsCaptor.getValue();
    assertEquals(2, parameterSets.size());
    assertEquals(1, parameterSets.get(0).getParameterBindings().get(1).value());
    assertEquals("first", parameterSets.get(0).getParameterBindings().get(2).value());
    assertEquals(2, parameterSets.get(1).getParameterBindings().get(1).value());
    assertEquals("second", parameterSets.get(1).getParameterBindings().get(2).value());
    verify(client, never()).supportsNativeParameterBatching(any());
    verify(client, never()).executeStatement(anyString(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void testExecuteStatementWithManyParameters() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, INTERPOLATED_INITIAL_STATEMENT);
    statement.setInt(1, 1);
    statement.setString(2, TEST_STRING);
    when(client.executeStatement(
            eq(INTERPOLATED_PROCESSED_STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    DatabricksResultSet newResultSet = (DatabricksResultSet) statement.executeQuery();
    assertFalse(statement.isClosed());
    assertEquals(resultSet, newResultSet);
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testExecuteStatementWithManyParametersAndSetBytes() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, INTERPOLATED_INITIAL_STATEMENT);
    statement.setInt(1, 1);
    statement.setBytes(2, new byte[] {0x01, 0x02, 0x03, 0x04});
    when(client.executeStatement(
            eq(INTERPOLATED_PROCESSED_STATEMENT_WITH_BYTES),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    DatabricksResultSet newResultSet = (DatabricksResultSet) statement.executeQuery();
    assertFalse(statement.isClosed());
    assertEquals(resultSet, newResultSet);
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testAllPurposeExecuteStatementWithManyParameters() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_CLUSTER_URL_WITH_MANY_PARAMETERS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, thriftClient);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, INTERPOLATED_INITIAL_STATEMENT);
    statement.setInt(1, 1);
    statement.setString(2, TEST_STRING);
    when(thriftClient.executeStatement(
            eq(INTERPOLATED_PROCESSED_STATEMENT),
            any(),
            any(HashMap.class),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    DatabricksResultSet newResultSet = (DatabricksResultSet) statement.executeQuery();
    assertFalse(statement.isClosed());
    assertEquals(resultSet, newResultSet);
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testExecuteUpdateStatement() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, UPDATE_STATEMENT);
    when(resultSet.getUpdateCount()).thenReturn(2L);
    when(client.executeStatement(
            eq(UPDATE_STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            eq(new HashMap<Integer, ImmutableSqlParameter>()),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    int updateCount = statement.executeUpdate();
    assertEquals(2, updateCount);
    assertFalse(statement.isClosed());
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testExecuteLargeUpdateStatement() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, UPDATE_STATEMENT);
    when(resultSet.getUpdateCount()).thenReturn(2L);
    when(client.executeStatement(
            eq(UPDATE_STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            eq(new HashMap<Integer, ImmutableSqlParameter>()),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    long updateCount = statement.executeLargeUpdate();
    assertEquals(2L, updateCount);
    assertFalse(statement.isClosed());
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testExecuteBatchStatement() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);
    // Setting to execute a batch of 4 statements
    for (int i = 1; i <= 4; i++) {
      statement.setLong(1, 100);
      statement.setShort(2, (short) 10);
      statement.setByte(3, (byte) 15);
      statement.setString(4, "value");
      statement.addBatch();
    }
    // Our implementation converts single INSERT to multi-row INSERT for batching
    String expectedMultiRowSQL =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)";
    when(client.executeStatement(
            eq(expectedMultiRowSQL),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient()
        .when(resultSet.getUpdateCount())
        .thenReturn(4L); // Multi-row INSERT returns total rows affected

    int[] expectedCountsResult = {1, 1, 1, 1};
    int[] updateCounts = statement.executeBatch();
    assertArrayEquals(expectedCountsResult, updateCounts);
    assertFalse(statement.isClosed());
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testGetMetaData_NoResultSet_NonSelectQuery_ReturnNull() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);
    // Setting to execute a batch of 4 statements
    for (int i = 1; i <= 4; i++) {
      statement.setLong(1, 100);
      statement.setShort(2, (short) 10);
      statement.setByte(3, (byte) 15);
      statement.setString(4, "value");
      statement.addBatch();
    }

    assertNull(statement.getMetaData());
  }

  @Test
  public void testGetMetaData_NoResultSet_CteDml_ReturnsNull() throws Exception {
    String cteInsert = "WITH source AS (SELECT 1 AS id) INSERT INTO target SELECT id FROM source";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, cteInsert);

    assertNull(statement.getMetaData());
    verify(client, never())
        .executeStatement(startsWith("DESCRIBE QUERY"), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void testGetMetaData_NoResultSet_CteQuery_UsesDescribeQuery() throws Exception {
    // Regression test for issue #1562: getMetaData() must return metadata for CTE (WITH ...)
    // queries before execution, matching the behavior of plain SELECT queries. Previously this
    // returned null because the guard only recognized queries literally starting with SELECT.
    String cteQuery = "WITH cte AS (SELECT * FROM sales) SELECT * FROM cte";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, cteQuery);

    // DESCRIBE QUERY returns one row per column: (col_name, data_type, ...)
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getString(1)).thenReturn("a", "b");
    when(resultSet.getString(2)).thenReturn("int", "string");
    when(client.executeStatement(
            eq("DESCRIBE QUERY " + cteQuery),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            any(),
            any()))
        .thenReturn(resultSet);

    ResultSetMetaData metaData = statement.getMetaData();
    assertNotNull(metaData);
    assertEquals(2, metaData.getColumnCount());
    assertEquals("a", metaData.getColumnName(1));
    assertEquals("b", metaData.getColumnName(2));
  }

  @Test
  public void testExecuteBatchStatementThrowsError() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);
    // Setting to execute a batch of 4 statements
    for (int i = 1; i <= 4; i++) {
      statement.setLong(1, 100);
      statement.setShort(2, (short) 10);
      statement.setByte(3, (byte) 15);
      statement.setString(4, "value");
      statement.addBatch();
    }

    // Our implementation batches all into one multi-row INSERT, so if it fails, all fail
    String expectedMultiRowSQL =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)";
    when(client.executeStatement(
            eq(expectedMultiRowSQL),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenThrow(new SQLException());

    DatabricksBatchUpdateException exception =
        assertThrows(DatabricksBatchUpdateException.class, statement::executeBatch);
    int[] updateCounts = exception.getUpdateCounts();
    assertEquals(4, updateCounts.length);
    // All statements should fail since they're batched into one multi-row INSERT
    for (int i = 0; i < 4; i++) {
      assertEquals(Statement.EXECUTE_FAILED, updateCounts[i]);
    }
  }

  @Test
  public void testExecuteLargeBatchStatement() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);
    // Setting to execute a batch of 4 statements
    for (int i = 1; i <= 4; i++) {
      statement.setLong(1, 100);
      statement.setShort(2, (short) 10);
      statement.setByte(3, (byte) 15);
      statement.setString(4, "value");
      statement.addBatch();
    }
    // Our implementation converts single INSERT to multi-row INSERT for batching
    String expectedMultiRowSQL =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)";
    when(client.executeStatement(
            eq(expectedMultiRowSQL),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient()
        .when(resultSet.getUpdateCount())
        .thenReturn(4L); // Multi-row INSERT returns total rows affected

    long[] expectedCountsResult = {1, 1, 1, 1};
    long[] updateCounts = statement.executeLargeBatch();
    assertArrayEquals(expectedCountsResult, updateCounts);
    assertFalse(statement.isClosed());
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testExecuteLargeBatchStatementThrowsError() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);
    // Setting to execute a batch of 4 statements
    for (int i = 1; i <= 4; i++) {
      statement.setLong(1, 100);
      statement.setShort(2, (short) 10);
      statement.setByte(3, (byte) 15);
      statement.setString(4, "value");
      statement.addBatch();
    }

    // Our implementation batches all into one multi-row INSERT, so if it fails, all fail
    String expectedMultiRowSQL =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)";
    when(client.executeStatement(
            eq(expectedMultiRowSQL),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenThrow(new SQLException());

    DatabricksBatchUpdateException exception =
        assertThrows(DatabricksBatchUpdateException.class, statement::executeLargeBatch);
    long[] updateCounts = exception.getLargeUpdateCounts();
    assertEquals(4, updateCounts.length);
    // All statements should fail since they're batched into one multi-row INSERT
    for (int i = 0; i < 4; i++) {
      assertEquals(Statement.EXECUTE_FAILED, updateCounts[i]);
    }
  }

  @Test
  public void testAddBatchSnapshotsMutableParameterValues() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, "INSERT INTO events (created_at) VALUES (?)");
    Timestamp timestamp = Timestamp.valueOf("2026-08-10 12:34:56.123456789");
    Timestamp expectedTimestamp = Timestamp.valueOf(timestamp.toString());

    statement.setTimestamp(1, timestamp);
    statement.addBatch();
    timestamp.setTime(0);

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<Integer, ImmutableSqlParameter>> parametersCaptor =
        ArgumentCaptor.forClass(Map.class);
    when(client.executeStatement(
            anyString(),
            eq(new Warehouse(WAREHOUSE_ID)),
            parametersCaptor.capture(),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    when(resultSet.getUpdateCount()).thenReturn(1L);

    assertArrayEquals(new int[] {1}, statement.executeBatch());
    Object snapshottedValue = parametersCaptor.getValue().get(1).value();
    assertEquals(expectedTimestamp, snapshottedValue);
    assertNotSame(timestamp, snapshottedValue);
  }

  @Test
  public void testExecuteBatchUsesSupportedNativeClient() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL + "EnableNativeBatching=1;", new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, thriftClient);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, "INSERT INTO target (id, name) VALUES (?, ?)");
    statement.setInt(1, 1);
    statement.setString(2, "first");
    statement.addBatch();
    statement.setInt(1, 2);
    statement.setString(2, "second");
    statement.addBatch();
    when(thriftClient.supportsNativeParameterBatching(any())).thenReturn(true);
    when(thriftClient.executeStatementBatch(
            anyString(),
            any(),
            any(),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement)))
        .thenReturn(resultSet);
    when(resultSet.getBatchUpdateCounts(2)).thenReturn(new long[] {1, 1});

    assertArrayEquals(new int[] {1, 1}, statement.executeBatch());

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<BatchParameterSet>> parameterSetsCaptor =
        ArgumentCaptor.forClass(List.class);
    verify(thriftClient)
        .executeStatementBatch(
            eq("INSERT INTO target (id, name) VALUES (?, ?)"),
            any(),
            parameterSetsCaptor.capture(),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement));
    assertEquals(2, parameterSetsCaptor.getValue().size());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testBatchPreservesTemporalSubclassesAndSnapshotIsolation(boolean nativeBatch)
      throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(
            JDBC_URL + "EnableNativeBatching=" + (nativeBatch ? "1" : "0") + ";", new Properties());
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(
            new DatabricksConnection(context, thriftClient),
            "INSERT INTO events (created_at, created_on) VALUES (?, ?)");
    Timestamp timestamp =
        new Timestamp(123456789L) {
          @Override
          public String toString() {
            return "custom timestamp " + getTime() + " " + getNanos();
          }
        };
    timestamp.setNanos(123456789);
    Date date =
        new Date(123456789L) {
          @Override
          public String toString() {
            return "custom date " + getTime();
          }
        };
    String timestampText = timestamp.toString();
    String dateText = date.toString();
    statement.setTimestamp(1, timestamp);
    statement.setDate(2, date);
    statement.addBatch();
    timestamp.setTime(0);
    timestamp.setNanos(987654321);
    date.setTime(0);

    Map<Integer, ImmutableSqlParameter> bindings;
    if (nativeBatch) {
      when(thriftClient.supportsNativeParameterBatching(any())).thenReturn(true);
      @SuppressWarnings("unchecked")
      ArgumentCaptor<List<BatchParameterSet>> captor = ArgumentCaptor.forClass(List.class);
      when(thriftClient.executeStatementBatch(
              anyString(), any(), captor.capture(), eq(StatementType.UPDATE), any(), eq(statement)))
          .thenReturn(resultSet);
      when(resultSet.getBatchUpdateCounts(1)).thenReturn(new long[] {1});
      assertArrayEquals(new int[] {1}, statement.executeBatch());
      bindings = captor.getValue().get(0).getParameterBindings();
    } else {
      @SuppressWarnings("unchecked")
      ArgumentCaptor<Map<Integer, ImmutableSqlParameter>> captor =
          ArgumentCaptor.forClass(Map.class);
      when(thriftClient.executeStatement(
              anyString(),
              any(),
              captor.capture(),
              eq(StatementType.UPDATE),
              any(),
              eq(statement),
              any()))
          .thenReturn(resultSet);
      when(resultSet.getUpdateCount()).thenReturn(1L);
      assertArrayEquals(new int[] {1}, statement.executeBatch());
      bindings = captor.getValue();
    }
    Object snapshotTimestamp = bindings.get(1).value();
    Object snapshotDate = bindings.get(2).value();
    assertNotSame(timestamp, snapshotTimestamp);
    assertNotSame(date, snapshotDate);
    assertEquals(timestamp.getClass(), snapshotTimestamp.getClass());
    assertEquals(date.getClass(), snapshotDate.getClass());
    assertEquals(123456789, ((Timestamp) snapshotTimestamp).getNanos());
    assertEquals(123456789L, ((Date) snapshotDate).getTime());
    for (ColumnInfoTypeName type : ColumnInfoTypeName.values()) {
      assertEquals(
          timestampText, DatabricksTypeUtil.getParameterValueString(type, snapshotTimestamp));
      assertEquals(dateText, DatabricksTypeUtil.getParameterValueString(type, snapshotDate));
    }
  }

  @ParameterizedTest
  @CsvSource({"UTC,-0100-01-02 03:04:05.123456", "GMT+05:45,-0100-01-01 21:19:05.123456"})
  void testSetTimestampWithCalendarPreservesEra(String zone, String expected) throws Exception {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      Calendar source = new GregorianCalendar();
      source.clear();
      source.set(Calendar.ERA, GregorianCalendar.BC);
      source.set(101, Calendar.JANUARY, 2, 3, 4, 5);
      Timestamp timestamp = new Timestamp(source.getTimeInMillis());
      timestamp.setNanos(123456000);
      Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone(zone));
      Calendar unchanged = (Calendar) calendar.clone();
      IDatabricksConnectionContext context =
          DatabricksConnectionContext.parse(JDBC_URL, new Properties());
      DatabricksPreparedStatement statement =
          new DatabricksPreparedStatement(new DatabricksConnection(context, client), "SELECT ?");

      statement.setTimestamp(1, timestamp, calendar);

      DatabricksParameterMetaData metadata =
          (DatabricksParameterMetaData) statement.getParameterMetaData();
      assertEquals(
          expected,
          DatabricksTypeUtil.getParameterValueString(
              ColumnInfoTypeName.TIMESTAMP, metadata.getParameterBindings().get(1).value()));
      assertEquals(unchanged, calendar);
      assertEquals(123456000, timestamp.getNanos());
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @Test
  public void testExecuteBatchThrowsResultErrorWhenNativeCountsCannotBeRead() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL + "EnableNativeBatching=1;", new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, thriftClient);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, "INSERT INTO target (id) VALUES (?)");
    statement.setInt(1, 1);
    statement.addBatch();
    when(thriftClient.supportsNativeParameterBatching(any())).thenReturn(true);
    when(thriftClient.executeStatementBatch(
            anyString(),
            any(),
            any(),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement)))
        .thenReturn(resultSet);
    SQLException countError = new SQLException("Missing update-count column", "RESULT_SET_ERROR");
    when(resultSet.getBatchUpdateCounts(1)).thenThrow(countError);

    NativeBatchResultException exception =
        assertThrows(NativeBatchResultException.class, statement::executeBatch);

    assertEquals("RESULT_SET_ERROR", exception.getSQLState());
    assertSame(countError, exception.getCause());
    assertTrue(exception.getMessage().contains("Inserted rows may already be committed"));
    assertArrayEquals(new int[0], statement.executeBatch());
    verify(thriftClient, times(1))
        .executeStatementBatch(
            anyString(),
            any(),
            any(),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement));
  }

  public static ImmutableSqlParameter getSqlParam(
      int parameterIndex, Object x, String databricksType) {
    return ImmutableSqlParameter.builder()
        .type(DatabricksTypeUtil.getColumnInfoType(databricksType))
        .value(x)
        .cardinal(parameterIndex)
        .build();
  }

  @Test
  public void testSetBoolean() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setBoolean(1, true));
  }

  @Test
  public void testSetByte() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setByte(1, (byte) 1));
  }

  @Test
  public void testSetShort() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setShort(1, (short) 1));
  }

  @Test
  public void testSetInt() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setInt(1, 1));
  }

  @Test
  public void testSetLong() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setLong(1, 1L));
  }

  @Test
  public void testSetFloat() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setFloat(1, 1.0f));
  }

  @Test
  public void testSetDouble() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setDouble(1, 1.0));
  }

  @Test
  public void testSetBigDecimal() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setBigDecimal(1, BigDecimal.ONE));
  }

  public static Stream<Arguments> decimalBindings() {
    LongAdder longAdder = new LongAdder();
    longAdder.add(9007199254740993L);
    DoubleAdder doubleAdder = new DoubleAdder();
    doubleAdder.add(123.45d);
    return Stream.of(
            new Object[] {"123.45", "123.45", "DECIMAL(5,2)"},
            new Object[] {123.45d, "123.45", "DECIMAL(5,2)"},
            new Object[] {0.5f, "0.5", "DECIMAL(1,1)"},
            new Object[] {0.1f, "0.1", "DECIMAL(1,1)"},
            new Object[] {123.45f, "123.45", "DECIMAL(5,2)"},
            new Object[] {123L, "123", "DECIMAL(3,0)"},
            new Object[] {(byte) 123, "123", "DECIMAL(3,0)"},
            new Object[] {(short) 123, "123", "DECIMAL(3,0)"},
            new Object[] {123, "123", "DECIMAL(3,0)"},
            new Object[] {new AtomicInteger(123), "123", "DECIMAL(3,0)"},
            new Object[] {new AtomicLong(9007199254740993L), "9007199254740993", "DECIMAL(16,0)"},
            new Object[] {longAdder, "9007199254740993", "DECIMAL(16,0)"},
            new Object[] {
              new LongAccumulator(Long::sum, 9007199254740993L), "9007199254740993", "DECIMAL(16,0)"
            },
            new Object[] {doubleAdder, "123.45", "DECIMAL(5,2)"},
            new Object[] {new DoubleAccumulator(Double::sum, 123.45d), "123.45", "DECIMAL(5,2)"},
            new Object[] {new FractionLikeNumber(), "0.5", "DECIMAL(1,1)"},
            new Object[] {UnsignedLong.MAX_VALUE, "18446744073709551615", "DECIMAL(20,0)"},
            new Object[] {9007199254740993L, "9007199254740993", "DECIMAL(16,0)"},
            new Object[] {Long.MAX_VALUE, "9223372036854775807", "DECIMAL(19,0)"},
            new Object[] {
              new BigInteger("12345678901234567890"), "12345678901234567890", "DECIMAL(20,0)"
            },
            new Object[] {"-0.0000001", "-0.0000001", "DECIMAL(7,7)"},
            new Object[] {new BigDecimal("-0.0000001"), "-0.0000001", "DECIMAL(7,7)"},
            new Object[] {" 123.4500 ", "123.4500", "DECIMAL(7,4)"},
            new Object[] {"1e-7", "0.0000001", "DECIMAL(7,7)"},
            new Object[] {"1E+3", "1000", "DECIMAL(4,0)"},
            new Object[] {"0.0000000", "0.0000000", "DECIMAL(7,7)"},
            new Object[] {new BigDecimal("123.4567"), "123.4567", "DECIMAL(7,4)"},
            new Object[] {
              "1." + String.join("", Collections.nCopies(39, "0")),
              "1." + String.join("", Collections.nCopies(37, "0")),
              "DECIMAL(38,37)"
            },
            new Object[] {
              "1.1" + String.join("", Collections.nCopies(36, "0")),
              "1.1" + String.join("", Collections.nCopies(36, "0")),
              "DECIMAL(38,37)"
            },
            new Object[] {
              "1.1" + String.join("", Collections.nCopies(37, "0")),
              "1.1" + String.join("", Collections.nCopies(36, "0")),
              "DECIMAL(38,37)"
            },
            new Object[] {
              "5." + String.join("", Collections.nCopies(50, "0")),
              "5." + String.join("", Collections.nCopies(37, "0")),
              "DECIMAL(38,37)"
            },
            new Object[] {
              "1e37", "1" + String.join("", Collections.nCopies(37, "0")), "DECIMAL(38,0)"
            },
            new Object[] {
              "1e-38", "0." + String.join("", Collections.nCopies(37, "0")) + "1", "DECIMAL(38,38)"
            },
            new Object[] {"0e-999999999", "0", "DECIMAL(1,0)"},
            new Object[] {"0E+38", "0", "DECIMAL(1,0)"},
            new Object[] {"-0E+38", "0", "DECIMAL(1,0)"},
            new Object[] {"0E+2147483647", "0", "DECIMAL(1,0)"},
            new Object[] {new BigDecimal(BigInteger.ZERO, Integer.MIN_VALUE), "0", "DECIMAL(1,0)"},
            new Object[] {new BigDecimal("1E+3"), "1000", "DECIMAL(4,0)"})
        .flatMap(
            binding ->
                Stream.of(Types.DECIMAL, Types.NUMERIC)
                    .map(type -> Arguments.of(binding[0], type, binding[1], binding[2])));
  }

  @ParameterizedTest
  @MethodSource("decimalBindings")
  void testSetObjectDecimalPreservesValue(
      Object value, int targetType, String expectedValue, String expectedType) throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    statement.setObject(1, value, targetType);
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    Object boundValue = metadata.getParameterBindings().get(1).value();
    assertInstanceOf(BigDecimal.class, boundValue);
    assertEquals(expectedValue, ((BigDecimal) boundValue).toPlainString());
    assertEquals(expectedType, DatabricksTypeUtil.getDecimalTypeString((BigDecimal) boundValue));
    statement.setObject(1, value, JDBCType.valueOf(targetType));
    assertEquals(boundValue, metadata.getParameterBindings().get(1).value());
    assertEquals(
        boundValue,
        BatchParameterSet.from(metadata.getParameterBindings()).getParameters().get(0).value());
  }

  @ParameterizedTest
  @MethodSource("invalidDecimalBindings")
  void testSetObjectDecimalRejectsInvalidNumber(Object value, int targetType) throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    statement.setObject(1, new BigDecimal("123.45"), targetType);
    DatabricksSQLException exception =
        assertThrows(DatabricksSQLException.class, () -> statement.setObject(1, value, targetType));
    assertEquals(DatabricksDriverErrorCode.INPUT_VALIDATION_ERROR.name(), exception.getSQLState());
    assertEquals(
        DatabricksDriverErrorCode.INPUT_VALIDATION_ERROR.getCode(), exception.getErrorCode());
    assertEquals(1015, exception.getErrorCode());
    assertInstanceOf(NumberFormatException.class, exception.getCause());
    assertEquals(
        "Invalid DECIMAL/NUMERIC value for parameter 1; expected a finite decimal with precision and scale at most 38",
        exception.getMessage());
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    assertEquals(new BigDecimal("123.45"), metadata.getParameterBindings().get(1).value());
  }

  static Stream<Arguments> invalidDecimalBindings() {
    return Stream.of("abc", "", " ", Double.NaN, Double.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY)
        .flatMap(
            value ->
                Stream.of(Types.DECIMAL, Types.NUMERIC).map(type -> Arguments.of(value, type)));
  }

  @ParameterizedTest
  @MethodSource("decimalNumberBindings")
  void testSetObjectDecimalWithExplicitScalePreservesNumber(
      Object value, int targetType, String expectedValue, String expectedType) throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    BigDecimal expected = new BigDecimal(expectedValue);
    statement.setObject(1, value, targetType, expected.scale());
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    assertEquals(expected, metadata.getParameterBindings().get(1).value());
    assertEquals(expectedType, DatabricksTypeUtil.getDecimalTypeString(expected));
    statement.setObject(1, value, JDBCType.valueOf(targetType), expected.scale());
    assertEquals(expected, metadata.getParameterBindings().get(1).value());
  }

  static Stream<Arguments> decimalNumberBindings() {
    return Stream.concat(
        decimalBindings().filter(binding -> binding.get()[0] instanceof Number),
        Stream.of(
            Arguments.of(new FractionLikeNumber(), Types.DECIMAL, "0.50", "DECIMAL(2,2)"),
            Arguments.of(2.565d, Types.DECIMAL, "2.57", "DECIMAL(3,2)"),
            Arguments.of(-2.565d, Types.NUMERIC, "-2.57", "DECIMAL(3,2)")));
  }

  @ParameterizedTest
  @ValueSource(ints = {Types.DECIMAL, Types.NUMERIC})
  void testLongZeroPaddedDecimalBindsQuickly(int targetType) throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    statement.setObject(1, "1", targetType);
    String padded = "1." + String.join("", Collections.nCopies(25000, "0"));
    assertTimeoutPreemptively(
        Duration.ofSeconds(2), () -> statement.setObject(1, padded, targetType));
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    assertEquals(BigDecimal.ONE.setScale(37), metadata.getParameterBindings().get(1).value());
    for (String invalid : new String[] {padded + "1", padded.replace(".", "")}) {
      DatabricksSQLException exception =
          assertTimeoutPreemptively(
              Duration.ofSeconds(2),
              () ->
                  assertThrows(
                      DatabricksSQLException.class,
                      () -> statement.setObject(1, invalid, targetType)));
      assertEquals("INPUT_VALIDATION_ERROR", exception.getSQLState());
      assertEquals(1015, exception.getErrorCode());
      assertEquals(BigDecimal.ONE.setScale(37), metadata.getParameterBindings().get(1).value());
    }
  }

  @ParameterizedTest
  @MethodSource("outOfRangeExplicitDecimalScales")
  void testExplicitDecimalRejectsOutOfRangeScale(int targetType, int scale) throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    DatabricksSQLException exception =
        assertTimeoutPreemptively(
            Duration.ofSeconds(2),
            () ->
                assertThrows(
                    DatabricksSQLException.class,
                    () -> statement.setObject(1, 123.4d, targetType, scale)));
    assertEquals("INPUT_VALIDATION_ERROR", exception.getSQLState());
    assertEquals(1015, exception.getErrorCode());
  }

  static Stream<Arguments> outOfRangeExplicitDecimalScales() {
    return Stream.of(Types.DECIMAL, Types.NUMERIC)
        .flatMap(type -> Stream.of(-39, 39).map(scale -> Arguments.of(type, scale)));
  }

  @ParameterizedTest
  @MethodSource("explicitDecimalBoundsCases")
  void testExplicitDecimalBoundsPreserveRounding(
      Object value, int targetType, int scale, String expectedValue) throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    statement.setObject(1, new BigDecimal("123.45"), targetType);
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    Object previousBinding = metadata.getParameterBindings().get(1);
    assertTimeoutPreemptively(
        Duration.ofSeconds(2),
        () -> {
          if (expectedValue == null) {
            DatabricksSQLException exception =
                assertThrows(
                    DatabricksSQLException.class,
                    () -> statement.setObject(1, value, targetType, scale));
            assertEquals("INPUT_VALIDATION_ERROR", exception.getSQLState());
            assertEquals(1015, exception.getErrorCode());
            assertTrue(exception.getMessage().contains("parameter 1"));
            assertSame(previousBinding, metadata.getParameterBindings().get(1));
            DatabricksSQLException jdbcTypeException =
                assertThrows(
                    DatabricksSQLException.class,
                    () -> statement.setObject(1, value, JDBCType.valueOf(targetType), scale));
            assertEquals("INPUT_VALIDATION_ERROR", jdbcTypeException.getSQLState());
            assertEquals(1015, jdbcTypeException.getErrorCode());
            assertTrue(jdbcTypeException.getMessage().contains("parameter 1"));
            assertSame(previousBinding, metadata.getParameterBindings().get(1));
          } else {
            statement.setObject(1, value, targetType, scale);
            assertEquals(
                new BigDecimal(expectedValue), metadata.getParameterBindings().get(1).value());
            statement.setObject(1, value, JDBCType.valueOf(targetType), scale);
            assertEquals(
                new BigDecimal(expectedValue), metadata.getParameterBindings().get(1).value());
          }
        });
  }

  static Stream<Arguments> explicitDecimalBoundsCases() {
    String nines36 = String.join("", Collections.nCopies(36, "9"));
    return Stream.of(
            new Object[] {new BigDecimal(nines36 + "99.9"), 0, null},
            new Object[] {new BigDecimal("-" + nines36 + "99.9"), 0, null},
            new Object[] {new BigDecimal(nines36 + "9.999"), 2, null},
            new Object[] {new BigDecimal("1" + nines36 + ".25"), 2, null},
            new Object[] {new BigDecimal(nines36 + "99.4"), 0, nines36 + "99"},
            new Object[] {new BigDecimal(nines36 + ".994"), 2, nines36 + ".99"},
            new Object[] {new ExponentNumber(), 2, null},
            new Object[] {new BigDecimal("1E+1000000000"), 2, null},
            new Object[] {new BigDecimal("1E-1000000000"), 2, "0.00"},
            new Object[] {
              new BigDecimal("1.235" + String.join("", Collections.nCopies(97, "0"))), 2, "1.24"
            },
            new Object[] {123.4d, -1, "1.2E+2"},
            new Object[] {new BigDecimal("0.005"), 2, "0.01"},
            new Object[] {new BigDecimal("-0.005"), 2, "-0.01"},
            new Object[] {new BigDecimal(BigInteger.ZERO, Integer.MIN_VALUE), 2, "0.00"},
            new Object[] {new BigDecimal("1E+38"), 0, null})
        .flatMap(
            input ->
                Stream.of(Types.DECIMAL, Types.NUMERIC)
                    .map(type -> Arguments.of(input[0], type, input[1], input[2])));
  }

  private static final class FractionLikeNumber extends Number {
    @Override
    public int intValue() {
      return 0;
    }

    @Override
    public long longValue() {
      return 0;
    }

    @Override
    public float floatValue() {
      return 0.5f;
    }

    @Override
    public double doubleValue() {
      return 0.5d;
    }

    @Override
    public String toString() {
      return "1/2";
    }
  }

  private static final class ExponentNumber extends Number {
    @Override
    public int intValue() {
      return Integer.MAX_VALUE;
    }

    @Override
    public long longValue() {
      return Long.MAX_VALUE;
    }

    @Override
    public float floatValue() {
      return Float.POSITIVE_INFINITY;
    }

    @Override
    public double doubleValue() {
      return Double.POSITIVE_INFINITY;
    }

    @Override
    public String toString() {
      return "1e1000000000";
    }
  }

  @ParameterizedTest
  @MethodSource("unrepresentableDecimalBindings")
  void testSetObjectDecimalRejectsUnrepresentableValue(Object value, int targetType)
      throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    statement.setObject(1, "123.45", targetType);
    DatabricksSQLException exception =
        assertTimeoutPreemptively(
            Duration.ofSeconds(2),
            () ->
                assertThrows(
                    DatabricksSQLException.class, () -> statement.setObject(1, value, targetType)));
    assertEquals("INPUT_VALIDATION_ERROR", exception.getSQLState());
    assertEquals(1015, exception.getErrorCode());
    assertInstanceOf(ArithmeticException.class, exception.getCause());
    assertTrue(exception.getMessage().contains("parameter 1"));
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    assertEquals(new BigDecimal("123.45"), metadata.getParameterBindings().get(1).value());
  }

  static Stream<Arguments> unrepresentableDecimalBindings() {
    return Stream.of(
            "1e2000000000",
            "1e2147483647",
            "1e100000000",
            "1e-999999999",
            "1e38",
            "1e-39",
            1e-40d,
            new ExponentNumber(),
            new BigDecimal("1e-999999999"),
            new BigDecimal(BigInteger.TEN, Integer.MIN_VALUE))
        .flatMap(
            value ->
                Stream.of(Types.DECIMAL, Types.NUMERIC).map(type -> Arguments.of(value, type)));
  }

  public static Stream<Arguments> decimalWireBindings() {
    Stream<Arguments> inferred =
        decimalBindings()
            .map(
                binding -> {
                  Object[] values = binding.get();
                  return Arguments.of(values[0], values[1], values[2], values[3], false);
                });
    Stream<Arguments> explicit =
        Stream.of(
                new Object[] {new BigDecimal("1E+3"), "1000", "DECIMAL(4,0)"},
                new Object[] {new BigDecimal("100.00").stripTrailingZeros(), "100", "DECIMAL(3,0)"},
                new Object[] {
                  unexpandableDecimal("1e2000000000"), "1E+2000000000", "DECIMAL(1,-2000000000)"
                },
                new Object[] {
                  unexpandableDecimal("1e100000000"), "1E+100000000", "DECIMAL(1,-100000000)"
                },
                new Object[] {
                  unexpandableDecimal("1e2147483647"), "1E+2147483647", "DECIMAL(1,-2147483647)"
                },
                new Object[] {
                  unexpandableDecimal("1e-999999999"),
                  "1E-999999999",
                  "DECIMAL(999999999,999999999)"
                },
                new Object[] {
                  unexpandableDecimal("1." + String.join("", Collections.nCopies(39, "0"))),
                  "1." + String.join("", Collections.nCopies(39, "0")),
                  "DECIMAL(40,39)"
                })
            .map(binding -> Arguments.of(binding[0], Types.DECIMAL, binding[1], binding[2], true));
    return Stream.concat(inferred, explicit);
  }

  private static BigDecimal unexpandableDecimal(String value) {
    return new BigDecimal(value) {
      @Override
      public BigDecimal setScale(int scale) {
        throw new AssertionError("Out-of-range decimal must not be expanded");
      }

      @Override
      public String toPlainString() {
        throw new AssertionError("Out-of-range decimal must not be expanded");
      }
    };
  }

  @ParameterizedTest
  @ValueSource(ints = {Types.DECIMAL, Types.NUMERIC})
  void testExplicitScaleDecimalStringRejectionIsUnchanged(int targetType) throws SQLException {
    setupMocks();
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class, () -> statement.setObject(1, "123.45", targetType, 2));
    assertEquals("Invalid object type for DECIMAL/NUMERIC", exception.getMessage());
    assertEquals("INVALID_STATE", exception.getSQLState());
    assertEquals(0, exception.getErrorCode());
  }

  @Test
  void testInterpolatedDecimalStringIsUnchanged() throws SQLException {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());
    when(connection.getConnectionContext()).thenReturn(context);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    statement.setObject(1, "123.45", Types.DECIMAL);
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    assertEquals(
        "SELECT '123.45'",
        com.databricks.jdbc.common.util.SQLInterpolator.interpolateSQL(
            "SELECT ?", metadata.getParameterBindings()));
  }

  @ParameterizedTest
  @MethodSource("interpolatedExplicitDecimalBindings")
  void testInterpolatedExplicitDecimalPreservesRounding(
      BigDecimal value, int scale, String expectedLiteral, int targetType) throws SQLException {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());
    DatabricksConnection interpolatedConnection = new DatabricksConnection(context, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(interpolatedConnection, "SELECT ?");
    when(client.executeStatement(
            eq("SELECT " + expectedLiteral),
            eq(new Warehouse(WAREHOUSE_ID)),
            eq(Collections.emptyMap()),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    statement.setObject(1, value, targetType, scale);
    assertSame(resultSet, statement.executeQuery());
    statement.setObject(1, value, JDBCType.valueOf(targetType), scale);
    assertSame(resultSet, statement.executeQuery());
  }

  static Stream<Arguments> interpolatedExplicitDecimalBindings() {
    return Stream.of(
            new Object[] {BigDecimal.ONE, -38, "0E+38"},
            new Object[] {BigDecimal.ZERO, 39, "0E-39"},
            new Object[] {
              new BigDecimal("99999999999999999999999999999999999999.5"),
              0,
              "100000000000000000000000000000000000000"
            },
            new Object[] {BigDecimal.ONE, 39, "1." + String.join("", Collections.nCopies(39, "0"))},
            new Object[] {BigDecimal.ONE, -39, "0E+39"},
            new Object[] {new BigDecimal("1E-1000000000"), 2, "0.00"},
            new Object[] {new BigDecimal("1E+1000000000"), -1000000000, "1E+1000000000"},
            new Object[] {new BigDecimal("0E+1000000000"), 2, "0.00"},
            new Object[] {BigDecimal.ONE, Integer.MIN_VALUE, "0E+2147483648"},
            new Object[] {BigDecimal.ZERO, Integer.MAX_VALUE, "0E-2147483647"},
            new Object[] {BigDecimal.ZERO, Integer.MIN_VALUE, "0E+2147483648"})
        .flatMap(
            binding ->
                Stream.of(Types.DECIMAL, Types.NUMERIC)
                    .map(type -> Arguments.of(binding[0], binding[1], binding[2], type)));
  }

  @ParameterizedTest
  @ValueSource(ints = {Types.DECIMAL, Types.NUMERIC})
  void testInterpolatedExplicitDecimalRejectsEnormousExpansion(int targetType) throws SQLException {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());
    when(connection.getConnectionContext()).thenReturn(context);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    statement.setObject(1, BigDecimal.ONE, targetType, 2);
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    Object previousBinding = metadata.getParameterBindings().get(1);
    for (boolean useJdbcType : new boolean[] {false, true}) {
      DatabricksSQLException exception =
          assertTimeoutPreemptively(
              Duration.ofSeconds(2),
              () ->
                  assertThrows(
                      DatabricksSQLException.class,
                      () -> {
                        if (useJdbcType) {
                          statement.setObject(
                              1, new BigDecimal("1E+1000000000"), JDBCType.valueOf(targetType), 2);
                        } else {
                          statement.setObject(1, new BigDecimal("1E+1000000000"), targetType, 2);
                        }
                      }));
      assertEquals("INPUT_VALIDATION_ERROR", exception.getSQLState());
      assertEquals(1015, exception.getErrorCode());
      assertTrue(exception.getMessage().contains("parameter 1"));
      assertSame(previousBinding, metadata.getParameterBindings().get(1));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {Types.DECIMAL, Types.NUMERIC})
  void testInterpolatedExplicitDecimalExpansionLimit(int targetType) throws SQLException {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());
    when(connection.getConnectionContext()).thenReturn(context);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, "SELECT ?");
    DatabricksParameterMetaData metadata =
        (DatabricksParameterMetaData) statement.getParameterMetaData();
    for (boolean useJdbcType : new boolean[] {false, true}) {
      if (useJdbcType) {
        statement.setObject(1, BigDecimal.ONE, JDBCType.valueOf(targetType), 9999);
      } else {
        statement.setObject(1, BigDecimal.ONE, targetType, 9999);
      }
      BigDecimal bound = (BigDecimal) metadata.getParameterBindings().get(1).value();
      assertEquals(10000, bound.precision());
      assertEquals(9999, bound.scale());
      DatabricksSQLException exception =
          assertThrows(
              DatabricksSQLException.class,
              () -> {
                if (useJdbcType) {
                  statement.setObject(1, BigDecimal.ONE, JDBCType.valueOf(targetType), 10000);
                } else {
                  statement.setObject(1, BigDecimal.ONE, targetType, 10000);
                }
              });
      assertEquals("INPUT_VALIDATION_ERROR", exception.getSQLState());
      assertEquals(1015, exception.getErrorCode());
      assertTrue(exception.getMessage().contains("parameter 1"));
      assertSame(bound, metadata.getParameterBindings().get(1).value());
    }
  }

  @Test
  public void testSetString() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setString(1, "test"));
  }

  @Test
  public void testSetDate() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setDate(1, new Date(System.currentTimeMillis())));
  }

  @Test
  public void testSetObject() throws SQLException {
    setupMocks();

    // setObject(int parameterIndex, Object x, int targetSqlType)
    // setObject(int parameterIndex, Object x)
    // setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength)

    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(() -> preparedStatement.setObject(1, 1, DECIMAL));
    assertDoesNotThrow(() -> preparedStatement.setObject(1, 1, Types.INTEGER, 1));
    assertDoesNotThrow(() -> preparedStatement.setObject(1, 1, Types.INTEGER));
    assertEquals(Types.INTEGER, preparedStatement.getParameterMetaData().getParameterType(1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setObject(1, 1, Types.ROWID)); // Unsupported type

    assertDoesNotThrow(() -> preparedStatement.setObject(1, "1"));
    assertEquals(Types.VARCHAR, preparedStatement.getParameterMetaData().getParameterType(1));

    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () ->
            preparedStatement.setObject(
                1, new Time(System.currentTimeMillis()))); // Unsupported type

    assertDoesNotThrow(() -> preparedStatement.setObject(1, 2.567, Types.DECIMAL, 2));
    assertEquals(Types.DECIMAL, preparedStatement.getParameterMetaData().getParameterType(1));
  }

  @Test
  public void testSetDateWithCalendar() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    Date date = new Date(System.currentTimeMillis());
    Calendar cal = Calendar.getInstance();
    assertDoesNotThrow(() -> preparedStatement.setDate(1, date, cal));
  }

  @Test
  public void testSetTimestamp() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(
        () -> preparedStatement.setTimestamp(1, new Timestamp(System.currentTimeMillis())));
  }

  @Test
  public void testSetTimestampWithCalendar() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(
        () ->
            preparedStatement.setTimestamp(
                1, new Timestamp(System.currentTimeMillis()), Calendar.getInstance()));
  }

  @Test
  public void testSetTimestampWithNullCalendar() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    assertDoesNotThrow(
        () -> preparedStatement.setTimestamp(1, new Timestamp(System.currentTimeMillis()), null));
  }

  @Test
  public void testSetAsciiStream() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    byte[] bytes = {0x01, 0x02, 0x03, 0x04};
    InputStream asciiStream = new ByteArrayInputStream(bytes);

    assertDoesNotThrow(() -> preparedStatement.setAsciiStream(1, asciiStream, bytes.length));
  }

  @Test
  public void testSetAsciiStreamWithLong() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    byte[] bytes = {0x01, 0x02, 0x03, 0x04};
    InputStream asciiStream = new ByteArrayInputStream(bytes);

    assertDoesNotThrow(() -> preparedStatement.setAsciiStream(1, asciiStream, (long) bytes.length));
  }

  @Test
  public void testSetCharacterStream() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    String originalString = "Hello, World!";
    Reader characterStream = new StringReader(originalString);

    assertDoesNotThrow(
        () -> preparedStatement.setCharacterStream(1, characterStream, originalString.length()));
  }

  @Test
  public void testSetCharacterStreamWithLong() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    String originalString = "Hello, World!";
    Reader characterStream = new StringReader(originalString);

    assertDoesNotThrow(
        () ->
            preparedStatement.setCharacterStream(
                1, characterStream, (long) originalString.length()));
  }

  @Test
  public void testSetAsciiStreamWithoutLength() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    byte[] bytes = "Hello, World!".getBytes(StandardCharsets.US_ASCII);
    InputStream asciiStream = new ByteArrayInputStream(bytes);

    assertDoesNotThrow(() -> preparedStatement.setAsciiStream(1, asciiStream));
  }

  @Test
  public void testSetBytes() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    byte[] bytes = {0x01, 0x02, 0x03, 0x04};

    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBytes(1, bytes));

    DatabricksConnectionContext connectionContext = mock(DatabricksConnectionContext.class);
    when(connection.getConnectionContext()).thenReturn(connectionContext);
    when(connectionContext.supportManyParameters()).thenReturn(true);

    DatabricksPreparedStatement preparedStatementWithManyParameters =
        new DatabricksPreparedStatement(connection, STATEMENT);

    assertDoesNotThrow(() -> preparedStatementWithManyParameters.setBytes(1, bytes));
  }

  @Test
  public void testSetCharacterStreamWithoutLength() throws DatabricksSQLException {
    setupMocks();
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);

    String originalString = "Hello, World!";
    Reader characterStream = new StringReader(originalString);

    assertDoesNotThrow(() -> preparedStatement.setCharacterStream(1, characterStream));
  }

  @Test
  public void testExecuteLargeBatchWithParameterChunking() throws Exception {
    // Test scenario that would exceed the 256 parameter limit and verify chunking works
    // 5 columns × 60 rows = 300 parameters (exceeds 256 limit)
    // Should be split into chunks: 51 rows + 9 rows (51 = 255/5, leaving 1 parameter short for
    // safety)

    String largeBatchStatement =
        "INSERT INTO products (id, name, price, category, description) VALUES (?, ?, ?, ?, ?)";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, largeBatchStatement);

    // Add 60 batches (5 columns each = 300 total parameters)
    int totalBatches = 60;
    for (int i = 1; i <= totalBatches; i++) {
      statement.setInt(1, i); // id
      statement.setString(2, "Product " + i); // name
      statement.setBigDecimal(3, new BigDecimal("19.99")); // price
      statement.setString(4, "Category " + (i % 5)); // category
      statement.setString(5, "Description for product " + i); // description
      statement.addBatch();
    }

    // Mock client to verify chunking behavior
    // With 5 columns, max rows per chunk = 256/5 = 51 rows
    // So 60 total rows should be split into 2 chunks: 51 + 9
    when(client.executeStatement(
            any(String.class), // SQL will vary based on chunk size
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient()
        .when(resultSet.getUpdateCount())
        .thenReturn(51L) // First chunk: 51 rows
        .thenReturn(9L); // Second chunk: 9 rows

    long[] updateCounts = statement.executeLargeBatch();

    // Verify results
    assertEquals(totalBatches, updateCounts.length);

    // All update counts should be 1 (each row affects 1 row)
    for (int i = 0; i < totalBatches; i++) {
      assertEquals(1, updateCounts[i], "Update count for batch " + i + " should be 1");
    }

    assertFalse(statement.isClosed());
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testExecuteLargeBatchWithManyColumnsChunking() throws Exception {
    // Test edge case with very wide table that forces 1 row per chunk
    // 300 columns would result in 0 rows per chunk calculation, should default to 1

    StringBuilder largeSqlBuilder = new StringBuilder("INSERT INTO wide_table (");
    StringBuilder valuesBuilder = new StringBuilder("(");

    // Create SQL with 300 columns
    int columnCount = 300;
    for (int i = 1; i <= columnCount; i++) {
      if (i > 1) {
        largeSqlBuilder.append(", ");
        valuesBuilder.append(", ");
      }
      largeSqlBuilder.append("col").append(i);
      valuesBuilder.append("?");
    }
    largeSqlBuilder.append(") VALUES ").append(valuesBuilder).append(")");

    String wideTableStatement = largeSqlBuilder.toString();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, wideTableStatement);

    // Add 3 batches - each should be executed separately due to parameter limit
    int totalBatches = 3;
    for (int batchNum = 1; batchNum <= totalBatches; batchNum++) {
      // Set all 300 parameters for this batch
      for (int col = 1; col <= columnCount; col++) {
        statement.setString(col, "value_" + batchNum + "_" + col);
      }
      statement.addBatch();
    }

    // Mock client - each batch should be executed individually due to parameter limit
    when(client.executeStatement(
            any(String.class),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient().when(resultSet.getUpdateCount()).thenReturn(1L); // Each execution affects 1 row

    long[] updateCounts = statement.executeLargeBatch();

    // Verify results
    assertEquals(totalBatches, updateCounts.length);
    for (int i = 0; i < totalBatches; i++) {
      assertEquals(1, updateCounts[i], "Update count for batch " + i + " should be 1");
    }

    assertFalse(statement.isClosed());
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  public void testExecuteLargeBatchParameterChunkingOptimization() throws Exception {
    // Test that we're actually getting the chunking optimization vs individual execution
    // Use a 2-column table with 200 rows = 400 parameters (exceeds 256 limit)
    // Should be chunked into: 128 rows + 72 rows (128 = 256/2)

    String simpleStatement = "INSERT INTO users (id, name) VALUES (?, ?)";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, simpleStatement);

    // Add 200 batches (2 columns each = 400 total parameters)
    int totalBatches = 200;
    for (int i = 1; i <= totalBatches; i++) {
      statement.setInt(1, i);
      statement.setString(2, "User " + i);
      statement.addBatch();
    }

    // Mock the client to capture the generated SQL
    when(client.executeStatement(
            any(String.class),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient()
        .when(resultSet.getUpdateCount())
        .thenReturn(128L)
        .thenReturn(72L); // Two chunks: 128 + 72

    long[] updateCounts = statement.executeLargeBatch();

    // Verify results
    assertEquals(totalBatches, updateCounts.length);
    for (int i = 0; i < totalBatches; i++) {
      assertEquals(1, updateCounts[i], "Update count for batch " + i + " should be 1");
    }

    assertFalse(statement.isClosed());
    statement.close();
    assertTrue(statement.isClosed());
  }

  @Test
  void testUnsupportedMethods() throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement preparedStatement =
        new DatabricksPreparedStatement(connection, STATEMENT);
    // Unsupported methods
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> preparedStatement.setArray(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBlob(1, (Blob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setClob(1, (Clob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> preparedStatement.setRef(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> preparedStatement.setURL(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> preparedStatement.setRowId(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setNString(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setNCharacterStream(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setNClob(1, (NClob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setClob(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBlob(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setNClob(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setSQLXML(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBinaryStream(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBinaryStream(1, InputStream.nullInputStream(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBinaryStream(1, InputStream.nullInputStream(), 1L));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBinaryStream(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setNCharacterStream(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setUnicodeStream(1, InputStream.nullInputStream(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setClob(1, Reader.nullReader()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setBlob(1, InputStream.nullInputStream()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setNClob(1, Reader.nullReader()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> preparedStatement.setTime(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> preparedStatement.setTime(1, null, null));
    assertThrows(
        DatabricksSQLException.class, () -> preparedStatement.executeUpdate("SELECT * from table"));
    assertThrows(
        DatabricksSQLException.class,
        () ->
            preparedStatement.executeUpdate(
                "UPDATE table SET column = 1", new String[] {"column"}));
    assertThrows(
        DatabricksSQLException.class, () -> preparedStatement.execute("SELECT * FROM table", 1));
    assertThrows(
        DatabricksSQLException.class,
        () -> preparedStatement.execute("SELECT * FROM table", new int[] {1}));
    assertThrows(
        DatabricksSQLException.class,
        () -> preparedStatement.execute("SELECT * FROM table", new String[] {"column"}));
    assertThrows(
        DatabricksSQLException.class,
        () -> preparedStatement.executeUpdate("UPDATE table SET column = 1", new int[] {1}));
    assertThrows(
        DatabricksSQLException.class,
        () ->
            preparedStatement.executeUpdate(
                "UPDATE table SET column = 1", new String[] {"column"}));
    assertThrows(
        DatabricksSQLException.class,
        () -> preparedStatement.execute("SELECT * FROM table", new int[] {1}));
    assertThrows(
        DatabricksSQLException.class,
        () -> preparedStatement.execute("SELECT * FROM table", new String[] {"column"}));
  }

  @ParameterizedTest
  @CsvSource({"1,0", "1,1", "0,0", "0,1"})
  void timeParametersAreUnsupported(int thrift, int many) throws Exception {
    Properties properties = new Properties();
    properties.setProperty("UseThriftClient", Integer.toString(thrift));
    properties.setProperty("supportManyParameters", Integer.toString(many));
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(VALID_URL_1, properties);
    DatabricksConnection connection = mock(DatabricksConnection.class);
    when(connection.getConnectionContext()).thenReturn(context);
    try (DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, "SELECT ?")) {
      Time time = new Time(Time.valueOf("09:15:00").getTime() + 123);
      assertThrows(
          SQLFeatureNotSupportedException.class, () -> statement.setObject(1, time, Types.TIME));
      assertThrows(
          SQLFeatureNotSupportedException.class, () -> statement.setObject(1, time, Types.TIME, 3));
      assertThrows(SQLFeatureNotSupportedException.class, () -> statement.setNull(1, Types.TIME));
    }
  }

  @Test
  public void testBatchedInsertWithManyParameters() throws Exception {
    // Test that when supportManyParameters=1, batched inserts can exceed 256 parameters
    // by using parameter interpolation instead of parameterized queries
    String jdbcUrlWithBothFlags = JDBC_URL_WITH_MANY_PARAMETERS + "EnableBatchedInserts=1;";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrlWithBothFlags, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);

    // Add 200 rows with 4 parameters each = 800 parameters (exceeds 256 limit)
    for (int i = 1; i <= 200; i++) {
      statement.setLong(1, 100 + i);
      statement.setShort(2, (short) (10 + i));
      statement.setByte(3, (byte) (i % 128));
      statement.setString(4, "value" + i);
      statement.addBatch();
    }

    // With supportManyParameters=1, all 200 rows should be batched in a single INSERT
    // with interpolated values (not parameterized)
    String expectedSqlPrefix =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES";
    when(client.executeStatement(
            org.mockito.ArgumentMatchers.startsWith(expectedSqlPrefix),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient().when(resultSet.getUpdateCount()).thenReturn(200L);

    int[] updateCounts = statement.executeBatch();
    assertEquals(200, updateCounts.length);
    for (int count : updateCounts) {
      assertEquals(1, count); // Each row should show 1 row affected
    }
  }

  @Test
  public void testBatchedInsertWithVeryLargeParameterCount() throws Exception {
    // Test with 10,000 rows = 40,000 parameters to verify scalability
    // This would require ~156 chunks with the old 256-parameter limit
    // but now executes as a single batch with parameter interpolation
    String jdbcUrlWithBothFlags = JDBC_URL_WITH_MANY_PARAMETERS + "EnableBatchedInserts=1;";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrlWithBothFlags, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);

    // Add 10,000 rows with 4 parameters each = 40,000 parameters
    int rowCount = 10000;
    for (int i = 1; i <= rowCount; i++) {
      statement.setLong(1, 100 + i);
      statement.setShort(2, (short) (10 + (i % 1000)));
      statement.setByte(3, (byte) (i % 128));
      statement.setString(4, "value" + i);
      statement.addBatch();
    }

    // With supportManyParameters=1, all 10,000 rows execute in a single INSERT
    String expectedSqlPrefix =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES";
    when(client.executeStatement(
            org.mockito.ArgumentMatchers.startsWith(expectedSqlPrefix),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient().when(resultSet.getUpdateCount()).thenReturn((long) rowCount);

    int[] updateCounts = statement.executeBatch();
    assertEquals(rowCount, updateCounts.length);
    for (int count : updateCounts) {
      assertEquals(1, count); // Each row should show 1 row affected
    }
  }

  @Test
  public void testBatchedInsertWithCustomBatchInsertSize() throws Exception {
    // Test that BatchInsertSize parameter controls chunking behavior
    // With 8 columns and BatchInsertSize=50, max 50 rows per chunk
    String jdbcUrlWithCustomBatchSize =
        JDBC_URL_WITH_MANY_PARAMETERS + "EnableBatchedInserts=1;BatchInsertSize=50;";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrlWithCustomBatchSize, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);

    // Add 200 rows, which should be split into 4 chunks of 50 rows each
    for (int i = 1; i <= 200; i++) {
      statement.setLong(1, 100 + i);
      statement.setShort(2, (short) (10 + i));
      statement.setByte(3, (byte) (i % 128));
      statement.setString(4, "value" + i);
      statement.addBatch();
    }

    // Verify BatchInsertSize is read correctly
    assertEquals(50, connectionContext.getBatchInsertSize());

    // Mock will be called 4 times (200 rows / 50 batch size = 4 chunks)
    String expectedSqlPrefix =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES";
    when(client.executeStatement(
            org.mockito.ArgumentMatchers.startsWith(expectedSqlPrefix),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient().when(resultSet.getUpdateCount()).thenReturn(50L);

    int[] updateCounts = statement.executeBatch();
    assertEquals(200, updateCounts.length);
    for (int count : updateCounts) {
      assertEquals(1, count); // Each row should show 1 row affected
    }

    // CRITICAL: Verify that executeStatement was called exactly 4 times (4 chunks of 50 rows)
    verify(client, times(4))
        .executeStatement(
            org.mockito.ArgumentMatchers.startsWith(expectedSqlPrefix),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any());
  }

  @Test
  public void testBatchInsertSizeDefaultValue() throws Exception {
    // Test that BatchInsertSize defaults to 1000 when not specified
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_BATCHED_INSERTS, new Properties());
    assertEquals(1000, connectionContext.getBatchInsertSize());
  }

  @Test
  public void testBatchInsertSizeRespectsParameterLimit() throws Exception {
    // Test that without supportManyParameters, the driver still respects 256 parameter limit
    // even if BatchInsertSize is higher
    String jdbcUrlWithHighBatchSize = JDBC_URL_WITH_BATCHED_INSERTS + "BatchInsertSize=5000;";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrlWithHighBatchSize, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, BATCH_STATEMENT);

    // Add 100 rows with 4 columns = 400 parameters (exceeds 256 limit)
    for (int i = 1; i <= 100; i++) {
      statement.setLong(1, 100 + i);
      statement.setShort(2, (short) (10 + i));
      statement.setByte(3, (byte) (i % 128));
      statement.setString(4, "value" + i);
      statement.addBatch();
    }

    // Without supportManyParameters, should chunk at 256/4 = 64 rows
    // even though BatchInsertSize=5000
    String expectedSqlPrefix =
        "INSERT INTO orders (`user_id`, `shard`, `region_code`, `namespace`) VALUES";
    when(client.executeStatement(
            org.mockito.ArgumentMatchers.startsWith(expectedSqlPrefix),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient().when(resultSet.getUpdateCount()).thenReturn(64L);

    int[] updateCounts = statement.executeBatch();
    assertEquals(100, updateCounts.length);
  }

  @Test
  public void testBatchedInsertWithTimestampsGeneratesQuotedSQL() throws Exception {
    // Test that timestamps are properly quoted in the generated SQL during batched inserts
    String jdbcUrlWithBothFlags = JDBC_URL_WITH_MANY_PARAMETERS + "EnableBatchedInserts=1;";
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrlWithBothFlags, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);

    String insertSql = "INSERT INTO events (id, name, created_at) VALUES (?, ?, ?)";
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, insertSql);

    // Add 2 rows with timestamps
    Timestamp ts1 = Timestamp.valueOf("2024-01-01 12:30:45.123");
    Timestamp ts2 = Timestamp.valueOf("2024-02-15 08:15:30.456");

    statement.setInt(1, 1);
    statement.setString(2, "Event One");
    statement.setTimestamp(3, ts1);
    statement.addBatch();

    statement.setInt(1, 2);
    statement.setString(2, "Event Two");
    statement.setTimestamp(3, ts2);
    statement.addBatch();

    // Capture the SQL that gets executed
    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
    when(client.executeStatement(
            sqlCaptor.capture(),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);
    lenient().when(resultSet.getUpdateCount()).thenReturn(2L);

    int[] updateCounts = statement.executeBatch();
    assertEquals(2, updateCounts.length);

    // Capture and validate the entire generated INSERT statement
    String executedSql = sqlCaptor.getValue();

    String expectedSql =
        "INSERT INTO events (`id`, `name`, `created_at`) VALUES "
            + "(1, 'Event One', '2024-01-01 12:30:45.123'), "
            + "(2, 'Event Two', '2024-02-15 08:15:30.456')";

    assertEquals(
        expectedSql,
        executedSql,
        "Generated SQL should exactly match expected format with quoted timestamps");
  }

  @Test
  public void testRejectsNegativeBatchSize() throws Exception {
    // Test that negative BatchInsertSize is rejected to prevent infinite loops

    String jdbcUrlWithInvalidBatchSize =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;"
            + "transportMode=http;ssl=1;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/99999999;"
            + "supportManyParameters=1;EnableBatchedInserts=1;"
            + "BatchInsertSize=-1;"; // Invalid negative batch size

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrlWithInvalidBatchSize, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);

    String insertSql = "INSERT INTO test_table (id) VALUES (?)";
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, insertSql);

    statement.setInt(1, 1);
    statement.addBatch();
    statement.setInt(1, 2);
    statement.addBatch();

    // Should throw SQLException about invalid batch size
    SQLException exception = assertThrows(SQLException.class, () -> statement.executeBatch());
    assertTrue(
        exception.getMessage().contains("Invalid value for BatchInsertSize"),
        "Exception should mention invalid BatchInsertSize: " + exception.getMessage());
  }

  @Test
  public void testRejectsZeroBatchSize() throws Exception {
    // Test that zero BatchInsertSize is rejected

    String jdbcUrlWithZeroBatchSize =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;"
            + "transportMode=http;ssl=1;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/99999999;"
            + "supportManyParameters=1;EnableBatchedInserts=1;"
            + "BatchInsertSize=0;"; // Invalid zero batch size

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(jdbcUrlWithZeroBatchSize, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);

    String insertSql = "INSERT INTO test_table (id) VALUES (?)";
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, insertSql);

    statement.setInt(1, 1);
    statement.addBatch();

    // Should throw SQLException about invalid batch size
    SQLException exception = assertThrows(SQLException.class, () -> statement.executeBatch());
    assertTrue(
        exception.getMessage().contains("Invalid value for BatchInsertSize"),
        "Exception should mention invalid BatchInsertSize: " + exception.getMessage());
  }

  @Test
  public void testSetTimestampWithCalendarPreservesMicroseconds() throws Exception {
    // Test that microsecond precision is preserved when using setTimestamp with Calendar
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);

    String sql = "UPDATE test_table SET ts = ? WHERE id = ?";
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, sql);

    // Create a timestamp with microsecond precision (185.645 milliseconds = 185645000 nanoseconds)
    Timestamp originalTs = Timestamp.valueOf("2025-11-21 23:30:49.185645");
    assertEquals(
        185645000, originalTs.getNanos(), "Original timestamp should have microsecond precision");

    // Set timestamp with a Calendar (UTC timezone)
    Calendar calendar = Calendar.getInstance(java.util.TimeZone.getTimeZone("UTC"));
    statement.setTimestamp(1, originalTs, calendar);
    statement.setInt(2, 123);

    // Capture the SQL that gets executed
    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
    when(client.executeStatement(
            sqlCaptor.capture(),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    statement.executeUpdate();

    // Calculate expected timestamp after timezone conversion
    Calendar defaultCal = Calendar.getInstance();
    defaultCal.setTimeInMillis(originalTs.getTime());

    Calendar expectedCal = (Calendar) calendar.clone();
    expectedCal.set(Calendar.YEAR, defaultCal.get(Calendar.YEAR));
    expectedCal.set(Calendar.MONTH, defaultCal.get(Calendar.MONTH));
    expectedCal.set(Calendar.DAY_OF_MONTH, defaultCal.get(Calendar.DAY_OF_MONTH));
    expectedCal.set(Calendar.HOUR_OF_DAY, defaultCal.get(Calendar.HOUR_OF_DAY));
    expectedCal.set(Calendar.MINUTE, defaultCal.get(Calendar.MINUTE));
    expectedCal.set(Calendar.SECOND, defaultCal.get(Calendar.SECOND));
    expectedCal.set(Calendar.MILLISECOND, 0);

    Timestamp expectedTs = new Timestamp(expectedCal.getTimeInMillis());
    expectedTs.setNanos(originalTs.getNanos());

    // Verify the executed SQL contains the expected timestamp
    String executedSql = sqlCaptor.getValue();

    // Verify full timestamp with microsecond precision is preserved
    assertTrue(
        executedSql.contains(expectedTs.toString()),
        "Executed SQL should match expected timestamp: expected="
            + expectedTs.toString()
            + ", actual="
            + executedSql);

    // Verify microsecond precision is preserved (6 decimal places, not truncated to 3)
    assertTrue(
        executedSql.matches(".*\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d{6}.*"),
        "Executed SQL should have microsecond precision (6 decimal places): " + executedSql);

    // Verify nanosecond value is exactly preserved
    assertEquals(
        185645000,
        expectedTs.getNanos(),
        "Nanosecond precision should be preserved in converted timestamp");
  }

  static Stream<Arguments> dstTestCases() {
    return Stream.of(
        Arguments.of("Spring Forward (Non-existent time)", "2024-03-10 02:30:00.185645"),
        Arguments.of("Fall Back (Ambiguous time)", "2024-11-03 01:30:00.185645"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("dstTestCases")
  public void testSetTimestampWithCalendarDSTTransitions(String testName, String timestampLiteral)
      throws Exception {

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL_WITH_MANY_PARAMETERS, new Properties());

    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);

    String sql = "UPDATE test_table SET ts = ? WHERE id = ?";
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, sql);

    // Create timestamp (either Spring forward gap or Fall back overlap)
    Timestamp originalTs = Timestamp.valueOf(timestampLiteral);

    assertEquals(
        185645000, originalTs.getNanos(), "Original timestamp must preserve microsecond precision");

    // Use New York calendar (DST-enabled)
    Calendar nyCalendar = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"));

    statement.setTimestamp(1, originalTs, nyCalendar);
    statement.setInt(2, 123);

    // Build expected timestamp by reinterpreting fields in target TZ
    Calendar defaultCal = Calendar.getInstance();
    defaultCal.setTimeInMillis(originalTs.getTime());

    Calendar expectedCal = (Calendar) nyCalendar.clone();
    expectedCal.set(Calendar.YEAR, defaultCal.get(Calendar.YEAR));
    expectedCal.set(Calendar.MONTH, defaultCal.get(Calendar.MONTH));
    expectedCal.set(Calendar.DAY_OF_MONTH, defaultCal.get(Calendar.DAY_OF_MONTH));
    expectedCal.set(Calendar.HOUR_OF_DAY, defaultCal.get(Calendar.HOUR_OF_DAY));
    expectedCal.set(Calendar.MINUTE, defaultCal.get(Calendar.MINUTE));
    expectedCal.set(Calendar.SECOND, defaultCal.get(Calendar.SECOND));
    expectedCal.set(Calendar.MILLISECOND, 0);

    // Lenient mode resolves both gap and ambiguity
    Timestamp expectedTs = new Timestamp(expectedCal.getTimeInMillis());
    expectedTs.setNanos(originalTs.getNanos());

    // Capture executed SQL
    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
    when(client.executeStatement(
            sqlCaptor.capture(),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    statement.executeUpdate();

    String executedSql = sqlCaptor.getValue();

    // Validation
    assertTrue(
        executedSql.contains(expectedTs.toString()),
        "DST behavior incorrect for "
            + testName
            + ": expected="
            + expectedTs
            + ", actual="
            + executedSql);

    assertEquals(
        185645000, expectedTs.getNanos(), "Nanosecond precision must be preserved for " + testName);
  }

  // =========================================================================
  // Tests for direct results behavior (previously broken: statement was closed
  // after inline results, preventing getMetaData, getResultSet, re-execution)
  // =========================================================================

  @Test
  public void testGetMetaDataWorksAfterDirectResults() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, STATEMENT);

    ResultSetMetaData mockMetaData = mock(ResultSetMetaData.class);
    when(resultSet.getMetaData()).thenReturn(mockMetaData);

    statement.setLong(1, 100);
    statement.setShort(2, (short) 10);
    statement.setByte(3, (byte) 15);
    statement.setString(4, "value");

    when(client.executeStatement(
            eq(STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    ResultSet rs = statement.executeQuery();
    assertNotNull(rs);

    // Simulate server returning direct results (inline, operation closed)
    statement.markDirectResultsReceived();

    // Previously this would throw "Statement is closed" — now it works
    assertFalse(statement.isClosed());
    ResultSet afterDirect = statement.getResultSet();
    assertNotNull(afterDirect);
    assertEquals(resultSet, afterDirect);

    // getMetaData via the result set should also work
    assertNotNull(afterDirect.getMetaData());
  }

  @Test
  public void testBindAndExecuteMultipleTimesWithSamePreparedStatement() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, UPDATE_STATEMENT);

    DatabricksResultSet firstResult = mock(DatabricksResultSet.class);
    DatabricksResultSet secondResult = mock(DatabricksResultSet.class);
    DatabricksResultSet thirdResult = mock(DatabricksResultSet.class);

    when(client.executeStatement(
            eq(UPDATE_STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(firstResult)
        .thenReturn(secondResult)
        .thenReturn(thirdResult);

    // First execution
    statement.setString(1, "shipped");
    statement.setLong(2, 100);
    statement.executeUpdate();

    // Mark direct results (server closed the operation)
    statement.markDirectResultsReceived();

    // Second execution with different params — previously threw "Statement is closed"
    statement.setString(1, "delivered");
    statement.setLong(2, 200);
    assertDoesNotThrow(() -> statement.executeUpdate());

    // Third execution — verify sticky params work across re-executions
    statement.setString(1, "returned");
    statement.setLong(2, 300);
    assertDoesNotThrow(() -> statement.executeUpdate());

    // Verify all three executions happened
    verify(client, times(3))
        .executeStatement(
            eq(UPDATE_STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any());

    // Statement should still be open
    assertFalse(statement.isClosed());
  }

  @Test
  public void testGetResultSetWorksAfterDirectResults() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement = new DatabricksPreparedStatement(connection, STATEMENT);

    statement.setLong(1, 100);
    statement.setShort(2, (short) 10);
    statement.setByte(3, (byte) 15);
    statement.setString(4, "value");

    when(client.executeStatement(
            eq(STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.SQL),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(resultSet);

    // execute() followed by getResultSet() — a common pattern
    boolean hasResults = statement.execute();
    statement.markDirectResultsReceived();

    // Previously getResultSet() would throw "Statement is closed"
    ResultSet rs = statement.getResultSet();
    assertNotNull(rs);
    assertEquals(resultSet, rs);
  }

  @Test
  public void testParametersClearedOnReExecution() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    DatabricksConnection connection = new DatabricksConnection(connectionContext, client);
    DatabricksPreparedStatement statement =
        new DatabricksPreparedStatement(connection, UPDATE_STATEMENT);

    DatabricksResultSet firstResult = mock(DatabricksResultSet.class);
    DatabricksResultSet secondResult = mock(DatabricksResultSet.class);

    when(client.executeStatement(
            eq(UPDATE_STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenReturn(firstResult)
        .thenReturn(secondResult);

    // First execution with params
    statement.setString(1, "shipped");
    statement.setLong(2, 100);
    statement.executeUpdate();
    statement.markDirectResultsReceived();

    // Clear parameters, set new ones, re-execute
    statement.clearParameters();
    statement.setString(1, "cancelled");
    statement.setLong(2, 999);
    assertDoesNotThrow(() -> statement.executeUpdate());

    // Verify both executions happened
    verify(client, times(2))
        .executeStatement(
            eq(UPDATE_STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            any(HashMap.class),
            eq(StatementType.UPDATE),
            any(IDatabricksSession.class),
            eq(statement),
            any());
  }
}
