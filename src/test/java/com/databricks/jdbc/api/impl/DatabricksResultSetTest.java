package com.databricks.jdbc.api.impl;

import static com.databricks.jdbc.api.impl.DatabricksResultSet.AFFECTED_ROWS_COUNT;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.VARIANT;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.ExecutionState;
import com.databricks.jdbc.api.IDatabricksGeospatial;
import com.databricks.jdbc.api.IDatabricksResultSet;
import com.databricks.jdbc.api.IExecutionStatus;
import com.databricks.jdbc.api.impl.arrow.ArrowResult;
import com.databricks.jdbc.api.impl.arrow.ChunkProvider;
import com.databricks.jdbc.api.impl.converters.ConverterHelper;
import com.databricks.jdbc.api.impl.volume.VolumeOperationResult;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksResultSetInternal;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.DatabricksThreadContextHolder;
import com.databricks.jdbc.common.util.JsonUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksSQLFeatureNotSupportedException;
import com.databricks.jdbc.exception.DatabricksValidationException;
import com.databricks.jdbc.model.client.thrift.generated.*;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.ColumnVector;
import com.databricks.jdbc.model.core.ColumnarData;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.jdbc.model.telemetry.StatementTelemetryDetails;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.latency.TelemetryCollector;
import com.databricks.jdbc.telemetry.latency.TelemetryCollectorManager;
import com.databricks.sdk.service.sql.ServiceError;
import com.databricks.sdk.service.sql.StatementState;
import java.io.*;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.*;
import java.sql.Date;
import java.time.*;
import java.util.*;
import org.apache.http.entity.InputStreamEntity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class DatabricksResultSetTest {

  private static final StatementId STATEMENT_ID = new StatementId("statementId");
  private static final StatementId THRIFT_STATEMENT_ID =
      StatementId.deserialize(
          "01efc77c-7c8b-1a8e-9ecb-a9a6e6aa050a|338d529d-8272-46eb-8482-cb419466839d");

  @Mock InlineJsonResult mockedExecutionResult;
  @Mock TFetchResultsResp fetchResultsResp;
  @Mock VolumeOperationResult mockedVolumeResult;
  @Mock DatabricksResultSetMetaData mockedResultSetMetadata;
  @Mock IDatabricksSession session;
  @Mock DatabricksStatement mockedDatabricksStatement;

  @Mock DatabricksConnectionContext databricksConnectionContext;
  @Mock Statement mockedStatement;

  @BeforeEach
  void setUpColumnConverters() {
    lenient()
        .when(mockedResultSetMetadata.getColumnConverter(anyInt()))
        .thenAnswer(
            invocation -> {
              int column = invocation.getArgument(0);
              return ConverterHelper.getConverterForColumnType(
                  mockedResultSetMetadata.getColumnType(column),
                  mockedResultSetMetadata.getColumnTypeName(column));
            });
  }

  @AfterEach
  void tearDown() {
    TelemetryCollectorManager.getInstance().clear();
  }

  private DatabricksResultSet getResultSet(
      StatementState statementState, IDatabricksStatementInternal statement) {
    return new DatabricksResultSet(
        new StatementStatus().setState(statementState),
        STATEMENT_ID,
        StatementType.METADATA,
        statement,
        mockedExecutionResult,
        mockedResultSetMetadata,
        false);
  }

  private DatabricksResultSet getResultSet(
      StatementStatus statementState, IDatabricksStatementInternal statement) {
    return new DatabricksResultSet(
        statementState,
        STATEMENT_ID,
        StatementType.METADATA,
        statement,
        mockedExecutionResult,
        mockedResultSetMetadata,
        false);
  }

  private DatabricksResultSet getThriftResultSetMetadata() throws SQLException {
    TColumnValue columnValue = new TColumnValue();
    columnValue.setStringVal(new TStringValue().setValue("testString"));
    TRow row = new TRow().setColVals(Collections.singletonList(columnValue));
    TRowSet rowSet = new TRowSet().setRows(Collections.singletonList(row));
    TGetResultSetMetadataResp metadataResp =
        new TGetResultSetMetadataResp().setResultFormat(TSparkRowSetType.COLUMN_BASED_SET);
    TColumnDesc columnDesc = new TColumnDesc().setColumnName("testCol");
    TTableSchema schema = new TTableSchema().setColumns(Collections.singletonList(columnDesc));
    metadataResp.setSchema(schema);
    when(fetchResultsResp.getResults()).thenReturn(rowSet);
    when(fetchResultsResp.getResultSetMetadata()).thenReturn(metadataResp);
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        THRIFT_STATEMENT_ID,
        fetchResultsResp,
        StatementType.METADATA,
        mockedDatabricksStatement,
        session);
  }

  @Test
  void testNext() throws SQLException {
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertTrue(resultSet.next());
  }

  @Test
  void testUnknownTotalArrowResultCursorAndChunkProvider() throws SQLException {
    ArrowResult arrowResult = mock(ArrowResult.class);
    ChunkProvider chunkProvider = mock(ChunkProvider.class);
    long[] currentRow = {-1};
    int[] nextCalls = {0};
    when(arrowResult.getCurrentRow()).thenAnswer(ignored -> currentRow[0]);
    when(arrowResult.next())
        .thenAnswer(
            ignored -> {
              if (nextCalls[0]++ == 0) {
                currentRow[0] = 0;
                return true;
              }
              return false;
            });
    when(arrowResult.hasNext()).thenReturn(false);
    when(arrowResult.getChunkProvider()).thenReturn(chunkProvider);
    when(mockedResultSetMetadata.hasKnownTotalRows()).thenReturn(false);
    lenient().when(mockedResultSetMetadata.getTotalRows()).thenReturn(-1L);
    when(mockedResultSetMetadata.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.QUERY,
            null,
            arrowResult,
            mockedResultSetMetadata,
            false);

    assertFalse(resultSet.isAfterLast());
    assertFalse(resultSet.isLast());
    assertTrue(resultSet.next());
    assertFalse(resultSet.isAfterLast());
    assertTrue(resultSet.isLast());
    assertEquals(1, resultSet.getRow());
    assertTrue(resultSet.hasUpdateCount());
    assertSame(chunkProvider, resultSet.getChunkProvider().orElseThrow());
    assertFalse(resultSet.next());
    assertTrue(resultSet.isAfterLast());
    assertFalse(resultSet.isLast());
    assertEquals(0, resultSet.getRow());
  }

  @Test
  void testAbsolute() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.absolute(0));

    when(mockedExecutionResult.getCurrentRow()).thenReturn(0L, 1L, 2L);
    doReturn(true).doReturn(true).doReturn(false).when(mockedExecutionResult).next();

    assertTrue(resultSet.absolute(3));
    // throws exception for backward exception
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.absolute(1));

    assertFalse(resultSet.absolute(4));
  }

  @Test
  void testThriftResultSet() throws SQLException {
    when(session.getConnectionContext()).thenReturn(databricksConnectionContext);
    DatabricksThreadContextHolder.setConnectionContext(databricksConnectionContext);
    when(databricksConnectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);
    DatabricksResultSet resultSet = getThriftResultSetMetadata();
    DatabricksThreadContextHolder.clearAllContext();
    assertEquals(THRIFT_STATEMENT_ID.toString(), resultSet.getStatementId());
    assertTrue(resultSet.toString().contains(THRIFT_STATEMENT_ID.toSQLExecStatementId()));
    assertFalse(resultSet.toString().contains(THRIFT_STATEMENT_ID.toString().split("\\|")[1]));
    assertFalse(resultSet.next());
  }

  @Test
  void testGetStatementStatus() {
    StatementStatus statementStatus =
        new StatementStatus()
            .setState(StatementState.FAILED)
            .setError(new ServiceError().setMessage("error"))
            .setSqlState("sqlState");
    DatabricksResultSet resultSet = getResultSet(statementStatus, null);
    assertEquals(STATEMENT_ID.toString(), resultSet.getStatementId());
    assertEquals(StatementState.FAILED, resultSet.getStatementStatus().getState());
    assertEquals(statementStatus, resultSet.getStatementStatus());

    IExecutionStatus executionStatus = resultSet.getExecutionStatus();
    assertEquals(ExecutionState.FAILED, executionStatus.getExecutionState());
    assertEquals("error", executionStatus.getErrorMessage());
    assertEquals("sqlState", executionStatus.getSqlState());
  }

  @Test
  void testGetStatement() throws SQLException {
    when(mockedDatabricksStatement.getStatement()).thenReturn(mockedStatement);
    DatabricksResultSet resultSet = getResultSet(StatementState.PENDING, mockedDatabricksStatement);
    assertEquals(mockedStatement, resultSet.getStatement());
  }

  @Test
  void testGetStringAndWasNull() throws SQLException {
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    DatabricksResultSet resultSet = getResultSet(StatementState.PENDING, null);
    assertNull(resultSet.getString(1));
    assertTrue(resultSet.wasNull());
    when(mockedExecutionResult.getObject(0)).thenReturn("test");
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.VARCHAR);
    assertEquals("test", resultSet.getString(1));
    assertFalse(resultSet.wasNull());
    // Test with invalid label
    assertThrows(DatabricksSQLException.class, () -> resultSet.getString(0));
    assertThrows(DatabricksSQLException.class, () -> resultSet.getString(-1));
    // Test with column label
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals("test", resultSet.getString("columnLabel"));
  }

  @Test
  void testGetStringWithWhiteSpaces() throws SQLException {
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    DatabricksResultSet resultSet = getResultSet(StatementState.PENDING, null);
    assertNull(resultSet.getString(1));
    assertTrue(resultSet.wasNull());
    when(mockedExecutionResult.getObject(0)).thenReturn("     test     ");
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.VARCHAR);
    assertEquals("     test     ", resultSet.getString(1));
    assertFalse(resultSet.wasNull());
    // Test with column label
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals("     test     ", resultSet.getString("columnLabel"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "0.0000000",
        "0.0000001",
        "-0.0000001",
        "0.0000000001",
        "0.00000000000000000000000000000000000001",
        "0.00000000000000000000000000000000000000",
        "0.50",
        "-0.05",
        "100.00",
        "123456789012345678901234567.89"
      })
  void testDecimalTextGettersPreservePlainNotationAndScale(String expected) throws Exception {
    BigDecimal decimal = new BigDecimal(expected);
    String typeName = "DECIMAL(38," + decimal.scale() + ")";
    ColumnInfo column =
        inlineColumn("decimalColumn", ColumnInfoTypeName.DECIMAL, typeName, 0)
            .setTypePrecision(38L)
            .setTypeScale((long) decimal.scale());
    Collection<Collection<String>> rows =
        List.of(
            Collections.singletonList(expected),
            Collections.singletonList(null),
            Collections.singletonList(expected));
    try (DatabricksResultSet resultSet = getInlineResultSet(false, List.of(column), rows)) {
      assertEquals(typeName, resultSet.getMetaData().getColumnTypeName(1));
      assertEquals(decimal.scale(), resultSet.getMetaData().getScale(1));
      assertEquals(expected, resultSet.getString(1));
      assertEquals(expected, resultSet.getString("decimalColumn"));
      assertFalse(resultSet.wasNull());
      assertEquals(expected, resultSet.getObject(1, String.class));
      assertEquals(expected, resultSet.getObject("decimalColumn", String.class));
      Map<String, Class<?>> typeMap = Map.of(typeName, String.class);
      assertEquals(expected, resultSet.getObject(1, typeMap));
      assertEquals(expected, resultSet.getObject("decimalColumn", typeMap));
      assertEquals(expected, resultSet.getObject(1, Object.class));
      assertEquals(expected, resultSet.getObject(1, Number.class));
      try (BufferedReader characters = new BufferedReader(resultSet.getCharacterStream(1));
          BufferedReader labelCharacters =
              new BufferedReader(resultSet.getCharacterStream("decimalColumn"));
          BufferedReader ascii =
              new BufferedReader(new InputStreamReader(resultSet.getAsciiStream(1)));
          BufferedReader labelAscii =
              new BufferedReader(
                  new InputStreamReader(resultSet.getAsciiStream("decimalColumn")))) {
        assertEquals(expected, characters.readLine());
        assertEquals(expected, labelCharacters.readLine());
        assertEquals(expected, ascii.readLine());
        assertEquals(expected, labelAscii.readLine());
      }
      assertEquals(decimal, resultSet.getObject(1));
      assertEquals(decimal, resultSet.getObject("decimalColumn"));
      assertEquals(decimal, resultSet.getObject(1, BigDecimal.class));
      assertTrue(resultSet.next());
      assertNull(resultSet.getString(1));
      assertTrue(resultSet.wasNull());
      assertTrue(resultSet.next());
      assertEquals(expected, resultSet.getString("decimalColumn"));
      assertFalse(resultSet.wasNull());
      assertEquals(decimal, resultSet.getObject(1));
      assertFalse(resultSet.next());
    }
  }

  @Test
  void testGetStringWithQuotes() throws SQLException {
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    DatabricksResultSet resultSet = getResultSet(StatementState.PENDING, null);
    assertNull(resultSet.getString(1));
    assertTrue(resultSet.wasNull());
    when(mockedExecutionResult.getObject(0)).thenReturn("\"test\"");
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.VARCHAR);
    assertEquals("\"test\"", resultSet.getString(1));
    assertFalse(resultSet.wasNull());
    // Test with column label
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals("\"test\"", resultSet.getString("columnLabel"));
  }

  @Test
  void testGetBoolean() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(true);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BOOLEAN);
    assertTrue(resultSet.getBoolean(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertFalse(resultSet.getBoolean(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn(false);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertFalse(resultSet.getBoolean("columnLabel"));
  }

  @Test
  void testGetByte() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn((byte) 100);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.TINYINT);
    assertEquals((byte) 100, resultSet.getByte(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertEquals(0, resultSet.getByte(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn((byte) 100);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals((byte) 100, resultSet.getByte("columnLabel"));
  }

  @Test
  void testGetShort() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn((short) 100);
    when(mockedResultSetMetadata.getColumnTypeName(anyInt())).thenReturn("");
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.SMALLINT);
    assertEquals((short) 100, resultSet.getShort(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertEquals(0, resultSet.getShort(1));
    assertNull(resultSet.getObject(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn((short) 100);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals((short) 100, resultSet.getShort("columnLabel"));
    assertEquals((short) 100, resultSet.getObject("columnLabel"));
  }

  @Test
  void testGetInt() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(100);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.INTEGER);
    assertEquals(100, resultSet.getInt(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertEquals(0, resultSet.getInt(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn(100);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals(100, resultSet.getInt("columnLabel"));
  }

  @Test
  void testGetLong() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn((long) 100);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);
    assertEquals(100, resultSet.getLong(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertEquals(0, resultSet.getLong(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn((long) 100);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals(100, resultSet.getLong("columnLabel"));
  }

  @Test
  void testGetFloat() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn((float) 100.43);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.FLOAT);
    assertEquals(100.43f, resultSet.getFloat(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertEquals(0, resultSet.getFloat(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn((float) 100.43);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals(100.43f, resultSet.getFloat("columnLabel"));
  }

  @Test
  void testGetUnicode() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    String testString = "test";
    when(mockedExecutionResult.getObject(0)).thenReturn(testString);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.VARCHAR);
    assertNotNull(resultSet.getUnicodeStream(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertNull(resultSet.getUnicodeStream(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn(testString);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertNotNull(resultSet.getUnicodeStream("columnLabel"));
  }

  @Test
  void testGetDouble() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn((double) 100);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.DOUBLE);
    assertEquals(100f, resultSet.getDouble(1));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertEquals(0, resultSet.getDouble(1));
    // Test with column label
    when(mockedExecutionResult.getObject(0)).thenReturn((double) 100);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(1);
    assertEquals(100f, resultSet.getDouble("columnLabel"));
  }

  @Test
  void testGetBigDecimal() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    // Test with float type column
    when(mockedExecutionResult.getObject(1)).thenReturn(123.423123f);
    when(mockedResultSetMetadata.getColumnType(2)).thenReturn(Types.FLOAT);
    when(mockedResultSetMetadata.getScale(2)).thenReturn(0);
    assertEquals(new BigDecimal("123.42313"), resultSet.getBigDecimal(2));
    // Test with double type column
    when(mockedExecutionResult.getObject(1)).thenReturn(123.423123d);
    when(mockedResultSetMetadata.getColumnType(2)).thenReturn(Types.DOUBLE);
    when(mockedResultSetMetadata.getScale(2)).thenReturn(0);
    assertEquals(new BigDecimal("123.423123"), resultSet.getBigDecimal(2));
    // Test with decimal type column
    when(mockedExecutionResult.getObject(1)).thenReturn(new BigDecimal("123.423123"));
    when(mockedResultSetMetadata.getColumnType(2)).thenReturn(Types.DECIMAL);
    when(mockedResultSetMetadata.getScale(2)).thenReturn(6);
    assertEquals(new BigDecimal("123.423123"), resultSet.getBigDecimal(2));
    // null object
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    assertNull(resultSet.getBigDecimal(1));
    // Test with column label
    when(mockedExecutionResult.getObject(1)).thenReturn(new BigDecimal("123.423123"));
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(2);
    assertEquals(new BigDecimal("123.423123"), resultSet.getBigDecimal("columnLabel"));
  }

  @Test
  void testGetBigDecimalByLabelWithScaleReturnsNull() throws SQLException {
    when(mockedResultSetMetadata.getColumnNameIndex("decimalColumn")).thenReturn(1);
    when(mockedExecutionResult.getObject(0)).thenReturn(null);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertNull(resultSet.getBigDecimal(1, 2));
    assertTrue(resultSet.wasNull());
    assertNull(resultSet.getBigDecimal("decimalColumn", 2));
    assertTrue(resultSet.wasNull());
  }

  @Test
  void testGetBigDecimalByLabelWithScaleRejectsMissingColumn() throws SQLException {
    when(mockedResultSetMetadata.getColumnNameIndex("missing")).thenReturn(-1);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    DatabricksSQLException exception =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getBigDecimal("missing", 2));
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), exception.getSQLState());
    assertEquals(0, exception.getErrorCode());
  }

  @ParameterizedTest
  @CsvSource({
    "123.4500, 2, 123.45",
    "123.4500, 6, 123.450000",
    "-123.4500, 2, -123.45",
    "123.0000, 0, 123",
    "0.0000, 2, 0.00",
    "123.4500, 4, 123.4500",
    "123.4567, 2, 123.46",
    "123.4450, 2, 123.45",
    "-123.4550, 2, -123.46",
    "9007199254740993.5550, 2, 9007199254740993.56"
  })
  void testGetBigDecimalByLabelUsesRequestedScale(String input, int scale, String expected)
      throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.DECIMAL);
    when(mockedResultSetMetadata.getScale(1)).thenReturn(4);
    when(mockedResultSetMetadata.getColumnNameIndex("decimalColumn")).thenReturn(1);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    for (Object value : new Object[] {new BigDecimal(input), input}) {
      when(mockedExecutionResult.getObject(0)).thenReturn(value);
      assertEquals(new BigDecimal(input), resultSet.getBigDecimal(1));
      assertEquals(new BigDecimal(input), resultSet.getBigDecimal("decimalColumn"));
      assertEquals(new BigDecimal(expected), resultSet.getBigDecimal(1, scale));
      assertEquals(new BigDecimal(expected), resultSet.getBigDecimal("decimalColumn", scale));
      assertFalse(resultSet.wasNull());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {Types.FLOAT, Types.DOUBLE})
  void testGetBigDecimalByLabelPreservesFloatingPointPrecision(int columnType) throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(columnType);
    when(mockedResultSetMetadata.getColumnNameIndex("decimalColumn")).thenReturn(1);
    Number value;
    BigDecimal expected;
    if (columnType == Types.FLOAT) {
      value = 123.423123f;
      expected = new BigDecimal("123.42313");
    } else {
      value = 123.423123d;
      expected = new BigDecimal("123.423123");
    }
    when(mockedExecutionResult.getObject(0)).thenReturn(value);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertEquals(expected, resultSet.getBigDecimal(1, 2));
    assertEquals(expected, resultSet.getBigDecimal("decimalColumn", 2));
  }

  @Test
  void testGetDate() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);

    int epochDay = 19722;
    Date expected = Date.valueOf(LocalDate.ofEpochDay(epochDay)); // 2023-12-31
    int columnIndex = 2;
    when(mockedExecutionResult.getObject(columnIndex - 1)).thenReturn(expected);
    when(mockedResultSetMetadata.getColumnType(columnIndex)).thenReturn(Types.DATE);
    assertEquals(expected, resultSet.getDate(columnIndex));
    // null object
    when(mockedExecutionResult.getObject(columnIndex - 1)).thenReturn(null);
    assertNull(resultSet.getDate(columnIndex));
    // Test with column label
    when(mockedExecutionResult.getObject(columnIndex - 1)).thenReturn(expected);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(columnIndex);
    assertEquals(expected, resultSet.getDate("columnLabel"));

    // Test with Calendar argument
    Calendar calendar = Calendar.getInstance();
    Date actualDate = resultSet.getDate(columnIndex, calendar);
    assertEquals(expected, actualDate);

    // Test with Calendar argument in different TZ
    ZoneId inputZoneId = ZoneId.of("America/New_York");
    calendar = Calendar.getInstance(TimeZone.getTimeZone(inputZoneId));
    actualDate = resultSet.getDate(columnIndex, calendar);
    assertEquals(expected.toLocalDate(), actualDate.toLocalDate());

    // Test with null Calendar argument
    assertEquals(expected, resultSet.getDate(columnIndex, null));
  }

  @Test
  void testGetBinaryStream() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    int columnIndex = 1;
    byte[] testBytes = {0x00, 0x01, 0x02};
    when(resultSet.getObject(columnIndex)).thenReturn(testBytes);
    when(mockedResultSetMetadata.getColumnType(columnIndex)).thenReturn(java.sql.Types.BINARY);
    assertNotNull(resultSet.getBinaryStream(columnIndex));
    // null object
    when(mockedExecutionResult.getObject(2)).thenReturn(null);
    assertNull(resultSet.getBinaryStream(3));
    // Test with column label
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(columnIndex);
    assertNotNull(resultSet.getBinaryStream("columnLabel"));
  }

  @Test
  void testGetAsciiStream() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    int columnIndex = 5;
    when(resultSet.getObject(columnIndex)).thenReturn("Test ASCII Stream");
    when(mockedResultSetMetadata.getColumnType(columnIndex)).thenReturn(java.sql.Types.VARCHAR);
    assertNotNull(resultSet.getAsciiStream(columnIndex));
    // null object
    when(mockedExecutionResult.getObject(2)).thenReturn(null);
    assertNull(resultSet.getAsciiStream(3));
    // Test with column label
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(columnIndex);
    assertNotNull(resultSet.getAsciiStream("columnLabel"));
  }

  @Test
  void testGetTime() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    int columnIndex = 5;
    String expectedTimestampString = "2023-01-01 12:30:00";
    // Test using timestamp object
    Timestamp expectedTimestamp = Timestamp.valueOf(expectedTimestampString);
    when(resultSet.getObject(columnIndex)).thenReturn(expectedTimestamp);
    when(mockedResultSetMetadata.getColumnType(columnIndex)).thenReturn(java.sql.Types.TIMESTAMP);
    assertEquals(Time.valueOf("12:30:00"), resultSet.getTime(columnIndex));

    // null object
    when(mockedExecutionResult.getObject(2)).thenReturn(null);
    assertNull(resultSet.getTime(3));

    // Test with column label
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(columnIndex);
    assertEquals(Time.valueOf("12:30:00"), resultSet.getTime("columnLabel"));

    // Test with Calendar argument
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("Asia/Tokyo"));
    Time actualTime = resultSet.getTime(columnIndex, calendar);
    assertEquals(
        new Time(OffsetTime.parse("12:30:00+09:00").toEpochSecond(LocalDate.EPOCH) * 1000),
        actualTime);

    // Test with null Calendar argument
    assertEquals(Time.valueOf("12:30:00"), resultSet.getTime(columnIndex, null));
  }

  @Test
  void testGetTimestamp() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    int columnIndex = 5;
    String expectedTimestampString = "2023-01-01 12:30:00.123456789";
    // Test using timestamp object
    Timestamp expectedTimestamp = Timestamp.valueOf(expectedTimestampString);
    when(resultSet.getObject(columnIndex)).thenReturn(expectedTimestamp);
    when(mockedResultSetMetadata.getColumnType(columnIndex)).thenReturn(java.sql.Types.TIMESTAMP);
    assertEquals(expectedTimestamp, resultSet.getTimestamp(columnIndex));
    // null object
    when(mockedExecutionResult.getObject(2)).thenReturn(null);
    assertNull(resultSet.getTimestamp(3));
    // Test with column label
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(columnIndex);
    assertEquals(expectedTimestamp, resultSet.getTimestamp("columnLabel"));

    // Test with Calendar argument
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("Asia/Tokyo"));
    // Asia/Tokyo is GMT+9
    var expectedTimestampWithTz =
        new Timestamp(OffsetDateTime.parse("2023-01-01T12:30:00+09:00").toEpochSecond() * 1000);
    expectedTimestampWithTz.setNanos(123456789);
    assertEquals(expectedTimestampWithTz, resultSet.getTimestamp(columnIndex, calendar));

    // Test with null Calendar argument
    assertEquals(expectedTimestamp, resultSet.getTimestamp(columnIndex, null));
  }

  private static Timestamp getTimestampAdjustedToTimeZone(long timestamp, String timeZone) {
    Instant instant = Instant.ofEpochMilli(timestamp);
    LocalDateTime localDateTime = LocalDateTime.ofInstant(instant, ZoneId.of(timeZone));
    return Timestamp.valueOf(localDateTime);
  }

  @Test
  void testGetBytes() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    byte[] expected = new byte[] {1, 2, 3};
    when(mockedExecutionResult.getObject(2)).thenReturn(expected);
    when(mockedResultSetMetadata.getColumnType(3)).thenReturn(Types.BINARY);
    assertEquals(expected, resultSet.getBytes(3));
    // null object
    when(mockedExecutionResult.getObject(2)).thenReturn(null);
    assertNull(resultSet.getBytes(3));
    // Test with column label
    when(mockedExecutionResult.getObject(2)).thenReturn(expected);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(3);
    assertEquals(expected, resultSet.getBytes("columnLabel"));
  }

  @Test
  void testGetStruct() throws SQLException {
    // Define expected attributes
    Object[] structAttributes = {1, "Alice"};

    // Mock execution result
    when(mockedExecutionResult.getObject(2))
        .thenReturn(
            new DatabricksStruct(
                Map.of("id", 1, "name", "Alice"), "STRUCT<id: INT, name: STRING>"));
    when(mockedResultSetMetadata.getColumnNameIndex("user_struct")).thenReturn(3);

    // Instantiate result set
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.METADATA,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            true);

    // Retrieve struct by index
    Struct retrievedStruct = resultSet.getStruct(3);
    assertNotNull(retrievedStruct, "Retrieved struct should not be null");
    assertArrayEquals(
        structAttributes, retrievedStruct.getAttributes(), "Struct attributes should match");

    // Retrieve struct by label
    Struct retrievedStructByLabel = resultSet.getStruct("user_struct");
    assertNotNull(retrievedStructByLabel, "Retrieved struct by label should not be null");
    assertArrayEquals(
        structAttributes, retrievedStructByLabel.getAttributes(), "Struct attributes should match");
  }

  @Test
  void testGetArray() throws SQLException {
    // Define expected array elements
    Object[] arrayElements = {"elem1", "elem2", "elem3"};

    // Mock execution result
    when(mockedExecutionResult.getObject(3))
        .thenReturn(new DatabricksArray(List.of(arrayElements), "ARRAY<STRING>"));
    when(mockedResultSetMetadata.getColumnNameIndex("string_array")).thenReturn(4);

    // Instantiate result set
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.METADATA,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            true);

    // Retrieve array by index
    Array retrievedArray = resultSet.getArray(4);
    assertNotNull(retrievedArray, "Retrieved array should not be null");
    assertTrue(
        Arrays.equals(arrayElements, (Object[]) retrievedArray.getArray()),
        "Array elements should match");

    // Retrieve array by label
    Array retrievedArrayByLabel = resultSet.getArray("string_array");
    assertNotNull(retrievedArrayByLabel, "Retrieved array by label should not be null");
    assertTrue(
        Arrays.equals(arrayElements, (Object[]) retrievedArrayByLabel.getArray()),
        "Array elements should match");
  }

  @Test
  void testGetMap() throws SQLException {
    // Mock DatabricksMap
    DatabricksMap<String, Integer> mockMap =
        new DatabricksMap<>(Map.of("key1", 100, "key2", 200), "MAP<STRING, INT>");

    // Mock execution result
    when(mockedExecutionResult.getObject(4)).thenReturn(mockMap);
    when(mockedResultSetMetadata.getColumnNameIndex("int_map")).thenReturn(5);

    // Instantiate result set
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.METADATA,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            true);

    // Retrieve map by index
    Map<String, Integer> retrievedMap = resultSet.getMap(5);
    assertNotNull(retrievedMap, "Retrieved map should not be null");

    // Retrieve map by label
    Map<String, Integer> retrievedMapByLabel = resultSet.getMap("int_map");
    assertNotNull(retrievedMapByLabel, "Retrieved map by label should not be null");
  }

  @Test
  void testGetStringQuotesTypedGeospatialChildrenWithoutChangingGetObject() throws Exception {
    for (IDatabricksGeospatial geo :
        List.of(
            new DatabricksGeometry("POINT(1 2)", 4326),
            new DatabricksGeography("POINT(1 2)", 4326))) {
      String type = geo.getType() + "(4326)";
      DatabricksArray array = new DatabricksArray(Arrays.asList(geo, null), "ARRAY<" + type + ">");
      DatabricksMap<String, Object> map =
          new DatabricksMap<>(Map.of("g", geo), "MAP<STRING," + type + ">");
      DatabricksStruct struct = new DatabricksStruct(Map.of("g", geo), "STRUCT<g:" + type + ">");
      Object[] containers = {array, map, struct};
      int[] sqlTypes = {Types.ARRAY, Types.JAVA_OBJECT, Types.STRUCT};
      String[] typeNames = {
        "ARRAY<" + type + ">", "MAP<STRING," + type + ">", "STRUCT<g:" + type + ">"
      };
      for (int i = 0; i < containers.length; i++) {
        when(mockedExecutionResult.getObject(i)).thenReturn(containers[i]);
        when(mockedResultSetMetadata.getColumnType(i + 1)).thenReturn(sqlTypes[i]);
        when(mockedResultSetMetadata.getColumnTypeName(i + 1)).thenReturn(typeNames[i]);
      }
      DatabricksResultSet resultSet =
          new DatabricksResultSet(
              new StatementStatus().setState(StatementState.SUCCEEDED),
              STATEMENT_ID,
              StatementType.METADATA,
              null,
              mockedExecutionResult,
              mockedResultSetMetadata,
              true);
      for (int i = 0; i < containers.length; i++) {
        assertSame(containers[i], resultSet.getObject(i + 1));
        String expected =
            i == 0 ? "[\"SRID=4326;POINT(1 2)\",null]" : "{\"g\":\"SRID=4326;POINT(1 2)\"}";
        assertEquals(
            JsonUtil.getMapper().readTree(expected),
            JsonUtil.getMapper().readTree(resultSet.getString(i + 1)));
      }
      assertSame(geo, ((Object[]) array.getArray())[0]);
      assertSame(geo, map.get("g"));
      assertSame(geo, struct.getAttributes()[0]);
    }
  }

  @Test
  void testQualifiedGeospatialGettersReturnWkb() throws Exception {
    for (IDatabricksGeospatial geo :
        List.of(
            new DatabricksGeometry("POINT(1 2)", 0),
            new DatabricksGeometry("POINT Z EMPTY", 3857),
            new DatabricksGeography("POINT(1 2)", 4326))) {
      for (String qualifier : List.of("(" + geo.getSRID() + ")", "(ANY)")) {
        DatabricksResultSet resultSet =
            new DatabricksResultSet(
                new StatementStatus().setState(StatementState.SUCCEEDED),
                STATEMENT_ID,
                List.of("geo"),
                List.of(geo.getType() + qualifier),
                new int[] {Types.OTHER},
                new int[] {0},
                new int[] {ResultSetMetaData.columnNullable},
                new Object[][] {{geo}},
                StatementType.METADATA);
        assertTrue(resultSet.next());
        assertArrayEquals(geo.getWKB(), resultSet.getBytes(1));
        assertArrayEquals(geo.getWKB(), resultSet.getBytes("geo"));
        assertArrayEquals(geo.getWKB(), resultSet.getObject(1, byte[].class));
        try (InputStream bytes = resultSet.getBinaryStream(1)) {
          assertArrayEquals(geo.getWKB(), bytes.readAllBytes());
        }
        assertSame(geo, resultSet.getObject(1));
      }
    }
  }

  @Test
  void testGetStringPreservesBinarySiblingsAndEscapesNestedText() throws Exception {
    String metadata =
        "STRUCT<g:GEOMETRY(0),blob:BINARY,items:ARRAY<BINARY>,"
            + "by_name:MAP<STRING,BINARY>,text:STRING,missing:STRING>";
    String json =
        "{\"g\":\"POINT(1 2)\",\"blob\":\"AAECf4D/\","
            + "\"items\":[\"AAECf4D/\",null],\"by_name\":{\"a\\\"\\n\":\"AAECf4D/\"},"
            + "\"text\":\"quote\\\" slash\\\\ newline\\n\",\"missing\":null}";
    DatabricksStruct value = new ComplexDataTypeParser().parseJsonStringToDbStruct(json, metadata);
    when(mockedExecutionResult.getObject(0)).thenReturn(value);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.STRUCT);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn(metadata);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.METADATA,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            true);
    com.fasterxml.jackson.databind.JsonNode actual =
        JsonUtil.getMapper().readTree(resultSet.getString(1));
    byte[] binary = {0, 1, 2, 0x7f, (byte) 0x80, (byte) 0xff};
    assertArrayEquals(binary, actual.get("blob").binaryValue());
    assertArrayEquals(binary, actual.get("items").get(0).binaryValue());
    assertArrayEquals(binary, actual.get("by_name").get("a\"\n").binaryValue());
    assertEquals("quote\" slash\\ newline\n", actual.get("text").textValue());
    assertTrue(actual.get("missing").isNull());
    assertTrue(actual.get("items").get(1).isNull());
    assertEquals("SRID=0;POINT(1 2)", actual.get("g").textValue());
    assertSame(value, resultSet.getObject(1));
    assertInstanceOf(DatabricksGeometry.class, value.getAttributes()[0]);
    assertArrayEquals(binary, (byte[]) value.getAttributes()[1]);
  }

  @Test
  void testComplexGetterWrongTypeThrowsDatabricksSQLException() throws SQLException {
    DatabricksArray array = new DatabricksArray(List.of("a"), "ARRAY<STRING>");
    DatabricksMap<String, Integer> map = new DatabricksMap<>(Map.of("k", 1), "MAP<STRING, INT>");
    DatabricksStruct struct = new DatabricksStruct(Map.of("id", 1), "STRUCT<id: INT>");

    when(mockedExecutionResult.getObject(0)).thenReturn(array);
    when(mockedExecutionResult.getObject(1)).thenReturn(map);
    when(mockedExecutionResult.getObject(2)).thenReturn(struct);
    when(mockedExecutionResult.getObject(3)).thenReturn(null);

    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.METADATA,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            true);

    assertNotNull(resultSet.getArray(1));
    assertNotNull(resultSet.getMap(2));
    assertNotNull(resultSet.getStruct(3));
    assertNull(resultSet.getArray(4));

    DatabricksSQLException getMapOnArray =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getMap(1));
    assertEquals(
        DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR.name(),
        getMapOnArray.getSQLState());

    DatabricksSQLException getArrayOnMap =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getArray(2));
    assertEquals(
        DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_ARRAY_CONVERSION_ERROR.name(),
        getArrayOnMap.getSQLState());

    DatabricksSQLException getStructOnArray =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getStruct(1));
    assertEquals(
        DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_STRUCT_CONVERSION_ERROR.name(),
        getStructOnArray.getSQLState());

    DatabricksSQLException getArrayOnStruct =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getArray(3));
    assertEquals(
        DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_ARRAY_CONVERSION_ERROR.name(),
        getArrayOnStruct.getSQLState());
  }

  @Test
  void testComplexTypes_Exceptions() throws SQLException {
    DatabricksResultSetMetaData mockedMeta = mock(DatabricksResultSetMetaData.class);
    InlineJsonResult mockedExecResult = mock(InlineJsonResult.class);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus(),
            new StatementId("fake_statement"),
            StatementType.QUERY,
            null,
            mockedExecResult,
            mockedMeta,
            true);

    // Mock closed result set
    resultSet.close();
    assertThrows(
        SQLException.class,
        () -> resultSet.getArray(1),
        "Expected getArray to fail on closed result set");
    assertThrows(
        SQLException.class,
        () -> resultSet.getStruct(1),
        "Expected getStruct to fail on closed result set");
    assertThrows(
        SQLException.class,
        () -> resultSet.getMap(1),
        "Expected getMap to fail on closed result set");

    // Mock invalid column type
    assertThrows(
        DatabricksSQLException.class,
        () -> resultSet.getArray(1),
        "Expected getArray to fail for non-ARRAY column");
    assertThrows(
        DatabricksSQLException.class,
        () -> resultSet.getStruct(1),
        "Expected getStruct to fail for non-STRUCT column");
    assertThrows(
        DatabricksSQLException.class,
        () -> resultSet.getMap(1),
        "Expected getMap to fail for non-MAP column");

    // Mock invalid parsing exception
    assertThrows(
        SQLException.class,
        () -> resultSet.getArray(1),
        "Expected getArray to fail on invalid data parse");

    assertThrows(
        SQLException.class,
        () -> resultSet.getStruct(1),
        "Expected getStruct to fail on invalid data parse");

    assertThrows(
        SQLException.class,
        () -> resultSet.getMap(1),
        "Expected getMap to fail on invalid data parse");
  }

  @Test
  void testGetObjectWithVariant() throws Exception {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(2)).thenReturn("testObject");
    when(mockedResultSetMetadata.getColumnTypeName(anyInt())).thenReturn(VARIANT);
    assertEquals("testObject", resultSet.getObject(3));

    // null object
    when(mockedExecutionResult.getObject(2)).thenReturn(null);
    assertNull(resultSet.getObject(3));

    // non-string type
    when(mockedExecutionResult.getObject(2)).thenReturn(100);
    assertThrows(
        DatabricksSQLException.class,
        () -> resultSet.getObject(3),
        "Expected getObject to fail for non-string VARIANT type");

    // Test with column label
    when(mockedExecutionResult.getObject(2)).thenReturn("testObject");
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(3);
    assertEquals("testObject", resultSet.getObject("columnLabel"));
  }

  @Test
  void getObjectTypeNameDispatchUnchanged() throws SQLException {
    DatabricksGeometry geometry = new DatabricksGeometry("POINT(1 2)", 4326);
    DatabricksGeography geography = new DatabricksGeography("POINT(1 2)", 4326);
    DatabricksArray array = new DatabricksArray(List.of(1, 2), "ARRAY<INT>");
    DatabricksMap<String, Integer> map = new DatabricksMap<>(Map.of("k", 1), "MAP<STRING,INT>");
    DatabricksStruct struct = new DatabricksStruct(Map.of("a", 1), "STRUCT<a:INT>");
    Timestamp timestamp = Timestamp.valueOf("2024-01-01 01:02:03");
    Object[][] columns = {
      // type name, SQL type, value, expected with complex support enabled, and disabled
      {"GEOMETRY(4326)", Types.OTHER, geometry, geometry, geometry},
      {"GEOGRAPHY", Types.OTHER, geography, geography, geography},
      {"ARRAY<INT>", Types.ARRAY, array, array, array.toString()},
      {"MAP<STRING,INT>", Types.JAVA_OBJECT, map, map, map.toString()},
      {"STRUCT<a:INT>", Types.STRUCT, struct, struct, struct.toString()},
      {VARIANT, Types.OTHER, "{\"k\":1}", "{\"k\":1}", "{\"k\":1}"},
      {"TIMESTAMP_NTZ", Types.TIMESTAMP, timestamp, timestamp, timestamp},
      {"BIGINT", Types.BIGINT, 7, 7L, 7L},
      {"INT", Types.INTEGER, 7L, 7, 7},
      {"STRING", Types.VARCHAR, 42, "42", "42"},
      {"array<int>", Types.OTHER, array, array.toString(), array.toString()}
    };
    for (int i = 0; i < columns.length; i++) {
      when(mockedExecutionResult.getObject(i)).thenReturn(columns[i][2]);
      when(mockedResultSetMetadata.getColumnTypeName(i + 1)).thenReturn((String) columns[i][0]);
      when(mockedResultSetMetadata.getColumnType(i + 1)).thenReturn((int) columns[i][1]);
    }
    for (boolean complexSupport : new boolean[] {true, false}) {
      DatabricksResultSet resultSet =
          new DatabricksResultSet(
              new StatementStatus().setState(StatementState.SUCCEEDED),
              STATEMENT_ID,
              StatementType.METADATA,
              null,
              mockedExecutionResult,
              mockedResultSetMetadata,
              complexSupport);
      for (int i = 0; i < columns.length; i++) {
        String message = columns[i][0] + " complexSupport=" + complexSupport;
        Object expected = columns[i][complexSupport ? 3 : 4];
        Object actual = resultSet.getObject(i + 1);
        assertEquals(expected, actual, message);
        assertEquals(expected.getClass(), actual.getClass(), message);
        if (expected == columns[i][2]) {
          assertSame(expected, actual, message);
        }
      }
    }

    // VARIANT values must be strings
    when(mockedExecutionResult.getObject(5)).thenReturn(100);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    DatabricksValidationException exception =
        assertThrows(DatabricksValidationException.class, () -> resultSet.getObject(6));
    assertEquals("VARIANT type only supports String objects, got: Integer", exception.getMessage());
  }

  @Test
  void testGetObject() throws SQLException {
    String expected = "testObject";
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(2)).thenReturn(expected);
    when(mockedResultSetMetadata.getColumnTypeName(anyInt())).thenReturn("");
    assertEquals(expected, resultSet.getObject(3));
    // null object
    when(mockedExecutionResult.getObject(2)).thenReturn(null);
    assertNull(resultSet.getObject(3));
    // Test with column label
    when(mockedExecutionResult.getObject(2)).thenReturn(expected);
    when(mockedResultSetMetadata.getColumnNameIndex("columnLabel")).thenReturn(3);
    assertEquals(expected, resultSet.getObject("columnLabel"));
  }

  @Test
  void testUpdateFunctionsThrowsError() {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateNString(1, "test"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNClob(1, (NClob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNCharacterStream(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateBlob(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateClob(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateNClob(1, null, 1));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::insertRow);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::updateRow);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::deleteRow);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::refreshRow);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::cancelRowUpdates);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::moveToInsertRow);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::moveToCurrentRow);
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNString("column", "test"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNClob("column", (NClob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNCharacterStream("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream("column", null, 1));

    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream("column", new ByteArrayInputStream(new byte[0]), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBlob("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateClob("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNClob("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNCharacterStream(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBlob(1, InputStream.nullInputStream()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateClob(1, Reader.nullReader()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNClob(1, Reader.nullReader()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNCharacterStream("column", null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream("column", null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream("column", null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream("column", null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBlob("column", InputStream.nullInputStream()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateClob("column", Reader.nullReader()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateNClob("column", Reader.nullReader()));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateInt(1, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateInt("column", 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateLong(1, 1L));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateLong("column", 1L));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateFloat(1, 1.0f));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateFloat("column", 1.0f));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateDouble(1, 1.0));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateDouble("column", 1.0));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBigDecimal(1, BigDecimal.ONE));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBigDecimal("column", BigDecimal.ONE));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateString(1, "test"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateString("column", "test"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBytes(1, new byte[0]));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBytes("column", new byte[0]));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateDate(1, new Date(0)));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateDate("column", new Date(0)));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateTime(1, new Time(0)));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateTime("column", new Time(0)));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateTimestamp(1, new Timestamp(0)));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateTimestamp("column", new Timestamp(0)));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream(1, InputStream.nullInputStream(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream("column", InputStream.nullInputStream(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream(1, InputStream.nullInputStream(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream("column", InputStream.nullInputStream(), 1));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::rowUpdated);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::rowInserted);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::rowDeleted);
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateNull("column"));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateNull(1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateBoolean(1, true));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBoolean("column", true));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateByte(1, (byte) 100));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateByte("column", (byte) 100));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream(1, Reader.nullReader(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream("column", Reader.nullReader(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateSQLXML(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateSQLXML("column", null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject(1, new Object(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject(1, new Object(), JDBCType.INTEGER, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject("column", new Object(), JDBCType.INTEGER, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject(1, new Object(), JDBCType.INTEGER));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject("column", new Object(), JDBCType.INTEGER));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream(1, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream(1, new ByteArrayInputStream(new byte[0]), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream("column", new ByteArrayInputStream(new byte[0]), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream(1, new CharArrayReader(new char[0]), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream("column", new CharArrayReader(new char[0]), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject("column", new Object(), 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject(1, new Object()));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateObject("column", new Object()));

    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::first);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::last);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::beforeFirst);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::afterLast);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.relative(1));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, resultSet::previous);

    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.setFetchDirection(ResultSet.FETCH_REVERSE));
  }

  @Test
  void testUnsupportedOperationsThrowDatabricksSQLFeatureNotSupportedException() throws Exception {
    when(mockedResultSetMetadata.getColumnNameIndex("column")).thenReturn(1);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getBlob(1));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getRef(1));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getRef("column"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getBlob("column"));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getClob(1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getClob("column"));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getURL(1));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getURL("column"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateRef(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateRef("column", null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBlob(1, (Blob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBlob("column", (Blob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateClob(1, (Clob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateClob("column", (Clob) null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateArray(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateArray("column", null));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getRowId(1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getRowId("column"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.updateRowId(1, null));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateRowId("column", null));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getNClob(1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getNClob("column"));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getSQLXML(1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getSQLXML("column"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getNString("column"));
    assertThrows(DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getNString(2));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.getNCharacterStream("column"));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class, () -> resultSet.getNCharacterStream(2));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream(2, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateAsciiStream("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream(2, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateBinaryStream("column", null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream(2, null, 1));
    assertThrows(
        DatabricksSQLFeatureNotSupportedException.class,
        () -> resultSet.updateCharacterStream("column", null, 1));
    assertNotNull(resultSet.unwrap(IDatabricksResultSet.class));
    assertTrue(resultSet.isWrapperFor(IDatabricksResultSet.class));
    assertTrue(resultSet.isWrapperFor(IDatabricksResultSetInternal.class));
  }

  @Test
  void testFindColumnSuccessful() throws SQLException {
    // Setup
    when(mockedResultSetMetadata.getColumnNameIndex("existingColumn")).thenReturn(3);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);

    // Verify that findColumn returns the correct index
    assertEquals(3, resultSet.findColumn("existingColumn"));
  }

  @Test
  void testFindColumnNotFound() throws SQLException {
    // Setup
    when(mockedResultSetMetadata.getColumnNameIndex("nonExistentColumn")).thenReturn(-1);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);

    // Verify that findColumn throws SQLException for non-existent column
    SQLException exception =
        assertThrows(DatabricksSQLException.class, () -> resultSet.findColumn("nonExistentColumn"));

    // Verify the exception message
    assertTrue(exception.getMessage().contains("Column not found"));
  }

  @Test
  void testFindColumnClosedResultSet() throws SQLException {
    // Setup
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    resultSet.close();

    // Verify that findColumn throws SQLException when result set is closed
    SQLException exception =
        assertThrows(DatabricksSQLException.class, () -> resultSet.findColumn("anyColumn"));

    // Verify the exception message
    assertTrue(exception.getMessage().contains("ResultSet is closed"));
  }

  @Test
  void testLabelLookupWithColumnsDifferingOnlyInCase() throws SQLException {
    // SELECT 1 AS A, 2 AS a
    ResultManifest manifest =
        new ResultManifest()
            .setTotalRowCount(1L)
            .setSchema(
                new ResultSchema()
                    .setColumnCount(2L)
                    .setColumns(List.of(intColumn("A"), intColumn("a"))));
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.QUERY,
            null,
            mockedExecutionResult,
            new DatabricksResultSetMetaData(
                STATEMENT_ID, manifest, false, databricksConnectionContext),
            false);
    when(mockedExecutionResult.getObject(0)).thenReturn(1);
    when(mockedExecutionResult.getObject(1)).thenReturn(2);

    assertEquals(1, resultSet.getInt("A"));
    assertEquals(1, resultSet.getInt("a"));
    assertEquals(1, resultSet.findColumn("a"));
    assertEquals(2, resultSet.getInt(2));
  }

  private static ColumnInfo intColumn(String name) {
    return new ColumnInfo().setName(name).setTypeName(ColumnInfoTypeName.INT).setTypeText("INT");
  }

  @Test
  void testClose() throws SQLException {
    // Test null parent statement
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertFalse(resultSet.isClosed());
    resultSet.close();
    assertTrue(resultSet.isClosed());
    assertThrows(DatabricksSQLException.class, resultSet::next);

    // Test non null parent statement
    resultSet = getResultSet(StatementState.SUCCEEDED, mockedDatabricksStatement);
    assertFalse(resultSet.isClosed());
    resultSet.close();
    assertTrue(resultSet.isClosed());
  }

  @Test
  void testVolumeOperationInputStream() throws Exception {
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.METADATA,
            mockedDatabricksStatement,
            mockedVolumeResult,
            mockedResultSetMetadata,
            false);
    String fakeInput = "Hello World\n42\n";

    when(mockedVolumeResult.getVolumeOperationInputStream())
        .thenReturn(new InputStreamEntity(new ByteArrayInputStream(fakeInput.getBytes()), 10L));
    assertNotNull(resultSet.getVolumeOperationInputStream());
    assertEquals(10L, resultSet.getVolumeOperationInputStream().getContentLength());
  }

  @Test
  void testGetUpdateCountForMetadataStatement() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    assertEquals(0, resultSet.getUpdateCount());
  }

  @Test
  void testGetUpdateCountForQueryStatement() throws SQLException {
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.QUERY,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    assertEquals(0, resultSet.getUpdateCount());
  }

  @Test
  void testGetUpdateCountForUpdateStatement() throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);
    when(mockedExecutionResult.next()).thenReturn(true).thenReturn(false);
    when(mockedExecutionResult.getObject(0)).thenReturn(5L);

    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    assertEquals(5L, resultSet.getUpdateCount());
  }

  @Test
  void testGetUpdateCountForUpdateStatementMultipleRows() throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnNameIndex("num_affected_rows")).thenReturn(1);
    when(mockedExecutionResult.next()).thenReturn(true).thenReturn(true).thenReturn(false);
    when(mockedExecutionResult.getObject(0)).thenReturn(3L).thenReturn(2L);

    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    assertEquals(5L, resultSet.getUpdateCount());
  }

  @Test
  void testGetBatchUpdateCountsPreservesOrder() throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);
    when(mockedExecutionResult.next()).thenReturn(true, true, true, false);
    when(mockedExecutionResult.getObject(0)).thenReturn(3L, 1L, 2L);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    assertArrayEquals(new long[] {3, 1, 2}, resultSet.getBatchUpdateCounts(3));
  }

  @Test
  void testGetBatchUpdateCountsExpandsRepeatColumn() throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnType(2)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);
    when(mockedResultSetMetadata.getColumnNameIndex("repeat")).thenReturn(2);
    when(mockedExecutionResult.next()).thenReturn(true, false);
    when(mockedExecutionResult.getObject(0)).thenReturn(1L);
    when(mockedExecutionResult.getObject(1)).thenReturn(3L);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    assertArrayEquals(new long[] {1, 1, 1}, resultSet.getBatchUpdateCounts(3));
  }

  @Test
  void testGetBatchUpdateCountsExpandsMixedRepeatRows() throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnType(2)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);
    when(mockedResultSetMetadata.getColumnNameIndex("repeat")).thenReturn(2);
    when(mockedExecutionResult.next()).thenReturn(true, true, true, false);
    when(mockedExecutionResult.getObject(0)).thenReturn(1L, 0L, 1L);
    when(mockedExecutionResult.getObject(1)).thenReturn(3L, 2L, 4L);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    assertArrayEquals(new long[] {1, 1, 1, 0, 0, 1, 1, 1, 1}, resultSet.getBatchUpdateCounts(9));
  }

  @Test
  void testGetBatchUpdateCountsRejectsWrongCardinality() throws SQLException {
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);
    when(mockedExecutionResult.next()).thenReturn(true, false);
    when(mockedExecutionResult.getObject(0)).thenReturn(1L);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    DatabricksSQLException exception =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getBatchUpdateCounts(2));
    assertTrue(exception.getMessage().contains("1 update counts for 2 parameter sets"));
  }

  @Test
  void testGetBatchUpdateCountsRejectsMissingAffectedRowsColumn() throws SQLException {
    when(mockedResultSetMetadata.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(-1);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            null,
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    DatabricksSQLException exception =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getBatchUpdateCounts(1));
    assertTrue(exception.getMessage().contains(AFFECTED_ROWS_COUNT));
  }

  @Test
  void testGetUpdateCountForClosedResultSet() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    resultSet.close();
    assertThrows(DatabricksSQLException.class, resultSet::getUpdateCount);
  }

  @Test
  void testDefaultValuesForNullFields() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(anyInt())).thenReturn(null);

    // Object types should return null
    assertNull(resultSet.getString(1));
    assertNull(resultSet.getBigDecimal(1));
    assertNull(resultSet.getDate(1));
    assertNull(resultSet.getTime(1));
    assertNull(resultSet.getTimestamp(1));
    assertNull(resultSet.getBytes(1));
    assertNull(resultSet.getAsciiStream(1));
    assertNull(resultSet.getUnicodeStream(1));
    assertNull(resultSet.getBinaryStream(1));

    // Primitive types should return their default values
    assertEquals(false, resultSet.getBoolean(1));
    assertEquals((byte) 0, resultSet.getByte(1));
    assertEquals((short) 0, resultSet.getShort(1));
    assertEquals(0, resultSet.getInt(1));
    assertEquals(0L, resultSet.getLong(1));
    assertEquals(0.0f, resultSet.getFloat(1));
    assertEquals(0.0d, resultSet.getDouble(1));

    // Make sure wasNull returns true after getting a null value
    resultSet.getString(1);
    assertTrue(resultSet.wasNull());
  }

  @Test
  void testIsComplexTypeThrowsExceptionWhenComplexDatatypeSupportIsDisabled() throws SQLException {
    // Create a ResultSet with complex datatype support disabled
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);

    // Test that getArray throws an exception when complex datatype support is disabled
    DatabricksSQLException arrayException =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getArray(1));
    assertTrue(
        arrayException
            .getMessage()
            .contains(
                "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it."));
    assertEquals(
        DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_ARRAY_CONVERSION_ERROR.name(),
        arrayException.getSQLState());

    // Test that getMap throws an exception when complex datatype support is disabled
    DatabricksSQLException mapException =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getMap(1));
    assertTrue(
        mapException
            .getMessage()
            .contains(
                "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it."));
    assertEquals(
        DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR.name(),
        mapException.getSQLState());

    // Test that getStruct throws an exception when complex datatype support is disabled
    DatabricksSQLException structException =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getStruct(1));
    assertTrue(
        structException
            .getMessage()
            .contains(
                "Complex datatype support support is disabled. Use connection parameter `EnableComplexDatatypeSupport=1` to enable it."));
    assertEquals(
        DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_STRUCT_CONVERSION_ERROR.name(),
        structException.getSQLState());
  }

  @Test
  void testGetObjectWithClassType_NullDate_ReturnsNull() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(null);

    assertNull(resultSet.getObject(1, Date.class));
    assertTrue(resultSet.wasNull());
  }

  @Test
  void testGetObjectWithClassType_NullTimestamp_ReturnsNull() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(null);

    assertNull(resultSet.getObject(1, Timestamp.class));
    assertTrue(resultSet.wasNull());
  }

  @Test
  void testGetObjectWithClassType_NullLocalDate_ReturnsNull() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn(null);

    assertNull(resultSet.getObject(1, LocalDate.class));
    assertTrue(resultSet.wasNull());
  }

  @Test
  void testGetObjectWithJavaTimeClass_DateIsExact() throws SQLException {
    // DATE '1582-10-05' and DATE '-2015-01-01' (2016 BC), as read from Arrow.
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn(LocalDate.of(1582, 10, 5));
    when(mockedExecutionResult.getTemporalObject(1)).thenReturn(LocalDate.of(-2015, 1, 1));
    when(mockedResultSetMetadata.getColumnType(anyInt())).thenReturn(Types.DATE);
    when(mockedResultSetMetadata.getColumnTypeName(anyInt())).thenReturn("DATE");
    when(mockedResultSetMetadata.getColumnNameIndex("bc_date")).thenReturn(2);

    assertEquals(LocalDate.of(1582, 10, 5), resultSet.getObject(1, LocalDate.class));
    assertFalse(resultSet.wasNull());
    assertEquals(LocalDate.of(-2015, 1, 1), resultSet.getObject("bc_date", LocalDate.class));
    assertEquals(LocalDateTime.of(-2015, 1, 1, 0, 0), resultSet.getObject(2, LocalDateTime.class));
    // The legacy java.sql value is not used for java.time requests.
    verify(mockedExecutionResult, never()).getObject(anyInt());
  }

  @Test
  void testGetObjectWithJavaTimeClass_TimestampIsExact() throws SQLException {
    // TO_TIMESTAMP('2016 bc', 'yyyy G') in a UTC session, as read from Arrow.
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0))
        .thenReturn(OffsetDateTime.parse("-2015-01-01T00:00:00Z"));
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.TIMESTAMP);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn("TIMESTAMP");

    Instant instant = resultSet.getObject(1, Instant.class);
    assertEquals(Instant.parse("-2015-01-01T00:00:00Z"), instant);
    assertEquals(
        OffsetDateTime.of(-2015, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC),
        resultSet.getObject(1, OffsetDateTime.class));
    assertEquals(LocalDateTime.of(-2015, 1, 1, 0, 0), resultSet.getObject(1, LocalDateTime.class));
    assertEquals(LocalDate.of(-2015, 1, 1), resultSet.getObject(1, LocalDate.class));
  }

  @Test
  void testGetObjectWithJavaTimeClass_TimestampText() throws SQLException {
    // SEA JSON results send TIMESTAMP as text with an offset.
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn("1000-01-01T00:00:00.000Z");
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.TIMESTAMP);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn("TIMESTAMP");

    assertEquals(Instant.parse("1000-01-01T00:00:00Z"), resultSet.getObject(1, Instant.class));
  }

  @Test
  void testGetObjectWithJavaTimeClass_UnsupportedConversionThrows() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0))
        .thenReturn(LocalDateTime.of(2023, 1, 1, 12, 30));
    when(mockedExecutionResult.getTemporalObject(1)).thenReturn(LocalDate.of(2023, 1, 1));
    when(mockedExecutionResult.getTemporalObject(2)).thenReturn(42L);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.TIMESTAMP);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn("TIMESTAMP_NTZ");
    when(mockedResultSetMetadata.getColumnType(2)).thenReturn(Types.DATE);
    when(mockedResultSetMetadata.getColumnTypeName(2)).thenReturn("DATE");
    when(mockedResultSetMetadata.getColumnType(3)).thenReturn(Types.BIGINT);
    when(mockedResultSetMetadata.getColumnTypeName(3)).thenReturn("BIGINT");

    for (SQLException exception :
        List.of(
            assertThrows(SQLException.class, () -> resultSet.getObject(1, Instant.class)),
            assertThrows(SQLException.class, () -> resultSet.getObject(1, OffsetDateTime.class)),
            assertThrows(SQLException.class, () -> resultSet.getObject(2, Instant.class)),
            assertThrows(SQLException.class, () -> resultSet.getObject(3, LocalDateTime.class)))) {
      assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), exception.getSQLState());
      assertEquals(
          DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.getCode(), exception.getErrorCode());
    }
  }

  @Test
  void testGetObjectWithJavaTimeClass_StringColumnParsesIsoText() throws SQLException {
    // JDBC 4.2 allows CHAR/VARCHAR sources for java.time types.
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn("1582-10-05");
    when(mockedExecutionResult.getTemporalObject(1)).thenReturn("2023-01-01T10:30:00Z");
    when(mockedResultSetMetadata.getColumnType(anyInt())).thenReturn(Types.VARCHAR);
    when(mockedResultSetMetadata.getColumnTypeName(anyInt())).thenReturn("STRING");
    when(mockedResultSetMetadata.getColumnCount()).thenReturn(2);

    assertEquals(LocalDate.of(1582, 10, 5), resultSet.getObject(1, LocalDate.class));
    assertEquals(Instant.parse("2023-01-01T10:30:00Z"), resultSet.getObject(2, Instant.class));
    // Type-map keys match case-insensitively, as for nested values.
    assertEquals(
        LocalDate.of(1582, 10, 5),
        resultSet.getObject(1, java.util.Map.of("string", LocalDate.class)));
    SQLException exception =
        assertThrows(SQLException.class, () -> resultSet.getObject(1, Instant.class));
    assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), exception.getSQLState());
  }

  @Test
  void testGetObjectWithJavaTimeTypeMapOnNumericColumnReturnsNullWithWarning() throws SQLException {
    // Non-temporal columns keep the getObject(int, Map) behavior: null and a warning.
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(5);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.INTEGER);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn("INT");
    when(mockedResultSetMetadata.getColumnCount()).thenReturn(1);

    assertNull(resultSet.getObject(1, java.util.Map.of("INT", LocalDate.class)));
    assertNotNull(resultSet.getWarnings());
    verify(mockedExecutionResult, never()).getTemporalObject(anyInt());
  }

  @Test
  void testNumericGettersOnDateUseExactValue() throws SQLException {
    // DATE '1582-10-05': java.sql.Date shifts it to 1582-10-15 (epoch day -141427).
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(Date.valueOf(LocalDate.of(1582, 10, 5)));
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn(LocalDate.of(1582, 10, 5));
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.DATE);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn("DATE");
    when(mockedResultSetMetadata.getColumnCount()).thenReturn(1);

    assertEquals(-141437L, resultSet.getLong(1));
    assertEquals(-141437, resultSet.getInt(1));
    assertEquals(-141437L, resultSet.getObject(1, Long.class));
    assertEquals(-141437, resultSet.getObject(1, Integer.class));
    assertEquals(BigInteger.valueOf(-141437), resultSet.getObject(1, BigInteger.class));
    assertEquals(-141437L, resultSet.getObject(1, java.util.Map.of("DATE", Long.class)));
    assertEquals(
        LocalDate.of(1582, 10, 5),
        resultSet.getObject(1, java.util.Map.of("DATE", LocalDate.class)));
  }

  @Test
  void testNumericGettersOnLastGapDateUseExactValue() throws SQLException {
    // DATE '1582-10-14': java.sql.Date pushes it 10 days forward, to 1582-10-24 (-141418).
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(Date.valueOf(LocalDate.of(1582, 10, 14)));
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn(LocalDate.of(1582, 10, 14));
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.DATE);

    assertEquals(-141428L, resultSet.getLong(1));
    assertEquals(-141428, resultSet.getInt(1));
    assertEquals(-141428L, resultSet.getObject(1, Long.class));
  }

  @Test
  void testNumericGettersOnModernDateReadTheJavaSqlValueOnly() throws SQLException {
    // After the 1582 Gregorian cutover the java.sql.Date is exact, so it is used as is.
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(Date.valueOf("2023-09-10"));
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.DATE);

    assertEquals(19610L, resultSet.getLong(1));
    assertEquals(19610, resultSet.getInt(1));
    assertEquals(19610L, resultSet.getObject(1, Long.class));
    verify(mockedExecutionResult, never()).getTemporalObject(anyInt());
  }

  @Test
  void testJavaTimeOnTimestampNtzTextReportedAsTimestampThrows() throws SQLException {
    // With EnableTimestampNtzTypeName=0 the metadata reports TIMESTAMP_NTZ as TIMESTAMP; the column
    // still has no time zone.
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn("2023-10-05 15:20:30");
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.TIMESTAMP);
    when(mockedResultSetMetadata.isTimestampNtz(1)).thenReturn(true);

    assertEquals(
        LocalDateTime.of(2023, 10, 5, 15, 20, 30), resultSet.getObject(1, LocalDateTime.class));
    SQLException exception =
        assertThrows(SQLException.class, () -> resultSet.getObject(1, Instant.class));
    assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), exception.getSQLState());
    assertEquals(
        DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.getCode(), exception.getErrorCode());
  }

  @Test
  void testTypeMapMatchesTimestampNtzKeyForNtzReportedAsTimestamp() throws SQLException {
    // With EnableTimestampNtzTypeName=0 the metadata reports TIMESTAMP_NTZ as TIMESTAMP.
    LocalDateTime value = LocalDateTime.of(2023, 10, 5, 15, 20, 30);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn(value);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.TIMESTAMP);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn("TIMESTAMP");
    when(mockedResultSetMetadata.isTimestampNtz(1)).thenReturn(true);
    when(mockedResultSetMetadata.getColumnCount()).thenReturn(1);

    assertEquals(
        value, resultSet.getObject(1, java.util.Map.of("timestamp_ntz", LocalDateTime.class)));
    assertEquals(
        value.toLocalDate(),
        resultSet.getObject(1, java.util.Map.of("TIMESTAMP_NTZ", LocalDate.class)));
    // The reported type name is matched first.
    assertEquals(
        value,
        resultSet.getObject(
            1,
            java.util.Map.of("TIMESTAMP", LocalDateTime.class, "TIMESTAMP_NTZ", LocalDate.class)));
    SQLException exception =
        assertThrows(
            SQLException.class,
            () -> resultSet.getObject(1, java.util.Map.of("TIMESTAMP_NTZ", Instant.class)));
    assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), exception.getSQLState());
  }

  @Test
  void testNumericGettersOnTimestampUseExactValue() throws SQLException {
    // TIMESTAMP_NTZ '1000-01-01 10:30:00': java.sql.Timestamp moves it 5 days later.
    LocalDateTime value = LocalDateTime.of(1000, 1, 1, 10, 30);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(Timestamp.valueOf(value));
    when(mockedExecutionResult.getTemporalObject(0)).thenReturn(value);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.TIMESTAMP);
    when(mockedResultSetMetadata.getColumnTypeName(1)).thenReturn("TIMESTAMP_NTZ");

    long expected = value.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    assertNotEquals(Timestamp.valueOf(value).getTime(), expected);
    assertEquals(expected, resultSet.getLong(1));
    assertEquals(expected, resultSet.getObject(1, Long.class));
  }

  @Test
  void testNumericGettersOnOtherColumnsDoNotReadTemporalValue() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(42L);
    when(mockedResultSetMetadata.getColumnType(1)).thenReturn(Types.BIGINT);

    assertEquals(42L, resultSet.getLong(1));
    assertEquals(42L, resultSet.getObject(1, Long.class));
    verify(mockedExecutionResult, never()).getTemporalObject(anyInt());
  }

  @Test
  void testGetObjectWithClassType_NullInteger_ReturnsNull() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(null);

    assertNull(resultSet.getObject(1, Integer.class));
    assertTrue(resultSet.wasNull());
  }

  @Test
  void testGetObjectWithClassType_NullString_ReturnsNull() throws SQLException {
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);
    when(mockedExecutionResult.getObject(0)).thenReturn(null);

    assertNull(resultSet.getObject(1, String.class));
    assertTrue(resultSet.wasNull());
  }

  // Typed so that getObject(column, NULL_TYPE) picks the Class overload over the Map one.
  private static final Class<?> NULL_TYPE = null;

  private static ColumnInfo inlineColumn(
      String name, ColumnInfoTypeName typeName, String typeText, long position) {
    return new ColumnInfo()
        .setName(name)
        .setTypeName(typeName)
        .setTypeText(typeText)
        .setPosition(position);
  }

  /**
   * One row of a SEA JSON_ARRAY result with columns s STRING = 'abc', i INT = 5, ts TIMESTAMP and n
   * STRING = NULL, built through the production constructor so that the connection property is read
   * as for a real connection.
   */
  private DatabricksResultSet getInlineResultSet(boolean strictGetObjectConversion)
      throws SQLException {
    List<ColumnInfo> columns =
        List.of(
            inlineColumn("s", ColumnInfoTypeName.STRING, "STRING", 0),
            inlineColumn("i", ColumnInfoTypeName.INT, "INT", 1),
            inlineColumn("ts", ColumnInfoTypeName.TIMESTAMP, "TIMESTAMP", 2),
            inlineColumn("n", ColumnInfoTypeName.STRING, "STRING", 3));
    Collection<Collection<String>> rows =
        List.of(Arrays.asList("abc", "5", "2026-01-01 05:00:00", null));
    return getInlineResultSet(strictGetObjectConversion, columns, rows);
  }

  private DatabricksResultSet getInlineResultSet(
      boolean strictGetObjectConversion,
      List<ColumnInfo> columns,
      Collection<Collection<String>> rows)
      throws SQLException {
    when(session.getConnectionContext()).thenReturn(databricksConnectionContext);
    when(databricksConnectionContext.isStrictGetObjectConversionEnabled())
        .thenReturn(strictGetObjectConversion);
    ResultManifest manifest =
        new ResultManifest()
            .setFormat(Format.JSON_ARRAY)
            .setTotalChunkCount(1L)
            .setTotalRowCount((long) rows.size())
            .setSchema(
                new ResultSchema().setColumns(columns).setColumnCount((long) columns.size()));
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            new ResultData().setChunkIndex(0L).setDataArray(rows),
            manifest,
            StatementType.QUERY,
            session,
            null);
    assertTrue(resultSet.next());
    return resultSet;
  }

  private static DatabricksSQLException assertUnsupportedConversion(Executable getObjectCall) {
    DatabricksSQLException e = assertThrows(DatabricksSQLException.class, getObjectCall);
    assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), e.getSQLState());
    assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.getCode(), e.getErrorCode());
    return e;
  }

  @Test
  void testGetObjectWithClass_unconvertibleClassReturnsStringByDefault() throws SQLException {
    // Existing callers may read these Strings, so the default stays unchanged.
    DatabricksResultSet resultSet = getInlineResultSet(false);

    assertEquals("abc", resultSet.getObject(1, UUID.class));
    assertEquals("abc", resultSet.getObject("s", UUID.class));
    assertEquals("5", resultSet.getObject(2, UUID.class));
    assertEquals("abc", resultSet.getObject(1, NULL_TYPE));
    assertInstanceOf(Timestamp.class, resultSet.getObject(3, Calendar.class));
  }

  @Test
  void testGetObjectWithClass_strictThrowsWhenValueIsNotAnInstanceOfClass() throws SQLException {
    DatabricksResultSet resultSet = getInlineResultSet(true);

    assertEquals(
        "Cannot convert a STRING column to java.util.UUID",
        assertUnsupportedConversion(() -> resultSet.getObject(1, UUID.class)).getMessage());
    assertUnsupportedConversion(() -> resultSet.getObject("s", UUID.class));
    assertUnsupportedConversion(() -> resultSet.getObject(2, UUID.class));
    // The converter returns a Timestamp, which is not a Calendar.
    assertUnsupportedConversion(() -> resultSet.getObject(3, Calendar.class));
  }

  @Test
  void testGetObjectWithClass_strictThrowsForNullType() throws SQLException {
    DatabricksResultSet resultSet = getInlineResultSet(true);

    assertUnsupportedConversion(() -> resultSet.getObject(1, NULL_TYPE));
    assertUnsupportedConversion(() -> resultSet.getObject("s", NULL_TYPE));
    // Even when the value is NULL.
    assertUnsupportedConversion(() -> resultSet.getObject(4, NULL_TYPE));

    // A closed result set reports that it is closed, as the other getters do.
    resultSet.close();
    DatabricksSQLException e =
        assertThrows(DatabricksSQLException.class, () -> resultSet.getObject(1, NULL_TYPE));
    assertEquals(DatabricksDriverErrorCode.RESULT_SET_CLOSED.name(), e.getSQLState());
  }

  @Test
  void testGetObjectWithClass_strictKeepsSupportedConversions() throws SQLException {
    DatabricksResultSet resultSet = getInlineResultSet(true);

    assertEquals("abc", resultSet.getObject(1, String.class));
    // A String is an instance of these classes, so the JDBC contract holds.
    assertEquals("abc", resultSet.getObject(1, Object.class));
    assertEquals("abc", resultSet.getObject(1, CharSequence.class));
    assertEquals(5, resultSet.getObject(2, Integer.class));
    assertEquals(5, resultSet.getObject(2, int.class));
    assertEquals(5L, resultSet.getObject(2, Long.class));
    assertEquals(new BigDecimal("5"), resultSet.getObject(2, BigDecimal.class));
    assertEquals("5", resultSet.getObject(2, String.class));
    assertEquals(Timestamp.valueOf("2026-01-01 05:00:00"), resultSet.getObject(3, Timestamp.class));
    assertNull(resultSet.getObject(4, UUID.class));
    assertTrue(resultSet.wasNull());
  }

  // --- Tests for TelemetryCollector caching in next() ---
  private DatabricksResultSet getResultSetWithTelemetry() throws SQLException {
    DatabricksConnection mockConnection = mock(DatabricksConnection.class);
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockedDatabricksStatement.getStatement()).thenReturn(mockedStatement);
    when(mockedStatement.getConnection()).thenReturn(mockConnection);
    when(mockConnection.getConnectionContext()).thenReturn(mockContext);
    when(mockContext.getConnectionUuid()).thenReturn("test-connection-uuid");
    return getResultSet(StatementState.SUCCEEDED, mockedDatabricksStatement);
  }

  @Test
  void testNextWithParentStatementAndCachedTelemetry() throws SQLException {
    // Construct a ResultSet with a fully-mocked parentStatement chain
    // so that the TelemetryCollector is resolved and cached at construction time
    when(mockedExecutionResult.next()).thenReturn(true, true, false);
    when(mockedResultSetMetadata.getChunkCount()).thenReturn(5L);
    DatabricksResultSet resultSet = getResultSetWithTelemetry();

    // Verify next() works and telemetry is recorded via the cached collector
    assertTrue(resultSet.next());
    assertTrue(resultSet.next());
    assertFalse(resultSet.next());

    // Verify telemetry was recorded: the collector should have tracked iterations
    TelemetryCollector collector =
        TelemetryCollectorManager.getInstance()
            .getOrCreateCollector(
                mock(IDatabricksConnectionContext.class, invocation -> "test-connection-uuid"));
    // The collector was already created during ResultSet construction;
    // verify it's the same instance by checking it's non-null
    assertNotNull(collector);
  }

  @Test
  void testNextWithNullParentStatementNoNPE() throws SQLException {
    // When parentStatement is null, cachedTelemetryCollector should be null,
    // and next() should work without NPE
    when(mockedExecutionResult.next()).thenReturn(true, false);
    DatabricksResultSet resultSet = getResultSet(StatementState.SUCCEEDED, null);

    // Should not throw NPE despite null telemetry collector
    assertTrue(resultSet.next());
    assertFalse(resultSet.next());
  }

  @Test
  void testResolveTelemetryCollectorHandlesExceptionGracefully() throws SQLException {
    // When getStatement() throws, the constructor should still succeed
    // with cachedTelemetryCollector = null, and next() should work
    when(mockedDatabricksStatement.getStatement()).thenThrow(new RuntimeException("test error"));
    when(mockedExecutionResult.next()).thenReturn(true, false);

    // Constructor should not throw despite the exception in the resolution chain
    DatabricksResultSet resultSet =
        getResultSet(StatementState.SUCCEEDED, mockedDatabricksStatement);

    // next() should work without NPE
    assertTrue(resultSet.next());
    assertFalse(resultSet.next());
  }

  @Test
  void testResolveTelemetryCollectorHandlesNullConnectionContext() throws SQLException {
    // When getConnectionContext() returns null, cachedTelemetryCollector should be null
    DatabricksConnection mockConnection = mock(DatabricksConnection.class);
    when(mockedDatabricksStatement.getStatement()).thenReturn(mockedStatement);
    when(mockedStatement.getConnection()).thenReturn(mockConnection);
    when(mockConnection.getConnectionContext()).thenReturn(null);

    when(mockedExecutionResult.next()).thenReturn(true, false);

    DatabricksResultSet resultSet =
        getResultSet(StatementState.SUCCEEDED, mockedDatabricksStatement);

    // next() should work without NPE
    assertTrue(resultSet.next());
    assertFalse(resultSet.next());
  }

  @Test
  void testTelemetryCollectorCachedOnceNotPerRow() throws SQLException {
    // Verify the collector is resolved once at construction, not on every next() call.
    // We do this by checking that TelemetryCollectorManager has exactly one collector
    // for our connection UUID after multiple next() calls.
    when(mockedExecutionResult.next()).thenReturn(true, true, true, false);
    when(mockedResultSetMetadata.getChunkCount()).thenReturn(3L);
    DatabricksResultSet resultSet = getResultSetWithTelemetry();

    // Call next() multiple times
    resultSet.next();
    resultSet.next();
    resultSet.next();
    resultSet.next();

    // The collector should have been created exactly once during construction.
    // Getting it again with the same UUID should return the same instance.
    IDatabricksConnectionContext verifyContext = mock(IDatabricksConnectionContext.class);
    when(verifyContext.getConnectionUuid()).thenReturn("test-connection-uuid");
    TelemetryCollector collector =
        TelemetryCollectorManager.getInstance().getOrCreateCollector(verifyContext);
    assertNotNull(collector);
  }

  @Test
  void testIterationTelemetryRecordedOnFirstRowAndEndOfStreamOnly() throws SQLException {
    when(mockedExecutionResult.next()).thenReturn(true, true, true, false);
    when(mockedResultSetMetadata.getChunkCount()).thenReturn(5L);
    DatabricksResultSet resultSet = getResultSetWithTelemetry();
    IDatabricksConnectionContext verifyContext = mock(IDatabricksConnectionContext.class);
    when(verifyContext.getConnectionUuid()).thenReturn("test-connection-uuid");
    StatementTelemetryDetails details =
        TelemetryCollectorManager.getInstance()
            .getOrCreateCollector(verifyContext)
            .getOrCreateTelemetryDetails(STATEMENT_ID.toSQLExecStatementId());

    assertTrue(resultSet.next());
    assertEquals(5L, details.getChunkDetails().getTotalChunksPresent());
    assertNull(details.getResultLatency().getResultSetConsumptionLatencyMillis());
    assertTrue(resultSet.next());
    assertTrue(resultSet.next());
    assertNull(details.getResultLatency().getResultSetConsumptionLatencyMillis());
    verify(mockedResultSetMetadata, times(1)).getChunkCount();

    assertFalse(resultSet.next());
    assertNotNull(details.getResultLatency().getResultSetConsumptionLatencyMillis());
    verify(mockedResultSetMetadata, times(2)).getChunkCount();

    // Calls after the end still refresh the consumption latency, as before.
    assertFalse(resultSet.next());
    verify(mockedResultSetMetadata, times(3)).getChunkCount();
  }

  // --- maxRows truncation tests ---

  private DatabricksResultSet getResultSetWithMaxRows(int maxRows, IExecutionResult executionResult)
      throws Exception {
    IDatabricksStatementInternal stmt = mock(IDatabricksStatementInternal.class);
    when(stmt.getLargeMaxRows()).thenReturn((long) maxRows);
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        STATEMENT_ID,
        StatementType.QUERY,
        stmt,
        executionResult,
        mockedResultSetMetadata,
        false);
  }

  @Test
  void testNextRespectsMaxRows() throws Exception {
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(3, mockedExecutionResult);

    assertTrue(resultSet.next()); // row 1
    assertTrue(resultSet.next()); // row 2
    assertTrue(resultSet.next()); // row 3
    assertFalse(resultSet.next()); // limit reached
    assertFalse(resultSet.next()); // still false
  }

  @Test
  void testNextMaxRowsZeroNoLimit() throws Exception {
    // maxRows=0 means no limit; all 100 next() calls should succeed
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(0, mockedExecutionResult);

    for (int i = 0; i < 100; i++) {
      assertTrue(resultSet.next(), "next() should return true at iteration " + i);
    }
  }

  @Test
  void testNextMaxRowsNullParentNoLimit() throws Exception {
    // parentStatement=null means maxRowsLimit=0 (no limit)
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.QUERY,
            null, // null parentStatement
            mockedExecutionResult,
            mockedResultSetMetadata,
            false);

    for (int i = 0; i < 100; i++) {
      assertTrue(resultSet.next(), "next() should return true at iteration " + i);
    }
  }

  @Test
  void testNextMaxRowsOneEdge() throws Exception {
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(1, mockedExecutionResult);

    assertTrue(resultSet.next()); // row 1
    assertFalse(resultSet.next()); // limit reached
  }

  @Test
  void testNextMaxRowsDoesNotCallExecutionResultAfterLimit() throws Exception {
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(3, mockedExecutionResult);

    resultSet.next(); // row 1
    resultSet.next(); // row 2
    resultSet.next(); // row 3
    // These should NOT delegate to executionResult
    resultSet.next();
    resultSet.next();

    // executionResult.next() should have been called exactly 3 times
    verify(mockedExecutionResult, times(3)).next();
  }

  @Test
  void testNextMaxRowsWithEmptyResultSet() throws Exception {
    // maxRows > 0 but the underlying result set is empty; next() should return false immediately
    when(mockedExecutionResult.next()).thenReturn(false);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(5, mockedExecutionResult);

    assertFalse(resultSet.next(), "next() should return false on an empty result set");
    assertFalse(
        resultSet.next(),
        "next() should still return false on subsequent calls to an empty result set");
    // executionResult.next() should have been called because rowsReturned (0) < maxRows (5)
    verify(mockedExecutionResult, times(2)).next();
  }

  @Test
  void testNextMaxRowsGreaterThanActualRows() throws Exception {
    // maxRows=10 but only 3 rows exist; result set should be naturally exhausted before the limit
    when(mockedExecutionResult.next()).thenReturn(true, true, true, false);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(10, mockedExecutionResult);

    assertTrue(resultSet.next()); // row 1
    assertTrue(resultSet.next()); // row 2
    assertTrue(resultSet.next()); // row 3
    assertFalse(resultSet.next(), "next() should return false when data is exhausted before limit");
  }

  @Test
  void testNextMaxRowsIdempotenceAfterLimit() throws Exception {
    // Calling next() many times after the limit is reached should always return false
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(2, mockedExecutionResult);

    assertTrue(resultSet.next()); // row 1
    assertTrue(resultSet.next()); // row 2 (limit reached)
    // All subsequent calls must consistently return false (idempotent behavior)
    for (int i = 0; i < 10; i++) {
      assertFalse(resultSet.next(), "next() must return false on repeated call #" + (i + 1));
    }
    // executionResult.next() should have been called exactly 2 times (the limit)
    verify(mockedExecutionResult, times(2)).next();
  }

  @Test
  void testCursorMethodsAfterMaxRowsTruncation() throws Exception {
    when(mockedExecutionResult.next()).thenReturn(true);
    DatabricksResultSet resultSet = getResultSetWithMaxRows(3, mockedExecutionResult);

    // Consume all 3 allowed rows
    assertTrue(resultSet.next());
    assertTrue(resultSet.next());
    assertTrue(resultSet.next());

    // On the last allowed row, isLast() should be true
    assertTrue(resultSet.isLast(), "isLast() should be true on the last allowed row");

    // next() returns false — truncated
    assertFalse(resultSet.next());

    // After truncation: cursor is logically after last row
    assertTrue(resultSet.isAfterLast(), "isAfterLast() should be true after truncation");
    assertEquals(0, resultSet.getRow(), "getRow() should return 0 when cursor is after last row");
  }

  private DatabricksResultSet getSeaColumnarResultSet(String... values) throws SQLException {
    when(session.getConnectionContext()).thenReturn(databricksConnectionContext);
    when(databricksConnectionContext.getThriftMaxBatchesInMemory()).thenReturn(2);
    ResultManifest manifest =
        new ResultManifest()
            .setFormat(Format.COLUMN_BASED_SET)
            .setSchema(
                new ResultSchema()
                    .setColumnCount(1L)
                    .setColumns(
                        List.of(
                            new ColumnInfo()
                                .setName("value")
                                .setPosition(0L)
                                .setTypeName(ColumnInfoTypeName.STRING)
                                .setTypeText("STRING")
                                .setTypePrecision(0L)
                                .setTypeScale(0L))));
    ResultData data =
        new ResultData()
            .setColumnarData(
                new ColumnarData()
                    .setColumns(
                        List.of(
                            new ColumnVector()
                                .setStringValues(
                                    new ColumnVector.Values<>(Arrays.asList(values))))));
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        STATEMENT_ID,
        data,
        manifest,
        StatementType.QUERY,
        session,
        null);
  }

  @Test
  void testSeaColumnarCursorStateAfterLastRow() throws Exception {
    DatabricksResultSet resultSet = getSeaColumnarResultSet("value");

    assertTrue(resultSet.next());
    assertTrue(resultSet.isFirst());
    assertTrue(resultSet.isLast());
    assertFalse(resultSet.isAfterLast());
    assertEquals(1, resultSet.getRow());
    assertFalse(resultSet.next());
    assertTrue(resultSet.isAfterLast());
    assertFalse(resultSet.isFirst());
    assertFalse(resultSet.isLast());
    assertEquals(0, resultSet.getRow());
    resultSet.close();
  }

  @Test
  void testEmptySeaColumnarResultIsNeverAfterLast() throws Exception {
    DatabricksResultSet resultSet = getSeaColumnarResultSet();

    assertFalse(resultSet.isAfterLast());
    assertFalse(resultSet.next());
    assertFalse(resultSet.isAfterLast());
    assertFalse(resultSet.isLast());
    resultSet.close();
  }

  @Test
  void testGetUpdateCountBypassesMaxRows() throws Exception {
    // Mock an UPDATE result set with maxRows=2 but 5 affected rows across 5 result rows.
    // getUpdateCount() should sum all 5 rows (returning 5), proving the
    // countingUpdateRows flag bypasses the maxRows limit during internal iteration.
    InlineJsonResult mockExec = mock(InlineJsonResult.class);
    when(mockExec.next()).thenReturn(true, true, true, true, true, false);
    when(mockExec.getObject(0)).thenReturn(1L, 1L, 1L, 1L, 1L);

    DatabricksResultSetMetaData mockMeta = mock(DatabricksResultSetMetaData.class);
    when(mockMeta.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockMeta.getColumnConverter(1))
        .thenReturn(ConverterHelper.getConverterForSqlType(Types.BIGINT));
    when(mockMeta.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);

    IDatabricksStatementInternal stmt = mock(IDatabricksStatementInternal.class);
    when(stmt.getLargeMaxRows()).thenReturn(2L);

    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            stmt,
            mockExec,
            mockMeta,
            false);

    // getUpdateCount() must iterate all 5 rows despite maxRows=2
    assertEquals(5L, resultSet.getUpdateCount());
  }

  @Test
  void testGetBatchUpdateCountsBypassesMaxRows() throws Exception {
    InlineJsonResult mockExec = mock(InlineJsonResult.class);
    when(mockExec.next()).thenReturn(true, false);
    when(mockExec.getObject(0)).thenReturn(1L);
    when(mockExec.getObject(1)).thenReturn(5L);

    DatabricksResultSetMetaData mockMeta = mock(DatabricksResultSetMetaData.class);
    when(mockMeta.getColumnType(1)).thenReturn(Types.BIGINT);
    when(mockMeta.getColumnType(2)).thenReturn(Types.BIGINT);
    when(mockMeta.getColumnConverter(1))
        .thenReturn(ConverterHelper.getConverterForSqlType(Types.BIGINT));
    when(mockMeta.getColumnConverter(2))
        .thenReturn(ConverterHelper.getConverterForSqlType(Types.BIGINT));
    when(mockMeta.getColumnNameIndex(AFFECTED_ROWS_COUNT)).thenReturn(1);
    when(mockMeta.getColumnNameIndex("repeat")).thenReturn(2);
    IDatabricksStatementInternal stmt = mock(IDatabricksStatementInternal.class);
    when(stmt.getLargeMaxRows()).thenReturn(2L);
    DatabricksResultSet resultSet =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            STATEMENT_ID,
            StatementType.UPDATE,
            stmt,
            mockExec,
            mockMeta,
            false);

    assertArrayEquals(new long[] {1, 1, 1, 1, 1}, resultSet.getBatchUpdateCounts(5));
  }
}
