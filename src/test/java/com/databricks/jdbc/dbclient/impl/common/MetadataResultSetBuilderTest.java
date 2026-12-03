package com.databricks.jdbc.dbclient.impl.common;

import static com.databricks.jdbc.common.MetadataResultConstants.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.DatabricksResultSet;
import com.databricks.jdbc.api.impl.DatabricksResultSetMetaData;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.Nullable;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.DatabricksThreadContextHolder;
import com.databricks.jdbc.model.client.thrift.generated.TColumnDesc;
import com.databricks.jdbc.model.client.thrift.generated.TGetResultSetMetadataResp;
import com.databricks.jdbc.model.client.thrift.generated.TPrimitiveTypeEntry;
import com.databricks.jdbc.model.client.thrift.generated.TTableSchema;
import com.databricks.jdbc.model.client.thrift.generated.TTypeDesc;
import com.databricks.jdbc.model.client.thrift.generated.TTypeEntry;
import com.databricks.jdbc.model.client.thrift.generated.TTypeId;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ResultColumn;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.sdk.service.sql.StatementState;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class MetadataResultSetBuilderTest {

  @Mock private IDatabricksConnectionContext connectionContext;
  private MetadataResultSetBuilder metadataResultSetBuilder;

  @BeforeEach
  void setUp() {
    metadataResultSetBuilder = new MetadataResultSetBuilder(connectionContext);
  }

  @AfterEach
  void tearDown() {
    DatabricksThreadContextHolder.clearAllContext();
  }

  @Test
  void testTypeInfoRowsAreOrderedByDataType() throws SQLException {
    List<Integer> actualDataTypes = new ArrayList<>();
    try (DatabricksResultSet resultSet = metadataResultSetBuilder.getTypeInfoResult()) {
      while (resultSet.next()) {
        actualDataTypes.add(resultSet.getInt("DATA_TYPE"));
      }
    }

    assertFalse(actualDataTypes.isEmpty(), "TYPE_INFO should contain at least one row");
    List<Integer> sortedDataTypes = new ArrayList<>(actualDataTypes);
    sortedDataTypes.sort(Integer::compareTo);
    assertEquals(
        sortedDataTypes,
        actualDataTypes,
        "TYPE_INFO rows should be ordered by DATA_TYPE as required by DatabaseMetaData");
  }

  @Test
  void testThriftNativeFormattingMatchesRawThriftBuilder() throws SQLException {
    assertNativeFormattingMatchesThrift(
        resultSet -> metadataResultSetBuilder.getFunctionsResult(resultSet, "catalog"),
        rows -> metadataResultSetBuilder.getFunctionsResult("catalog", rows),
        FUNCTION_COLUMNS);
    assertNativeFormattingMatchesThrift(
        metadataResultSetBuilder::getCatalogsResult,
        metadataResultSetBuilder::getCatalogsResult,
        CATALOG_COLUMNS);
    assertNativeFormattingMatchesThrift(
        resultSet -> metadataResultSetBuilder.getSchemasResult(resultSet, "catalog"),
        metadataResultSetBuilder::getSchemasResult,
        SCHEMA_COLUMNS);
    assertNativeFormattingMatchesThrift(
        resultSet ->
            metadataResultSetBuilder.getTablesResult(resultSet, null, new String[] {"TABLE"}),
        rows -> metadataResultSetBuilder.getTablesResult(null, new String[] {"TABLE"}, rows),
        TABLE_COLUMNS);
    assertNativeFormattingMatchesThrift(
        metadataResultSetBuilder::getPrimaryKeysResult,
        metadataResultSetBuilder::getPrimaryKeysResult,
        PRIMARY_KEYS_COLUMNS);
    assertNativeFormattingMatchesThrift(
        metadataResultSetBuilder::getImportedKeysResult,
        metadataResultSetBuilder::getImportedKeys,
        IMPORTED_KEYS_COLUMNS);
  }

  @Test
  void testThriftNativeGetColumnsFormattingMatchesRawThriftBuilder() throws SQLException {
    List<Object> nativeRow =
        Arrays.asList(
            "catalog",
            "schema",
            "table",
            "column",
            Types.INTEGER,
            "INT",
            10,
            null,
            0,
            10,
            1,
            null,
            null,
            Types.INTEGER,
            null,
            null,
            0,
            "YES",
            null,
            null,
            null,
            null,
            "YES");
    DatabricksResultSet actual =
        metadataResultSetBuilder.getColumnsResult(
            nativeMetadataResult(List.of(new ArrayList<>(nativeRow))));
    DatabricksResultSet expected =
        metadataResultSetBuilder.getColumnsResult(List.of(new ArrayList<>(nativeRow)));

    assertResultSetsEqual(expected, actual);
  }

  @Test
  void testLegacyMetadataResultWithNativeColumnCountIsTransformed() throws SQLException {
    DatabricksResultSet resultSet =
        mockMetadataResultSetWithColumnNames(
            List.of(
                "functionName",
                "namespace",
                "catalogName",
                "remarks",
                "functionType",
                "specificName"));
    when(resultSet.next()).thenReturn(false);

    assertNotSame(resultSet, metadataResultSetBuilder.getFunctionsResult(resultSet, "catalog"));
    verify(resultSet).next();
  }

  private void assertNativeFormattingMatchesThrift(
      MetadataResultCall nativeCall, RawRowsResultCall thriftCall, List<ResultColumn> columns)
      throws SQLException {
    List<Object> row = metadataRow(columns);
    DatabricksResultSet actual =
        nativeCall.execute(nativeMetadataResult(List.of(new ArrayList<>(row))));
    DatabricksResultSet expected = thriftCall.execute(List.of(new ArrayList<>(row)));

    assertResultSetsEqual(expected, actual);
  }

  private DatabricksResultSet nativeMetadataResult(List<List<Object>> rows) throws SQLException {
    DatabricksResultSet resultSet = mock(DatabricksResultSet.class);
    ResultSetMetaData metadata = mock(ResultSetMetaData.class);
    AtomicInteger rowIndex = new AtomicInteger(-1);
    when(resultSet.isThriftNativeMetadataResult()).thenReturn(true);
    when(resultSet.getMetaData()).thenReturn(metadata);
    when(metadata.getColumnCount()).thenReturn(rows.get(0).size());
    when(resultSet.next()).thenAnswer(ignored -> rowIndex.incrementAndGet() < rows.size());
    when(resultSet.getObject(anyInt()))
        .thenAnswer(
            invocation ->
                rows.get(rowIndex.get()).get(invocation.getArgument(0, Integer.class) - 1));
    return resultSet;
  }

  private void assertResultSetsEqual(DatabricksResultSet expected, DatabricksResultSet actual)
      throws SQLException {
    ResultSetMetaData expectedMetadata = expected.getMetaData();
    ResultSetMetaData actualMetadata = actual.getMetaData();
    int columnCount = expectedMetadata.getColumnCount();
    assertEquals(columnCount, actualMetadata.getColumnCount());
    for (int columnIndex = 1; columnIndex <= columnCount; columnIndex++) {
      assertEquals(
          expectedMetadata.getColumnName(columnIndex), actualMetadata.getColumnName(columnIndex));
      assertEquals(
          expectedMetadata.getColumnType(columnIndex), actualMetadata.getColumnType(columnIndex));
      assertEquals(
          expectedMetadata.getColumnTypeName(columnIndex),
          actualMetadata.getColumnTypeName(columnIndex));
      assertEquals(
          expectedMetadata.getPrecision(columnIndex), actualMetadata.getPrecision(columnIndex));
      assertEquals(expectedMetadata.getScale(columnIndex), actualMetadata.getScale(columnIndex));
      assertEquals(
          expectedMetadata.isNullable(columnIndex), actualMetadata.isNullable(columnIndex));
    }
    while (expected.next()) {
      assertTrue(actual.next());
      for (int columnIndex = 1; columnIndex <= columnCount; columnIndex++) {
        assertEquals(expected.getObject(columnIndex), actual.getObject(columnIndex));
      }
    }
    assertFalse(actual.next());
  }

  private List<Object> metadataRow(List<ResultColumn> columns) {
    List<Object> row = new ArrayList<>(columns.size());
    for (int columnIndex = 1; columnIndex <= columns.size(); columnIndex++) {
      row.add(metadataValue(columns.get(columnIndex - 1), columnIndex));
    }
    return row;
  }

  private Object metadataValue(ResultColumn column, int columnIndex) {
    if (TABLE_TYPE_COLUMN.getColumnName().equals(column.getColumnName())) {
      return "TABLE";
    }
    switch (column.getColumnTypeInt()) {
      case Types.SMALLINT:
        return (short) columnIndex;
      case Types.INTEGER:
        return columnIndex;
      case Types.BIT:
        return true;
      default:
        return "value-" + columnIndex;
    }
  }

  @Test
  void testThriftNativeTablesStillApplyTableTypeFilter() throws SQLException {
    DatabricksResultSet result =
        metadataResultSetBuilder.getTablesResult(
            nativeMetadataResult(List.of(metadataRow(TABLE_COLUMNS))),
            null,
            new String[] {"NONEXISTENT_TYPE"});

    assertFalse(result.next());
  }

  @Test
  void testThriftNativeTablesStillApplyExactCatalogFilter() throws SQLException {
    List<Object> mismatchedCatalogRow = metadataRow(TABLE_COLUMNS);
    mismatchedCatalogRow.set(0, "comparator_tests");
    List<Object> nullCatalogRow = new ArrayList<>(mismatchedCatalogRow);
    nullCatalogRow.set(0, null);

    DatabricksResultSet result =
        metadataResultSetBuilder.getTablesResult(
            nativeMetadataResult(List.of(mismatchedCatalogRow, nullCatalogRow)),
            "COMPARATOR-TESTS",
            new String[] {"TABLE"});

    assertFalse(result.next());
  }

  @Test
  void testThriftNativeCrossReferenceStillFiltersParentTable() throws SQLException {
    List<Object> matchingRow = metadataRow(CROSS_REFERENCE_COLUMNS);
    matchingRow.set(0, "parent-catalog");
    matchingRow.set(1, "parent-schema");
    matchingRow.set(2, "parent-table");
    List<Object> nonMatchingRow = new ArrayList<>(matchingRow);
    nonMatchingRow.set(2, "other-parent-table");

    DatabricksResultSet result =
        metadataResultSetBuilder.getCrossReferenceKeysResult(
            nativeMetadataResult(List.of(matchingRow, nonMatchingRow)),
            "PARENT-CATALOG",
            "PARENT-SCHEMA",
            "PARENT-TABLE");

    assertTrue(result.next());
    assertEquals("parent-catalog", result.getString("PKTABLE_CAT"));
    assertEquals("parent-schema", result.getString("PKTABLE_SCHEM"));
    assertEquals("parent-table", result.getString("PKTABLE_NAME"));
    assertFalse(result.next());
  }

  @Test
  void testThriftNativeFunctionsUseThriftPostProcessing() throws SQLException {
    List<Object> row =
        new ArrayList<>(
            Arrays.asList(
                "server-catalog", "schema", "function", null, (short) 1, "specific-name"));
    DatabricksResultSet actual =
        metadataResultSetBuilder.getFunctionsResult(
            nativeMetadataResult(List.of(new ArrayList<>(row))), "requested-catalog");
    DatabricksResultSet expected =
        metadataResultSetBuilder.getFunctionsResult(
            "requested-catalog", List.of(new ArrayList<>(row)));

    assertResultSetsEqual(expected, actual);
  }

  private DatabricksResultSet mockMetadataResultSetWithColumnNames(List<String> columnNames)
      throws SQLException {
    DatabricksResultSet resultSet = mock(DatabricksResultSet.class);
    ResultSetMetaData metadata = mock(ResultSetMetaData.class);
    when(resultSet.getMetaData()).thenReturn(metadata);
    when(metadata.getColumnCount()).thenReturn(columnNames.size());
    for (int i = 0; i < columnNames.size(); i++) {
      when(metadata.getColumnName(i + 1)).thenReturn(columnNames.get(i));
    }
    return resultSet;
  }

  @FunctionalInterface
  private interface MetadataResultCall {
    DatabricksResultSet execute(DatabricksResultSet resultSet) throws SQLException;
  }

  @FunctionalInterface
  private interface RawRowsResultCall {
    DatabricksResultSet execute(List<List<Object>> rows) throws SQLException;
  }

  @Test
  void testGetCode() {
    assert metadataResultSetBuilder.getCode("STRING") == 12;
    assert metadataResultSetBuilder.getCode("INT") == 4;
    assert metadataResultSetBuilder.getCode("DOUBLE") == 8;
    assert metadataResultSetBuilder.getCode("FLOAT") == 6;
    assert metadataResultSetBuilder.getCode("BOOLEAN") == 16;
    assert metadataResultSetBuilder.getCode("DATE") == 91;
    assert metadataResultSetBuilder.getCode("TIME") == 92;
    assert metadataResultSetBuilder.getCode("TIMESTAMP_NTZ") == 93;
    assert metadataResultSetBuilder.getCode("TIMESTAMP") == 93;
    assert metadataResultSetBuilder.getCode("DECIMAL") == 3;
    assert metadataResultSetBuilder.getCode("BINARY") == -2;
    assert metadataResultSetBuilder.getCode("ARRAY") == 2003;
    assert metadataResultSetBuilder.getCode("MAP") == 2002;
    assert metadataResultSetBuilder.getCode("STRUCT") == 2002;
    assert metadataResultSetBuilder.getCode("UNIONTYPE") == 2002;
    assert metadataResultSetBuilder.getCode("BYTE") == -6;
    assert metadataResultSetBuilder.getCode("SHORT") == 5;
    assert metadataResultSetBuilder.getCode("LONG") == -5;
    assert metadataResultSetBuilder.getCode("NULL") == 0;
    assert metadataResultSetBuilder.getCode("VOID") == 0;
    assert metadataResultSetBuilder.getCode("CHAR") == 1;
    assert metadataResultSetBuilder.getCode("VARCHAR") == 12;
    assert metadataResultSetBuilder.getCode("CHARACTER") == 1;
    assert metadataResultSetBuilder.getCode("BIGINT") == -5;
    assert metadataResultSetBuilder.getCode("TINYINT") == -6;
    assert metadataResultSetBuilder.getCode("SMALLINT") == 5;
    assert metadataResultSetBuilder.getCode("INTEGER") == 4;
    assert metadataResultSetBuilder.getCode("VARIANT") == 1111;
    assert metadataResultSetBuilder.getCode("GEOMETRY") == 1111;
    assert metadataResultSetBuilder.getCode("GEOGRAPHY") == 1111;
    assert metadataResultSetBuilder.getCode("INTERVAL") == 12;
    assert metadataResultSetBuilder.getCode("INTERVAL YEAR") == 12;
  }

  private static Stream<Arguments> provideSqlTypesAndExpectedSizes() {
    return Stream.of(
        Arguments.of(Types.TIME, 6),
        Arguments.of(Types.DATE, 6),
        Arguments.of(Types.TIMESTAMP, 16),
        Arguments.of(Types.NUMERIC, 40),
        Arguments.of(Types.DECIMAL, 40),
        Arguments.of(Types.REAL, 4),
        Arguments.of(Types.INTEGER, 4),
        Arguments.of(Types.FLOAT, 8),
        Arguments.of(Types.DOUBLE, 8),
        Arguments.of(Types.BIGINT, 8),
        Arguments.of(Types.BINARY, 32767),
        Arguments.of(Types.BIT, 1),
        Arguments.of(Types.BOOLEAN, 1),
        Arguments.of(Types.TINYINT, 1),
        Arguments.of(Types.SMALLINT, 2),
        Arguments.of(999, 0) // default case
        );
  }

  private static Stream<Arguments> charOctetArguments() {
    return Stream.of(
        Arguments.of("VARCHAR(100)", 100),
        Arguments.of("CHAR(255)", 255),
        Arguments.of("CHAR(123)", 123),
        Arguments.of("VARCHAR(", 0),
        Arguments.of("VARCHAR(100,200)", 100),
        Arguments.of("VARCHAR(50,30)", 50),
        Arguments.of("INT", 0),
        Arguments.of("VARCHAR()", 0),
        Arguments.of("VARCHAR(abc)", 0),
        Arguments.of("INTERVAL YEAR", 0));
  }

  private static Stream<Arguments> charOctetArgumentsVarchar() {
    return Stream.of(
        Arguments.of("VARCHAR", 255), Arguments.of("CHAR", 255), Arguments.of("TEXT", 255));
  }

  private static Stream<Arguments> stripTypeNameArguments() {
    return Stream.of(
        Arguments.of("VARCHAR(100)", "VARCHAR"),
        Arguments.of("VARCHAR", "VARCHAR"),
        Arguments.of("CHAR(255)", "CHAR"),
        Arguments.of("TEXT", "TEXT"),
        Arguments.of("VARCHAR()", "VARCHAR"),
        Arguments.of("VARCHAR(100,200)", "VARCHAR"),
        Arguments.of("CHAR(123)", "CHAR"),
        Arguments.of("ARRAY<DOUBLE>", "ARRAY<DOUBLE>"),
        Arguments.of("MAP<STRING,ARRAY<INT>>", "MAP<STRING,ARRAY<INT>>"),
        Arguments.of("STRUCT<A:INT,B:STRING>", "STRUCT<A:INT,B:STRING>"),
        Arguments.of("ARRAY<DOUBLE>(100)", "ARRAY<DOUBLE>"),
        Arguments.of("MAP<STRING,INT>(50)", "MAP<STRING,INT>"),
        Arguments.of(null, null),
        Arguments.of("", ""),
        Arguments.of("INTEGER(10,5)", "INTEGER"),
        Arguments.of("ARRAY<DECIMAL(10,2)>", "ARRAY<DECIMAL(10,2)>"));
  }

  private static Stream<Arguments> stripBaseTypeNameArguments() {
    return Stream.of(
        Arguments.of("VARCHAR(100)", "VARCHAR"),
        Arguments.of("VARCHAR", "VARCHAR"),
        Arguments.of("CHAR(255)", "CHAR"),
        Arguments.of("TEXT", "TEXT"),
        Arguments.of("VARCHAR(", "VARCHAR"),
        Arguments.of("VARCHAR(100,200)", "VARCHAR"),
        Arguments.of("CHAR(123)", "CHAR"),
        Arguments.of("ARRAY<DOUBLE>", "ARRAY"),
        Arguments.of("MAP<STRING,ARRAY<INT>>", "MAP"),
        Arguments.of("STRUCT<A:INT,B:STRING>", "STRUCT"),
        Arguments.of("ARRAY<DOUBLE>(100)", "ARRAY"),
        Arguments.of("MAP<STRING,INT>(50)", "MAP"),
        Arguments.of(null, null),
        Arguments.of("", ""),
        Arguments.of("INTEGER(10,5)", "INTEGER"));
  }

  private static Stream<Arguments> getBufferLengthArguments() {
    return Stream.of(
        // Null or empty typeVal
        Arguments.of(null, 0),
        Arguments.of("", 0),

        // Simple types without length specification
        Arguments.of("DATE", 6),
        Arguments.of("TIMESTAMP", 16),
        Arguments.of("BINARY", 32767),
        Arguments.of("INT", 4),

        // Types with length specification
        Arguments.of("CHAR(10)", 10),
        Arguments.of("VARCHAR(50)", 50),
        Arguments.of("DECIMAL(10,2)", 40),
        Arguments.of("NUMERIC(20)", 40));
  }

  private static Stream<Arguments> getBufferLengthArgumentsVarchar() {
    return Stream.of(
        Arguments.of("STRING", 255),
        Arguments.of("CHAR", 255),
        Arguments.of("VARCHAR", 255),
        Arguments.of("TEXT", 255));
  }

  private static Stream<Arguments> extractPrecisionArguments() {
    return Stream.of(
        Arguments.of("DECIMAL(100)", 100),
        Arguments.of("DECIMAL", 10),
        Arguments.of("DECIMAL(5,2)", 5));
  }

  private static Stream<Arguments> getSizeFromTypeValArguments() {
    return Stream.of(
        Arguments.of("VARCHAR(100)", 100),
        Arguments.of("VARCHAR", -1),
        Arguments.of("char(10)", 10),
        Arguments.of("", -1));
  }

  private static Stream<Arguments> getRowsTableTypeColumnArguments() {
    return Stream.of(
        Arguments.of("TABLE", "TABLE"),
        Arguments.of("VIEW", "VIEW"),
        Arguments.of("SYSTEM TABLE", "SYSTEM TABLE"),
        Arguments.of("", "TABLE"));
  }

  private static Stream<Arguments> provideSpecialColumnsArguments() {
    return Stream.of(
        Arguments.of(List.of("INTEGER", "", "", 0, ""), Arrays.asList("INTEGER", 4, null, 1, null)),
        Arguments.of(List.of("DATE", "", "", 1, ""), Arrays.asList("DATE", 91, 91, 2, null)));
  }

  private static Stream<Arguments> provideColumnSizeArguments() {
    return Stream.of(
        Arguments.of(List.of("VARCHAR(50)", 0, 0), List.of("VARCHAR", 50, 0)),
        Arguments.of(List.of("INT", 4, 10), List.of("INT", 10, 10)));
  }

  private static Stream<Arguments> provideColumnSizeArgumentsVarchar() {
    return Stream.of(Arguments.of(List.of("VARCHAR", 0, 0), List.of("VARCHAR", 255, 0)));
  }

  @ParameterizedTest
  @MethodSource("provideSqlTypesAndExpectedSizes")
  void testGetSizeInBytes(int sqlType, int expectedSize) {
    int actualSize = metadataResultSetBuilder.getSizeInBytes(sqlType);
    assertEquals(expectedSize, actualSize);
  }

  @ParameterizedTest
  @MethodSource("getRowsTableTypeColumnArguments")
  void testGetRowsHandlesTableTypeColumn(String tableTypeValue, String expectedTableType)
      throws SQLException {
    DatabricksResultSet resultSet = mock(DatabricksResultSet.class);
    when(resultSet.next()).thenReturn(true).thenReturn(false);
    for (ResultColumn resultColumn : TABLE_COLUMNS) {
      when(resultSet.getObject(resultColumn.getResultSetColumnName())).thenReturn(null);
    }
    when(resultSet.getObject(TABLE_TYPE_COLUMN.getResultSetColumnName()))
        .thenReturn(tableTypeValue);

    List<List<Object>> rows =
        metadataResultSetBuilder.getRows(
            resultSet, TABLE_COLUMNS, new DefaultDatabricksResultSetAdapter());

    assertEquals(expectedTableType, rows.get(0).get(3));
    assertEquals(String.class, rows.get(0).get(3).getClass());
  }

  private static Stream<Arguments> getRowsNullableColumnArguments() {
    return Stream.of(Arguments.of("true", 1), Arguments.of("false", 0), Arguments.of(null, 1));
  }

  private static Stream<Arguments> getRowsColumnTypeArguments() {
    return Stream.of(
        Arguments.of("INT", "INT"),
        Arguments.of("DECIMAL", "DECIMAL"),
        Arguments.of("DECIMAL(6,2)", "DECIMAL"),
        Arguments.of("MAP<STRING, ARRAY<STRING>>", "MAP<STRING, ARRAY<STRING>>"),
        Arguments.of("ARRAY<DOUBLE>", "ARRAY<DOUBLE>"),
        Arguments.of("BINGINT measure", "BINGINT measure"));
  }

  @ParameterizedTest
  @MethodSource("getRowsNullableColumnArguments")
  void testGetRowsHandlesNullableColumn(String isNullableValue, int expectedNullable)
      throws SQLException {
    DatabricksResultSet resultSet = mock(DatabricksResultSet.class);
    when(resultSet.next()).thenReturn(true).thenReturn(false);
    for (ResultColumn resultColumn : COLUMN_COLUMNS) {
      if (resultColumn.getResultSetColumnName().equals("SQLDataType")) {
        // Special handling begins from SQLDataType columns onward; getObject is no longer invoked.
        break;
      }
      when(resultSet.getObject(resultColumn.getResultSetColumnName())).thenReturn(null);
    }
    when(resultSet.getObject(IS_NULLABLE_COLUMN.getResultSetColumnName()))
        .thenReturn(isNullableValue);

    List<List<Object>> rows =
        metadataResultSetBuilder.getRows(
            resultSet, COLUMN_COLUMNS, new DefaultDatabricksResultSetAdapter());

    assertEquals(expectedNullable, rows.get(0).get(10));
    assertEquals(
        Integer.class, rows.get(0).get(10).getClass()); // test column type of nullable column
  }

  @ParameterizedTest
  @MethodSource("getRowsColumnTypeArguments")
  void testGetRowsColumnType(String typeName, String expectedTypeName) throws SQLException {
    DatabricksResultSet resultSet = mock(DatabricksResultSet.class);
    when(resultSet.next()).thenReturn(true).thenReturn(false);
    when(resultSet.getString(COLUMN_TYPE_COLUMN.getResultSetColumnName())).thenReturn(typeName);

    List<List<Object>> rows =
        metadataResultSetBuilder.getRows(
            resultSet, COLUMN_COLUMNS, new DefaultDatabricksResultSetAdapter());

    assertEquals(expectedTypeName, rows.get(0).get(5));
  }

  @Test
  void testGetThriftRowsWithRowIndexOutOfBounds() {
    List<ResultColumn> columns = List.of(COLUMN_TYPE_COLUMN, COL_NAME_COLUMN);
    List<Object> row = List.of("VARCHAR(50)");
    List<List<Object>> rows = List.of(row);

    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(rows, columns);
    List<Object> updatedRow = updatedRows.get(0);
    assertEquals("VARCHAR", updatedRow.get(0));
    assertNull(updatedRow.get(1));
  }

  @Test
  void testGetThriftRowsMeasureColumn() {
    List<ResultColumn> columns = List.of(COLUMN_TYPE_COLUMN);
    List<Object> row = List.of("DECIMAL(6,2) measure");
    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(List.of(row), columns);
    List<Object> updatedRow = updatedRows.get(0);
    // verify that type name for measure column is not stripped
    assertEquals("DECIMAL(6,2) measure", updatedRow.get(0));
  }

  @ParameterizedTest
  @MethodSource("provideSpecialColumnsArguments")
  void testGetThriftRowsSpecialColumns(List<Object> row, List<Object> expectedRow) {
    List<ResultColumn> columns =
        List.of(
            COLUMN_TYPE_COLUMN,
            SQL_DATA_TYPE_COLUMN,
            SQL_DATETIME_SUB_COLUMN,
            ORDINAL_POSITION_COLUMN,
            SCOPE_CATALOG_COLUMN);

    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(List.of(row), columns);
    List<Object> updatedRow = updatedRows.get(0);
    // verify following
    // 1. ordinal position is 1, 2
    // 2. sql data type is 4, 91
    // 3. sql_date_time_sub is null, 91
    // 4. scope_catalog_col is null, null
    assertEquals(expectedRow.get(1), updatedRow.get(1));
    assertEquals(expectedRow.get(2), updatedRow.get(2));
    assertEquals(expectedRow.get(3), updatedRow.get(3));
    assertEquals(expectedRow.get(4), updatedRow.get(4));
  }

  @ParameterizedTest
  @MethodSource("provideColumnSizeArguments")
  void testGetThriftRowsColumnSize(List<Object> row, List<Object> expectedRow) {
    List<ResultColumn> columns =
        List.of(COLUMN_TYPE_COLUMN, COLUMN_SIZE_COLUMN, NUM_PREC_RADIX_COLUMN);

    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(List.of(row), columns);
    List<Object> updatedRow = updatedRows.get(0);

    assertEquals(expectedRow.get(0), updatedRow.get(0));
    assertEquals(expectedRow.get(1), updatedRow.get(1));
  }

  @ParameterizedTest
  @MethodSource("provideColumnSizeArgumentsVarchar")
  void testGetThriftRowsColumnSizeVarchar(List<Object> row, List<Object> expectedRow) {
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(context.getDefaultStringColumnLength()).thenReturn(255);
    MetadataResultSetBuilder metadataResultSetBuilder = new MetadataResultSetBuilder(context);
    List<ResultColumn> columns =
        List.of(COLUMN_TYPE_COLUMN, COLUMN_SIZE_COLUMN, NUM_PREC_RADIX_COLUMN);

    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(List.of(row), columns);
    List<Object> updatedRow = updatedRows.get(0);

    assertEquals(expectedRow.get(0), updatedRow.get(0));
    assertEquals(expectedRow.get(1), updatedRow.get(1));
  }

  @ParameterizedTest
  @MethodSource("extractPrecisionArguments")
  public void testExtractPrecision(String typeVal, int expected) {
    int actual = metadataResultSetBuilder.extractPrecision(typeVal);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @MethodSource("getBufferLengthArguments")
  public void testGetBufferLength(String typeVal, int expected) {
    int actual = metadataResultSetBuilder.getBufferLength(typeVal);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @MethodSource("getBufferLengthArgumentsVarchar")
  public void testGetBufferLengthVarchar(String typeVal, int expected) {
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(context.getDefaultStringColumnLength()).thenReturn(255);
    MetadataResultSetBuilder metadataResultSetBuilder1 = new MetadataResultSetBuilder(context);

    int actual = metadataResultSetBuilder1.getBufferLength(typeVal);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @MethodSource("getSizeFromTypeValArguments")
  public void testGetSizeFromTypeVal(String typeVal, int expected) {
    int actual = metadataResultSetBuilder.getSizeFromTypeVal(typeVal);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @MethodSource("stripTypeNameArguments")
  public void testStripTypeName(String input, String expected) {
    String actual = metadataResultSetBuilder.stripTypeName(input);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @MethodSource("stripBaseTypeNameArguments")
  public void testStripBaseTypeName(String input, String expected) {
    String actual = metadataResultSetBuilder.stripBaseTypeName(input);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @MethodSource("charOctetArguments")
  public void testGetCharOctetLength(String typeVal, int expected) {
    int actual = metadataResultSetBuilder.getCharOctetLength(typeVal);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @MethodSource("charOctetArgumentsVarchar")
  public void testGetCharOctetLengthVarchar(String typeVal, int expected) {
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(context.getDefaultStringColumnLength()).thenReturn(255);
    MetadataResultSetBuilder metadataResultSetBuilder = new MetadataResultSetBuilder(context);
    int actual = metadataResultSetBuilder.getCharOctetLength(typeVal);
    assertEquals(expected, actual);
  }

  @Test
  void testGetTablesResultFilteringByTableTypes() throws SQLException {
    // Create sample rows with different table types
    List<List<Object>> rows = new ArrayList<>();
    rows.add(Arrays.asList("catalog1", "schema1", "table1", "TABLE", "comment1"));
    rows.add(Arrays.asList("catalog1", "schema1", "view1", "VIEW", "comment2"));
    rows.add(Arrays.asList("catalog1", "schema1", "system1", "SYSTEM TABLE", "comment3"));

    // Test filtering to include only TABLE type
    String[] tableTypes = new String[] {"TABLE"};
    ResultSet resultSet = metadataResultSetBuilder.getTablesResult("catalog1", tableTypes, rows);

    // Verify that only the row with table type "TABLE" is included
    assertTrue(resultSet.next());
    assertEquals("table1", resultSet.getString("TABLE_NAME"));
    assertEquals("TABLE", resultSet.getString("TABLE_TYPE"));
    assertEquals("comment1", resultSet.getString("REMARKS"));
    assertEquals("schema1", resultSet.getString("TABLE_SCHEM"));
    assertEquals("catalog1", resultSet.getString("TABLE_CAT"));
    assertFalse(resultSet.next());
  }

  @Test
  void testGetTablesResultWithNullTableType() throws SQLException {
    // Create rows with null or empty table types
    List<List<Object>> rows = new ArrayList<>();
    rows.add(Arrays.asList("catalog1", "schema1", "table1", null, "comment1"));
    rows.add(Arrays.asList("catalog1", "schema1", "table2", "", "comment2"));

    // Test filtering to include only TABLE type
    String[] tableTypes = new String[] {"TABLE"};
    ResultSet resultSet = metadataResultSetBuilder.getTablesResult("catalog1", tableTypes, rows);

    // Verify rows with null/empty table type are converted to "TABLE" and included
    int rowCount = 0;
    while (resultSet.next()) {
      rowCount++;
      assertEquals("TABLE", resultSet.getString("TABLE_TYPE"));
    }
    assertEquals(2, rowCount);
  }

  @Test
  void testGetTablesResultSortingInSeaMode() throws SQLException {
    // Create mock DatabricksResultSet with rows in unsorted order
    DatabricksResultSet mockResultSet = mock(DatabricksResultSet.class, withSettings().lenient());
    java.sql.ResultSetMetaData mockMetaData = mock(java.sql.ResultSetMetaData.class);
    when(mockMetaData.getColumnCount()).thenReturn(TABLE_COLUMNS.size());
    when(mockResultSet.getMetaData()).thenReturn(mockMetaData);

    // Return 4 rows in unsorted order, then false
    when(mockResultSet.next())
        .thenReturn(true)
        .thenReturn(true)
        .thenReturn(true)
        .thenReturn(true)
        .thenReturn(false);

    // Stub all TABLE_COLUMNS to return null by default (some columns aren't in resultset)
    for (ResultColumn resultColumn : TABLE_COLUMNS) {
      when(mockResultSet.getObject(resultColumn.getResultSetColumnName())).thenReturn(null);
    }

    // Set up rows in deliberately unsorted order to verify sorting works
    // Expected sort order: TABLE_TYPE, TABLE_CAT, TABLE_SCHEM, TABLE_NAME
    // Row data uses ResultColumn.getResultSetColumnName() values
    when(mockResultSet.getObject(CATALOG_COLUMN.getResultSetColumnName())) // TABLE_CAT
        .thenReturn("catalog_b")
        .thenReturn("catalog_a")
        .thenReturn("catalog_a")
        .thenReturn("catalog_a");
    when(mockResultSet.getObject(SCHEMA_COLUMN.getResultSetColumnName())) // TABLE_SCHEM
        .thenReturn("schema_z")
        .thenReturn("schema_a")
        .thenReturn("schema_b")
        .thenReturn("schema_a");
    when(mockResultSet.getObject(TABLE_NAME_COLUMN.getResultSetColumnName())) // TABLE_NAME
        .thenReturn("table_x")
        .thenReturn("table_b")
        .thenReturn("table_a")
        .thenReturn("table_a");
    when(mockResultSet.getObject(TABLE_TYPE_COLUMN.getResultSetColumnName())) // TABLE_TYPE
        .thenReturn("VIEW")
        .thenReturn("TABLE")
        .thenReturn("TABLE")
        .thenReturn("VIEW");

    // Call SEA mode method with both TABLE and VIEW types
    String[] tableTypes = new String[] {"TABLE", "VIEW"};
    ResultSet resultSet = metadataResultSetBuilder.getTablesResult(mockResultSet, null, tableTypes);

    // Verify sorting: TABLE_TYPE first, then TABLE_CAT, TABLE_SCHEM, TABLE_NAME
    // Expected order after sorting:
    // 1. TABLE, catalog_a, schema_a, table_b
    // 2. TABLE, catalog_a, schema_b, table_a
    // 3. VIEW, catalog_a, schema_a, table_a
    // 4. VIEW, catalog_b, schema_z, table_x

    assertTrue(resultSet.next());
    assertEquals("TABLE", resultSet.getString("TABLE_TYPE"));
    assertEquals("catalog_a", resultSet.getString("TABLE_CAT"));
    assertEquals("schema_a", resultSet.getString("TABLE_SCHEM"));
    assertEquals("table_b", resultSet.getString("TABLE_NAME"));

    assertTrue(resultSet.next());
    assertEquals("TABLE", resultSet.getString("TABLE_TYPE"));
    assertEquals("catalog_a", resultSet.getString("TABLE_CAT"));
    assertEquals("schema_b", resultSet.getString("TABLE_SCHEM"));
    assertEquals("table_a", resultSet.getString("TABLE_NAME"));

    assertTrue(resultSet.next());
    assertEquals("VIEW", resultSet.getString("TABLE_TYPE"));
    assertEquals("catalog_a", resultSet.getString("TABLE_CAT"));
    assertEquals("schema_a", resultSet.getString("TABLE_SCHEM"));
    assertEquals("table_a", resultSet.getString("TABLE_NAME"));

    assertTrue(resultSet.next());
    assertEquals("VIEW", resultSet.getString("TABLE_TYPE"));
    assertEquals("catalog_b", resultSet.getString("TABLE_CAT"));
    assertEquals("schema_z", resultSet.getString("TABLE_SCHEM"));
    assertEquals("table_x", resultSet.getString("TABLE_NAME"));

    assertFalse(resultSet.next());
  }

  @Test
  void testComplexTypesReturnVarcharWhenSupportDisabled() throws SQLException {
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(false);

    List<ResultColumn> columns =
        Arrays.asList(DATA_TYPE_COLUMN, COLUMN_TYPE_COLUMN, SQL_DATA_TYPE_COLUMN);
    List<List<Object>> rows =
        Arrays.asList(
            Arrays.asList(2003, "ARRAY<DATE>", 2003),
            Arrays.asList(2002, "MAP<STRING,INT>", 2002),
            Arrays.asList(2002, "STRUCT<name:STRING,age:INT>", 2002),
            Arrays.asList(1111, "VARIANT", 1111));

    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(rows, columns);

    List<Object> arrayRow = updatedRows.get(0);
    assertEquals(12, arrayRow.get(0));
    assertEquals(12, arrayRow.get(2));

    List<Object> mapRow = updatedRows.get(1);
    assertEquals(12, mapRow.get(0));
    assertEquals(12, mapRow.get(2));

    List<Object> structRow = updatedRows.get(2);
    assertEquals(12, structRow.get(0));
    assertEquals(12, structRow.get(2));

    List<Object> variantRow = updatedRows.get(3);
    assertEquals(1111, variantRow.get(0));
    assertEquals(1111, variantRow.get(2));
  }

  @Test
  void testComplexTypesReturnActualCodesWhenSupportEnabled() throws SQLException {
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(true);

    List<ResultColumn> columns =
        Arrays.asList(DATA_TYPE_COLUMN, COLUMN_TYPE_COLUMN, SQL_DATA_TYPE_COLUMN);
    List<List<Object>> rows =
        Arrays.asList(
            Arrays.asList(2003, "ARRAY<DATE>", 2003),
            Arrays.asList(2002, "MAP<STRING,INT>", 2002),
            Arrays.asList(2002, "STRUCT<name:STRING,age:INT>", 2002),
            Arrays.asList(1111, "VARIANT", 1111));

    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(rows, columns);

    List<Object> arrayRow = updatedRows.get(0);
    assertEquals(2003, arrayRow.get(0));
    assertEquals(2003, arrayRow.get(2));

    List<Object> mapRow = updatedRows.get(1);
    assertEquals(2002, mapRow.get(0));
    assertEquals(2002, mapRow.get(2));

    List<Object> structRow = updatedRows.get(2);
    assertEquals(2002, structRow.get(0));
    assertEquals(2002, structRow.get(2));

    List<Object> variantRow = updatedRows.get(3);
    assertEquals(1111, variantRow.get(0));
    assertEquals(1111, variantRow.get(2));
  }

  @Test
  void testDecimalDigitsColumnInGetThriftRows() {
    List<ResultColumn> columns = Arrays.asList(COLUMN_TYPE_COLUMN, DECIMAL_DIGITS_COLUMN);

    List<List<Object>> rows =
        Arrays.asList(
            Arrays.asList("DECIMAL(10,2)", 2),
            Arrays.asList("TIMESTAMP", 6),
            Arrays.asList("INT", 0),
            Arrays.asList("VARCHAR(100)", 0),
            Arrays.asList("DECIMAL(15,5)", 5),
            Arrays.asList("TIMESTAMP_NTZ", 6),
            Arrays.asList("DECIMAL", 0));

    List<List<Object>> updatedRows = metadataResultSetBuilder.getThriftRows(rows, columns);

    assertEquals(2, updatedRows.get(0).get(1), "DECIMAL(10,2) should have scale 2");
    assertEquals(9, updatedRows.get(1).get(1), "TIMESTAMP should have scale 9");
    assertEquals(0, updatedRows.get(2).get(1), "INT should have scale 0");
    assertEquals(0, updatedRows.get(3).get(1), "VARCHAR should have scale 0");
    assertEquals(5, updatedRows.get(4).get(1), "DECIMAL(15,5) should have scale 5");
    assertEquals(9, updatedRows.get(5).get(1), "TIMESTAMP_NTZ should have scale 9");
    assertEquals(0, updatedRows.get(6).get(1), "DECIMAL should have scale 0");
  }

  private static Stream<Arguments> provideDecimalDigitsArguments() {
    return Stream.of(
        Arguments.of("DECIMAL(10,2)", 2, 2, "DECIMAL(10,2) should have scale 2"),
        Arguments.of("TIMESTAMP", 6, 9, "TIMESTAMP should have scale 9"),
        Arguments.of("INT", 0, 0, "INT should have scale 0"),
        Arguments.of("VARCHAR(100)", 0, 0, "VARCHAR should have scale 0"),
        Arguments.of("DECIMAL(15,5)", 5, 5, "DECIMAL(15,5) should have scale 5"),
        Arguments.of("TIMESTAMP_NTZ", 6, 9, "TIMESTAMP_NTZ should have scale 9"),
        Arguments.of("DECIMAL", 0, 0, "DECIMAL should have scale 0"));
  }

  @ParameterizedTest
  @MethodSource("provideDecimalDigitsArguments")
  void testDecimalDigitsColumnInGetRows(
      String typeName, int inputScale, int expectedScale, String message) throws SQLException {
    DatabricksResultSet resultSet = mock(DatabricksResultSet.class);
    when(resultSet.next()).thenReturn(true).thenReturn(false);

    for (ResultColumn resultColumn : COLUMN_COLUMNS) {
      if (resultColumn.getResultSetColumnName().equals("SQLDataType")) {
        // Special handling begins from SQLDataType columns onward; getObject is no longer invoked.
        break;
      }
      when(resultSet.getObject(resultColumn.getResultSetColumnName())).thenReturn(null);
    }
    when(resultSet.getObject(IS_NULLABLE_COLUMN.getResultSetColumnName())).thenReturn("true");
    when(resultSet.getString(COLUMN_TYPE_COLUMN.getResultSetColumnName())).thenReturn(typeName);
    when(resultSet.getObject(DECIMAL_DIGITS_COLUMN.getResultSetColumnName()))
        .thenReturn(inputScale);

    List<List<Object>> rows =
        metadataResultSetBuilder.getRows(
            resultSet, COLUMN_COLUMNS, new DefaultDatabricksResultSetAdapter());

    assertEquals(expectedScale, rows.get(0).get(8), message);
  }

  @Test
  void testGetTableTypesResultWithMetricViewEnabled() throws SQLException {
    // Test when EnableMetricViewMetadata=true
    when(connectionContext.getEnableMetricViewMetadata()).thenReturn(true);

    DatabricksResultSet resultSet = metadataResultSetBuilder.getTableTypesResult();

    // Verify we get 4 table types including METRIC_VIEW
    List<String> tableTypes = new ArrayList<>();
    while (resultSet.next()) {
      tableTypes.add(resultSet.getString("TABLE_TYPE"));
    }

    assertEquals(4, tableTypes.size());
    assertTrue(tableTypes.contains("SYSTEM TABLE"));
    assertTrue(tableTypes.contains("TABLE"));
    assertTrue(tableTypes.contains("VIEW"));
    assertTrue(tableTypes.contains("METRIC_VIEW"));
  }

  @Test
  void testGetTableTypesResultWithMetricViewDisabled() throws SQLException {
    // Test when EnableMetricViewMetadata=false
    when(connectionContext.getEnableMetricViewMetadata()).thenReturn(false);

    DatabricksResultSet resultSet = metadataResultSetBuilder.getTableTypesResult();

    // Verify we get 3 table types without METRIC_VIEW
    List<String> tableTypes = new ArrayList<>();
    while (resultSet.next()) {
      tableTypes.add(resultSet.getString("TABLE_TYPE"));
    }

    assertEquals(3, tableTypes.size());
    assertTrue(tableTypes.contains("SYSTEM TABLE"));
    assertTrue(tableTypes.contains("TABLE"));
    assertTrue(tableTypes.contains("VIEW"));
    assertFalse(tableTypes.contains("METRIC_VIEW"));
  }

  @Test
  void shouldAllowCatalogAccessWhenMultipleCatalogSupportEnabled() throws SQLException {
    when(connectionContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    IDatabricksSession session = mock(IDatabricksSession.class);

    assertTrue(metadataResultSetBuilder.shouldAllowCatalogAccess("cat_a", "cat_b", session));
    verify(session, never()).getCurrentCatalog();
  }

  @Test
  void shouldAllowCatalogAccessWhenCatalogIsNull() throws SQLException {
    when(connectionContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    IDatabricksSession session = mock(IDatabricksSession.class);

    assertTrue(metadataResultSetBuilder.shouldAllowCatalogAccess(null, "cat_b", session));
    verify(session, never()).getCurrentCatalog();
  }

  @Test
  void shouldAllowCatalogAccessWhenCurrentCatalogMatchesSession() throws SQLException {
    when(connectionContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getCurrentCatalog()).thenReturn("main");

    assertTrue(metadataResultSetBuilder.shouldAllowCatalogAccess("main", null, session));
    verify(session).getCurrentCatalog();
  }

  @Test
  void shouldDenyCatalogAccessWhenCatalogDiffers() throws SQLException {
    when(connectionContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    IDatabricksSession session = mock(IDatabricksSession.class);
    when(session.getCurrentCatalog()).thenReturn("main");

    assertFalse(metadataResultSetBuilder.shouldAllowCatalogAccess("other", null, session));
    verify(session).getCurrentCatalog();
  }

  @ParameterizedTest
  @MethodSource("provideColumnDefTypeNames")
  void testColumnDefIsNullInGetRows(String typeName) throws SQLException {
    // COLUMN_DEF (index 12 in COLUMN_COLUMNS) must always be null per JDBC spec when no default
    // is defined; SHOW COLUMNS does not expose column defaults.
    DatabricksResultSet resultSet = mock(DatabricksResultSet.class);
    when(resultSet.next()).thenReturn(true).thenReturn(false);
    for (ResultColumn resultColumn : COLUMN_COLUMNS) {
      if (resultColumn.getResultSetColumnName().equals("SQLDataType")) {
        break;
      }
      when(resultSet.getObject(resultColumn.getResultSetColumnName())).thenReturn(null);
    }
    when(resultSet.getString(COLUMN_TYPE_COLUMN.getResultSetColumnName())).thenReturn(typeName);
    when(resultSet.getObject(IS_NULLABLE_COLUMN.getResultSetColumnName())).thenReturn("true");

    List<List<Object>> rows =
        metadataResultSetBuilder.getRows(
            resultSet, COLUMN_COLUMNS, new DefaultDatabricksResultSetAdapter());

    assertNull(rows.get(0).get(12), "COLUMN_DEF should be null when no default is defined");
  }

  @ParameterizedTest
  @MethodSource("provideColumnDefTypeNames")
  void testColumnDefIsNullInGetThriftRowsWhenNoDefault(String typeName) {
    // COLUMN_DEF (index 12) must be null when the server returns null for that column.
    List<Object> row =
        Arrays.asList(
            "cat", "schema", "tbl", "col", 4, typeName, 10, null, 0, 10, 1, "", null, null, null,
            null, 0, "YES", null, null, null, null, "NO", "NO");
    List<List<Object>> updatedRows =
        metadataResultSetBuilder.getThriftRows(List.of(row), COLUMN_COLUMNS);

    assertNull(updatedRows.get(0).get(12), "COLUMN_DEF should be null when no default is defined");
  }

  @Test
  void testColumnDefIsPreservedInGetThriftRowsWhenDefaultExists() {
    // COLUMN_DEF (index 12) must return the actual default value from the Thrift response.
    List<Object> row =
        Arrays.asList(
            "cat", "schema", "tbl", "col", 4, "INT", 10, null, 0, 10, 1, "", "'42'", null, null,
            null, 0, "YES", null, null, null, null, "NO", "NO");
    List<List<Object>> updatedRows =
        metadataResultSetBuilder.getThriftRows(List.of(row), COLUMN_COLUMNS);

    assertEquals(
        "'42'", updatedRows.get(0).get(12), "COLUMN_DEF should return the actual default value");
  }

  @Test
  void testGetThriftRowsGeospatialDataTypeWhenDisabled() {
    // When geospatial support is disabled, GEOMETRY/GEOGRAPHY DATA_TYPE should be VARCHAR (12)
    when(connectionContext.isGeoSpatialSupportEnabled()).thenReturn(false);
    lenient().when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(true);

    for (String typeName : List.of("GEOMETRY", "GEOGRAPHY")) {
      List<Object> row =
          Arrays.asList(
              "cat", "schema", "tbl", "col", 0, typeName, 10, null, 0, 10, 1, "", null, null, null,
              null, 0, "YES", null, null, null, null, "NO", "NO");
      List<List<Object>> updatedRows =
          metadataResultSetBuilder.getThriftRows(List.of(row), COLUMN_COLUMNS);

      assertEquals(
          Types.VARCHAR,
          updatedRows.get(0).get(4),
          typeName + " DATA_TYPE should be VARCHAR (12) when geospatial is disabled");
    }
  }

  @Test
  void testGetThriftRowsGeospatialDataTypeWhenEnabled() {
    // When geospatial support is enabled, GEOMETRY/GEOGRAPHY DATA_TYPE should be OTHER (1111)
    when(connectionContext.isGeoSpatialSupportEnabled()).thenReturn(true);
    when(connectionContext.isComplexDatatypeSupportEnabled()).thenReturn(true);

    for (String typeName : List.of("GEOMETRY", "GEOGRAPHY")) {
      List<Object> row =
          Arrays.asList(
              "cat", "schema", "tbl", "col", 0, typeName, 10, null, 0, 10, 1, "", null, null, null,
              null, 0, "YES", null, null, null, null, "NO", "NO");
      List<List<Object>> updatedRows =
          metadataResultSetBuilder.getThriftRows(List.of(row), COLUMN_COLUMNS);

      assertEquals(
          Types.OTHER,
          updatedRows.get(0).get(4),
          typeName + " DATA_TYPE should be OTHER (1111) when geospatial is enabled");
    }
  }

  private static Stream<Arguments> provideColumnDefTypeNames() {
    return Stream.of(
        Arguments.of("INT"),
        Arguments.of("STRING"),
        Arguments.of("VARCHAR(255)"),
        Arguments.of("DECIMAL(10,2)"),
        Arguments.of("TIMESTAMP"));
  }

  /** Backend, TIME type text, COLUMN_SIZE (length of the string form), DECIMAL_DIGITS. */
  private static Stream<Arguments> timeColumnTypes() {
    return Stream.of("thrift", "sea")
        .flatMap(
            backend ->
                Stream.of(
                    Arguments.of(backend, "TIME(0)", 8, 0),
                    Arguments.of(backend, "TIME(3)", 12, 3),
                    Arguments.of(backend, "TIME(6)", 15, 6),
                    Arguments.of(backend, "TIME", 15, 6)));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("timeColumnTypes")
  void getColumnsDescribesTimeColumnsAsResultSetMetaDataDoes(
      String backend, String typeText, int columnSize, int decimalDigits) throws SQLException {
    try (DatabricksResultSet columns =
        "thrift".equals(backend)
            ? metadataResultSetBuilder.getColumnsResult(List.of(thriftGetColumnsRow(typeText)))
            : metadataResultSetBuilder.getColumnsResult(seaShowColumnsResult(typeText))) {
      assertTrue(columns.next());
      assertEquals(Types.TIME, columns.getInt("DATA_TYPE"));
      assertEquals("TIME", columns.getString("TYPE_NAME"));
      assertEquals(columnSize, columns.getInt("COLUMN_SIZE"));
      assertEquals(decimalDigits, columns.getInt("DECIMAL_DIGITS"));
      // As for DATE and TIMESTAMP: the code repeats and BUFFER_LENGTH is getSizeInBytes(TIME).
      assertEquals(Types.TIME, columns.getInt("SQL_DATA_TYPE"));
      assertEquals(Types.TIME, columns.getInt("SQL_DATETIME_SUB"));
      assertEquals(6, columns.getInt("BUFFER_LENGTH"));

      for (ResultSetMetaData query : timeQueryMetadata(typeText)) {
        assertEquals(query.getColumnType(1), columns.getInt("DATA_TYPE"));
        assertEquals(query.getPrecision(1), columns.getInt("COLUMN_SIZE"));
        assertEquals(query.getColumnDisplaySize(1), columns.getInt("COLUMN_SIZE"));
        assertEquals(query.getScale(1), columns.getInt("DECIMAL_DIGITS"));
      }
      assertFalse(columns.next());
    }
  }

  /** A Thrift GetColumns row as the server sends it for a TIME column; other cells are null. */
  private static List<Object> thriftGetColumnsRow(String typeText) {
    List<Object> row = new ArrayList<>(Collections.nCopies(COLUMN_COLUMNS.size() - 1, null));
    row.set(COLUMN_COLUMNS.indexOf(DATA_TYPE_COLUMN), Types.OTHER);
    row.set(COLUMN_COLUMNS.indexOf(COLUMN_TYPE_COLUMN), typeText);
    row.set(COLUMN_COLUMNS.indexOf(NULLABLE_COLUMN), 1);
    row.set(COLUMN_COLUMNS.indexOf(ORDINAL_POSITION_COLUMN), 0);
    return row;
  }

  /** A SHOW COLUMNS result (SEA's getColumns source) as the server sends it for a TIME column. */
  private static DatabricksResultSet seaShowColumnsResult(String typeText) {
    return inlineResult(
        List.of(
            "col_name",
            "catalogName",
            "namespace",
            "tableName",
            "columnType",
            "columnSize",
            "decimalDigits",
            "radix",
            "isNullable",
            "remarks",
            "ordinalPosition",
            "isAutoIncrement",
            "isGenerated",
            "charOctetLength"),
        Set.of("columnSize", "decimalDigits", "radix", "ordinalPosition", "charOctetLength"),
        Arrays.asList(
            "c", "peco", "default", "t", typeText, null, null, null, "true", null, 1, null, null,
            null));
  }

  @Test
  void getProcedureColumnsReportsTimeParametersAsTime() throws SQLException {
    // information_schema.parameters reports data_type TIME without precision for TIME(p).
    DatabricksResultSet parameters =
        inlineResult(
            List.of(
                "specific_catalog",
                "specific_schema",
                "specific_name",
                "parameter_name",
                "parameter_mode",
                "is_result",
                "data_type",
                "numeric_precision",
                "numeric_precision_radix",
                "numeric_scale",
                "character_maximum_length",
                "character_octet_length",
                "ordinal_position",
                "parameter_default",
                "comment"),
            Set.of(
                "numeric_precision",
                "numeric_precision_radix",
                "numeric_scale",
                "character_maximum_length",
                "character_octet_length",
                "ordinal_position"),
            Arrays.asList(
                "peco", "default", "p", "t", "IN", "NO", "TIME", null, null, null, null, null, 0,
                null, null));
    try (DatabricksResultSet columns =
        metadataResultSetBuilder.getProcedureColumnsResult(parameters)) {
      assertTrue(columns.next());
      assertEquals(Types.TIME, columns.getInt("DATA_TYPE"));
      assertEquals("TIME", columns.getString("TYPE_NAME"));
    }
  }

  private static DatabricksResultSet inlineResult(
      List<String> names, Set<String> integerNames, List<Object> row) {
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        new StatementId("inline-metadata"),
        names,
        names.stream()
            .map(name -> integerNames.contains(name) ? "INT" : "STRING")
            .collect(Collectors.toList()),
        names.stream()
            .map(name -> integerNames.contains(name) ? Types.INTEGER : Types.VARCHAR)
            .collect(Collectors.toList()),
        Collections.nCopies(names.size(), 0),
        Collections.nCopies(names.size(), Nullable.NULLABLE),
        List.of(row),
        StatementType.METADATA);
  }

  /** ResultSetMetaData for a query column of the same TIME type, from Thrift and from SEA. */
  private static List<ResultSetMetaData> timeQueryMetadata(String typeText) {
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    TColumnDesc thriftColumn =
        new TColumnDesc()
            .setColumnName("c")
            .setPosition(0)
            .setTypeDesc(
                new TTypeDesc()
                    .setTypes(
                        Collections.singletonList(
                            TTypeEntry.primitiveEntry(
                                new TPrimitiveTypeEntry(TTypeId.STRING_TYPE)))));
    ResultSetMetaData thrift =
        new DatabricksResultSetMetaData(
            new StatementId("time"),
            new TGetResultSetMetadataResp()
                .setSchema(new TTableSchema().setColumns(Collections.singletonList(thriftColumn))),
            1,
            1,
            Collections.singletonList(typeText),
            context);
    ResultSetMetaData sea =
        new DatabricksResultSetMetaData(
            new StatementId("time"),
            new ResultManifest()
                .setSchema(
                    new ResultSchema()
                        .setColumnCount(1L)
                        .setColumns(
                            Collections.singletonList(
                                new ColumnInfo().setName("c").setTypeText(typeText)))),
            false,
            context);
    return List.of(thrift, sea);
  }
}
