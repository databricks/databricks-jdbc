package com.databricks.jdbc.dbclient.impl.sqlexec;

import static com.databricks.jdbc.TestConstants.*;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.OPERATION_ERROR_SQLSTATE;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.SYNTAX_OR_ACCESS_VIOLATION_SQLSTATE;
import static com.databricks.jdbc.common.MetadataResultConstants.*;
import static com.databricks.jdbc.dbclient.impl.common.CommandConstants.*;
import static com.databricks.jdbc.dbclient.impl.common.ImportedKeysDatabricksResultSetAdapter.*;
import static com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode.EXECUTE_STATEMENT_FAILED;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.impl.DatabricksResultSet;
import com.databricks.jdbc.api.impl.DatabricksResultSetMetaData;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.CommandName;
import com.databricks.jdbc.common.IDatabricksComputeResource;
import com.databricks.jdbc.common.MetadataOperationType;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.dbclient.IDatabricksMetadataClient;
import com.databricks.jdbc.dbclient.impl.common.CrossReferenceKeysDatabricksResultSetAdapter;
import com.databricks.jdbc.dbclient.impl.common.ImportedKeysDatabricksResultSetAdapter;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.ResultColumn;
import com.databricks.sdk.service.sql.StatementState;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class DatabricksMetadataQueryClientTest {
  @Mock private static DatabricksSdkClient mockClient;
  @Mock private static DatabricksResultSet mockedCatalogResultSet;
  @Mock private static DatabricksResultSet mockedResultSet;
  @Mock private static IDatabricksSession session;
  @Mock private static IDatabricksComputeResource mockedComputeResource;
  @Mock private static ResultSetMetaData mockedMetaData;

  private static Stream<Arguments> listTableTestParams() {
    return Stream.of(
        Arguments.of(
            "SHOW TABLES IN CATALOG `catalog1` SCHEMA LIKE 'testSchema' LIKE 'testTable'",
            TEST_CATALOG,
            TEST_SCHEMA,
            TEST_TABLE,
            "test for table and schema"),
        Arguments.of(
            "SHOW TABLES IN CATALOG `catalog1`",
            TEST_CATALOG,
            null,
            null,
            "test for all tables and schemas"),
        Arguments.of(
            "SHOW TABLES IN CATALOG `catalog1` SCHEMA LIKE 'testSchema'",
            TEST_CATALOG,
            TEST_SCHEMA,
            null,
            "test for all tables"),
        Arguments.of(
            "SHOW TABLES IN CATALOG `catalog1` LIKE 'testTable'",
            TEST_CATALOG,
            null,
            TEST_TABLE,
            "test for all schemas"));
  }

  private static Stream<Arguments> listSchemasTestParams() {
    return Stream.of(
        Arguments.of(
            "SHOW SCHEMAS IN `catalog1` LIKE 'testSchema'", TEST_SCHEMA, "test for schema"),
        Arguments.of("SHOW SCHEMAS IN `catalog1`", null, "test for all schemas"));
  }

  private static Stream<Arguments> listFunctionsTestParams() {
    return Stream.of(
        Arguments.of(
            "SHOW FUNCTIONS IN CATALOG `catalog1` SCHEMA LIKE 'testSchema' LIKE 'functionPattern'",
            TEST_CATALOG,
            TEST_SCHEMA,
            TEST_FUNCTION_PATTERN,
            "test for get functions"),
        Arguments.of(
            "SHOW FUNCTIONS IN CATALOG `catalog1` LIKE 'functionPattern'",
            TEST_CATALOG,
            null,
            TEST_FUNCTION_PATTERN,
            "test for get functions without schema"),
        Arguments.of(
            "SHOW FUNCTIONS IN CATALOG `catalog1` SCHEMA LIKE 'testSchema'",
            TEST_CATALOG,
            TEST_SCHEMA,
            null,
            "test for get functions without function pattern"));
  }

  private static Stream<Arguments> listColumnTestParams() {
    return Stream.of(
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1` SCHEMA LIKE 'testSchema' TABLE LIKE 'testTable'",
            TEST_CATALOG,
            TEST_TABLE,
            TEST_SCHEMA,
            null,
            "test for table and schema"),
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1`",
            TEST_CATALOG,
            null,
            null,
            null,
            "test for all tables and schemas"),
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1` SCHEMA LIKE 'testSchema'",
            TEST_CATALOG,
            null,
            TEST_SCHEMA,
            null,
            "test for schema"),
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1` TABLE LIKE 'testTable'",
            TEST_CATALOG,
            TEST_TABLE,
            null,
            null,
            "test for table"),
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1` SCHEMA LIKE 'testSchema' TABLE LIKE 'testTable' LIKE 'testColumn'",
            TEST_CATALOG,
            TEST_TABLE,
            TEST_SCHEMA,
            TEST_COLUMN,
            "test for table, schema and column"),
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1` LIKE 'testColumn'",
            TEST_CATALOG,
            null,
            null,
            TEST_COLUMN,
            "test for column"),
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1` SCHEMA LIKE 'testSchema' LIKE 'testColumn'",
            TEST_CATALOG,
            null,
            TEST_SCHEMA,
            TEST_COLUMN,
            "test for schema and column"),
        Arguments.of(
            "SHOW COLUMNS IN CATALOG `catalog1` TABLE LIKE 'testTable' LIKE 'testColumn'",
            TEST_CATALOG,
            TEST_TABLE,
            null,
            TEST_COLUMN,
            "test for table and column"));
  }

  void setupCatalogMocks() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    when(mockClient.executeStatement(
            eq("SHOW CATALOGS"),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CATALOGS)))
        .thenReturn(mockedCatalogResultSet);
    when(mockedCatalogResultSet.next()).thenReturn(true, true, false);
    for (ResultColumn resultColumn : CATALOG_COLUMNS) {
      when(mockedCatalogResultSet.getObject(resultColumn.getResultSetColumnName()))
          .thenReturn(TEST_COLUMN);
    }
  }

  @Test
  void testListCatalogs() throws SQLException {
    setupCatalogMocks();
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    doReturn(1).when(mockedMetaData).getColumnCount();
    doReturn(CATALOG_RESULT_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(255).when(mockedMetaData).getPrecision(1);
    doReturn(0).when(mockedMetaData).getScale(1);
    when(mockedCatalogResultSet.getMetaData()).thenReturn(mockedMetaData);
    DatabricksResultSet actualResult = metadataClient.listCatalogs(session);
    assertEquals(actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED);
    assertEquals(actualResult.getStatementId(), GET_CATALOGS_STATEMENT_ID);
    assertEquals(((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 2);
  }

  @Test
  void listTablesReturnsEmptyWhenCatalogAccessDenied() throws SQLException {
    IDatabricksConnectionContext connectionContext = mock(IDatabricksConnectionContext.class);
    when(connectionContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    when(mockClient.getConnectionContext()).thenReturn(connectionContext);
    when(session.getCurrentCatalog()).thenReturn("main");

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksResultSet result =
        metadataClient.listTables(session, "other", null, null, new String[] {"TABLE"});

    assertNotNull(result);
    assertFalse(result.next(), "Expected no rows when catalog access is denied");
    verify(mockClient, never())
        .executeStatement(anyString(), any(), any(), any(), any(), any(), any());
  }

  @Test
  void nativeListTablesAppliesExactRequestedCatalogFilter() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    when(mockClient.executeStatement(
            eq("SHOW TABLES IN CATALOG `COMPARATOR-TESTS`"),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_TABLES)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.isThriftNativeMetadataResult()).thenReturn(true);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedMetaData.getColumnCount()).thenReturn(TABLE_COLUMNS.size());
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject(1)).thenReturn("comparator-tests");
    when(mockedResultSet.getObject(2)).thenReturn(TEST_SCHEMA);
    when(mockedResultSet.getObject(3)).thenReturn(TEST_TABLE);
    when(mockedResultSet.getObject(4)).thenReturn("TABLE");

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    DatabricksResultSet result =
        metadataClient.listTables(session, "COMPARATOR-TESTS", null, null, null);

    assertFalse(result.next());
  }

  @Test
  void nativeListTablesWithNullTypesReturnsUnrecognizedTypes() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    when(mockClient.executeStatement(
            eq("SHOW TABLES IN CATALOG `catalog1`"),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_TABLES)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.isThriftNativeMetadataResult()).thenReturn(true);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedMetaData.getColumnCount()).thenReturn(TABLE_COLUMNS.size());
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject(1)).thenReturn(TEST_CATALOG);
    when(mockedResultSet.getObject(2)).thenReturn(TEST_SCHEMA);
    when(mockedResultSet.getObject(3)).thenReturn(TEST_TABLE);
    when(mockedResultSet.getObject(4)).thenReturn("FUTURE_TABLE_TYPE");

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    DatabricksResultSet result = metadataClient.listTables(session, TEST_CATALOG, null, null, null);

    assertTrue(result.next());
    assertEquals("FUTURE_TABLE_TYPE", result.getString("TABLE_TYPE"));
    assertFalse(result.next());
  }

  @Test
  void listSchemasReturnsEmptyWhenCatalogIsEmptyString() throws SQLException {
    IDatabricksConnectionContext connectionContext = mock(IDatabricksConnectionContext.class);
    when(connectionContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    when(mockClient.getConnectionContext()).thenReturn(connectionContext);
    when(session.getCurrentCatalog()).thenReturn("main");

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksResultSet result = metadataClient.listSchemas(session, "", null);

    assertNotNull(result);
    assertFalse(result.next(), "Expected no rows when catalog is empty string");
    verify(mockClient, never())
        .executeStatement(anyString(), any(), any(), any(), any(), any(), any());
  }

  @Test
  void testListTableTypes() throws SQLException {
    // Mock the connection context for the table types test
    IDatabricksConnectionContext mockConnectionContext =
        org.mockito.Mockito.mock(IDatabricksConnectionContext.class);
    when(mockConnectionContext.getEnableMetricViewMetadata()).thenReturn(false);
    when(mockClient.getConnectionContext()).thenReturn(mockConnectionContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    DatabricksResultSet actualResult = metadataClient.listTableTypes(session);
    assertEquals(actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED);
    assertEquals(actualResult.getStatementId(), GET_TABLE_TYPE_STATEMENT_ID);
    assertEquals(((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 3);
  }

  @ParameterizedTest
  @MethodSource("listTableTestParams")
  void testListTables(
      String sqlStatement, String catalog, String schema, String table, String description)
      throws SQLException {

    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    // Mock the metadata to return for each column
    // mockedMetaData represents resultManifest received from the server
    doReturn(7).when(mockedMetaData).getColumnCount();

    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(255).when(mockedMetaData).getPrecision(1);
    doReturn(0).when(mockedMetaData).getScale(1);

    doReturn(TABLE_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(255).when(mockedMetaData).getPrecision(2);
    doReturn(0).when(mockedMetaData).getScale(2);

    doReturn("isTemporary").when(mockedMetaData).getColumnName(3);
    doReturn("information").when(mockedMetaData).getColumnName(4);

    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(255).when(mockedMetaData).getPrecision(5);
    doReturn(0).when(mockedMetaData).getScale(5);

    doReturn(TABLE_TYPE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    doReturn(255).when(mockedMetaData).getPrecision(6);
    doReturn(0).when(mockedMetaData).getScale(6);

    doReturn(REMARKS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(7);
    doReturn(255).when(mockedMetaData).getPrecision(7);
    doReturn(0).when(mockedMetaData).getScale(7);

    // Mock the client call
    when(mockClient.executeStatement(
            eq(sqlStatement),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);

    // Mock result set iteration
    when(mockedResultSet.next()).thenReturn(true, false);
    for (ResultColumn resultColumn : TABLE_COLUMNS) {
      if (resultColumn == TABLE_COLUMNS.get(3)) {
        when(mockedResultSet.getObject(resultColumn.getResultSetColumnName())).thenReturn("TABLE");
      } else {
        when(mockedResultSet.getObject(resultColumn.getResultSetColumnName()))
            .thenReturn(TEST_COLUMN);
      }
    }

    // Set the mocked metadata for the result set
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);

    // Execute the test
    DatabricksResultSet actualResult =
        metadataClient.listTables(session, catalog, schema, table, null);

    // Validate the result set and metadata
    assertEquals(
        actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED, description);
    assertEquals(actualResult.getStatementId(), GET_TABLES_STATEMENT_ID, description);
    assertEquals(
        ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 1, description);

    // Verify metadata properties
    ResultSetMetaData actualMetaData = actualResult.getMetaData();
    assertEquals(actualMetaData.getColumnCount(), 10);
    assertEquals(actualMetaData.getColumnName(1), "TABLE_CAT");
    assertEquals(actualMetaData.getColumnType(1), Types.VARCHAR);
    assertEquals(actualMetaData.getPrecision(1), 128);
    assertEquals(actualMetaData.isNullable(1), ResultSetMetaData.columnNullable);

    assertEquals(actualMetaData.getColumnName(2), "TABLE_SCHEM");
    assertEquals(actualMetaData.getColumnType(2), Types.VARCHAR);
    assertEquals(actualMetaData.getPrecision(2), 128);
    assertEquals(actualMetaData.isNullable(2), ResultSetMetaData.columnNullable);

    assertEquals(actualMetaData.getColumnName(3), "TABLE_NAME");
    assertEquals(actualMetaData.getColumnType(3), Types.VARCHAR);
    assertEquals(actualMetaData.getPrecision(3), 128);
    assertEquals(actualMetaData.isNullable(3), ResultSetMetaData.columnNoNulls);

    assertEquals(actualMetaData.getColumnName(4), "TABLE_TYPE");
    assertEquals(actualMetaData.getColumnType(4), Types.VARCHAR);
    assertEquals(actualMetaData.getPrecision(4), 128);
    assertEquals(actualMetaData.isNullable(4), ResultSetMetaData.columnNoNulls);

    assertEquals(actualMetaData.getColumnName(5), "REMARKS");
    assertEquals(actualMetaData.getColumnType(5), Types.VARCHAR);
    assertEquals(actualMetaData.getPrecision(5), 254);
    assertEquals(actualMetaData.isNullable(5), ResultSetMetaData.columnNullable);
  }

  @ParameterizedTest
  @MethodSource("listColumnTestParams")
  void testListColumns(
      String sqlStatement,
      String catalog,
      String table,
      String schema,
      String column,
      String description)
      throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(sqlStatement),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_COLUMNS)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);

    doReturn(13).when(mockedMetaData).getColumnCount();
    doReturn(COL_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(3);
    doReturn(TABLE_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(COLUMN_TYPE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(COLUMN_SIZE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    doReturn(DECIMAL_DIGITS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(7);
    doReturn(NUM_PREC_RADIX_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(8);
    doReturn(NULLABLE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(9);
    doReturn(REMARKS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(10);
    doReturn(ORDINAL_POSITION_COLUMN.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(11);
    doReturn(IS_AUTO_INCREMENT_COLUMN.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(12);
    doReturn(IS_GENERATED_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(13);

    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);

    DatabricksResultSet actualResult =
        metadataClient.listColumns(session, catalog, schema, table, column);

    assertEquals(
        actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED, description);
    assertEquals(actualResult.getStatementId(), METADATA_STATEMENT_ID, description);
    assertEquals(
        ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 1, description);

    // verify metadata properties
    ResultSetMetaData actualMetaData = actualResult.getMetaData();
    assertEquals(actualMetaData.getColumnCount(), COLUMN_COLUMNS.size());
    List<ResultColumn> non_nullable_columns =
        NON_NULLABLE_COLUMNS_MAP.get(CommandName.LIST_COLUMNS);
    for (int i = 0; i < COLUMN_COLUMNS.size(); i++) {
      ResultColumn resultColumn = COLUMN_COLUMNS.get(i);
      assertEquals(actualMetaData.getColumnName(i + 1), resultColumn.getColumnName());
      assertEquals(actualMetaData.getColumnType(i + 1), resultColumn.getColumnTypeInt());
      assertEquals(actualMetaData.getColumnTypeName(i + 1), resultColumn.getColumnTypeString());
      if (LARGE_DISPLAY_COLUMNS.contains(resultColumn)) {
        assertEquals(actualMetaData.getPrecision(i + 1), 254);
      } else {
        assertEquals(actualMetaData.getPrecision(i + 1), resultColumn.getColumnPrecision());
      }

      if (non_nullable_columns.contains(resultColumn)) {
        assertEquals(actualMetaData.isNullable(i + 1), ResultSetMetaData.columnNoNulls);
      } else {
        assertEquals(actualMetaData.isNullable(i + 1), ResultSetMetaData.columnNullable);
      }
    }
  }

  private void stubColumnsMetaData() throws SQLException {
    doReturn(13).when(mockedMetaData).getColumnCount();
    doReturn(COL_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(3);
    doReturn(TABLE_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(COLUMN_TYPE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(COLUMN_SIZE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    doReturn(DECIMAL_DIGITS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(7);
    doReturn(NUM_PREC_RADIX_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(8);
    doReturn(NULLABLE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(9);
    doReturn(REMARKS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(10);
    doReturn(ORDINAL_POSITION_COLUMN.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(11);
    doReturn(IS_AUTO_INCREMENT_COLUMN.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(12);
    doReturn(IS_GENERATED_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(13);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
  }

  @Test
  void testListColumnsAllCatalogs() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq("SHOW COLUMNS IN ALL CATALOGS SCHEMA LIKE 'testSchema' TABLE LIKE 'testTable'"),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_COLUMNS)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    stubColumnsMetaData();

    // Null catalog issues a single "SHOW COLUMNS IN ALL CATALOGS" instead of enumerating catalogs
    DatabricksResultSet actualResult =
        metadataClient.listColumns(session, null, TEST_SCHEMA, TEST_TABLE, null);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
    assertEquals(1, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    // Should NOT fall back to enumerating catalogs via SHOW CATALOGS
    verify(mockClient, never())
        .executeStatement(eq("SHOW CATALOGS"), any(), any(), any(), any(), any(), any());
  }

  @Test
  void testListColumnsAllCatalogs_fallsBackOnParseSyntaxError() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    // "SHOW COLUMNS IN ALL CATALOGS" is unsupported on older DBR versions — the server returns a
    // parse syntax error, and the client falls back to enumerating catalogs (fetchColumnsAcross
    // Catalogs), which drives the metadata client returned by the session.
    DatabricksSQLException parseError =
        new DatabricksSQLException(
            "syntax error at or near \"ALL CATALOGS\"", PARSE_SYNTAX_ERROR_SQL_STATE);
    when(mockClient.executeStatement(
            eq("SHOW COLUMNS IN ALL CATALOGS"),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_COLUMNS)))
        .thenThrow(parseError);

    // Fallback enumerates catalogs through the session's metadata client. Return no catalogs so
    // the fallback yields an empty result set without needing the parallel per-catalog fan-out.
    IDatabricksMetadataClient sessionMetadataClient = mock(IDatabricksMetadataClient.class);
    when(session.getDatabricksMetadataClient()).thenReturn(sessionMetadataClient);
    when(session.getConnectionContext()).thenReturn(mock(IDatabricksConnectionContext.class));
    DatabricksResultSet emptyCatalogs = mock(DatabricksResultSet.class);
    when(emptyCatalogs.next()).thenReturn(false);
    when(sessionMetadataClient.listCatalogs(session)).thenReturn(emptyCatalogs);

    DatabricksResultSet actualResult = metadataClient.listColumns(session, null, null, null, null);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
    assertEquals(0, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    // Verify the fallback path was taken: catalogs were enumerated via the session client
    verify(sessionMetadataClient).listCatalogs(session);
  }

  @ParameterizedTest
  @MethodSource("listSchemasTestParams")
  void testListSchemas(String sqlStatement, String schema, String description) throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(sqlStatement),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject("databaseName")).thenReturn(TEST_COLUMN);
    doReturn(2).when(mockedMetaData).getColumnCount();
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedResultSet.findColumn(CATALOG_RESULT_COLUMN.getResultSetColumnName()))
        .thenThrow(DatabricksSQLException.class);
    DatabricksResultSet actualResult = metadataClient.listSchemas(session, TEST_CATALOG, schema);
    assertEquals(
        actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED, description);
    assertEquals(actualResult.getStatementId(), METADATA_STATEMENT_ID, description);
    assertEquals(
        ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 1, description);
  }

  /**
   * Tests that getSchemas with a JDBC-escaped, mixed-case catalog name returns the unescaped,
   * lowercased catalog name in the TABLE_CATALOG column. This reproduces the SEA/Thrift parity
   * issue where SHOW SCHEMAS IN `catalog` doesn't return a catalog column from the server, so the
   * client populates it from the parameter — which must be unescaped and lowercased.
   */
  @Test
  void testListSchemasWithEscapedUnderscoreCatalog() throws SQLException {
    String escapedCatalog = "Comparator\\_Tests";
    String expectedCatalog = "comparator_tests";
    // CommandBuilder strips escapes for SQL: SHOW SCHEMAS IN `Comparator_Tests`
    String expectedSQL = "SHOW SCHEMAS IN `Comparator_Tests`";

    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(expectedSQL),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject("databaseName")).thenReturn("default");
    doReturn(2).when(mockedMetaData).getColumnCount();
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    // SHOW SCHEMAS IN `catalog` doesn't return a catalog column — the client must populate it
    when(mockedResultSet.findColumn(CATALOG_RESULT_COLUMN.getResultSetColumnName()))
        .thenThrow(DatabricksSQLException.class);

    DatabricksResultSet actualResult = metadataClient.listSchemas(session, escapedCatalog, null);

    assertTrue(actualResult.next());
    // TABLE_CATALOG (column 2) should be unescaped and lowercased
    assertEquals(
        expectedCatalog,
        actualResult.getObject(2),
        "TABLE_CATALOG should be unescaped and lowercased to match Thrift behavior");
  }

  @Test
  void testListSchemasNullCatalog() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq("SHOW SCHEMAS IN ALL CATALOGS LIKE 'a*'"),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_SCHEMAS)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject("databaseName")).thenReturn(TEST_COLUMN);
    when(mockedResultSet.getObject("catalog")).thenReturn(TEST_CATALOG);
    doReturn(2).when(mockedMetaData).getColumnCount();
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedResultSet.findColumn(CATALOG_RESULT_COLUMN.getResultSetColumnName())).thenReturn(2);
    DatabricksResultSet actualResult = metadataClient.listSchemas(session, null, "a*");
    assertEquals(actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED);
    assertEquals(actualResult.getStatementId(), METADATA_STATEMENT_ID);
    assertEquals(((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 1);

    // Check the first row of the result set
    assertTrue(actualResult.next());
    assertEquals(TEST_COLUMN, actualResult.getObject(1));
    assertEquals(TEST_CATALOG, actualResult.getObject(2));

    // Check that the result set is empty after the first row
    assertFalse(actualResult.next());
  }

  @Test
  void testListPrimaryKeys() throws SQLException {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq("SHOW KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_PRIMARY_KEYS)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    for (ResultColumn resultColumn : PRIMARY_KEYS_COLUMNS) {
      when(mockedResultSet.getObject(resultColumn.getResultSetColumnName()))
          .thenReturn(TEST_COLUMN);
    }
    doReturn(6).when(mockedMetaData).getColumnCount();
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(TABLE_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(3);
    doReturn(COL_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(KEY_SEQUENCE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(PRIMARY_KEY_NAME_COLUMN.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(6);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    DatabricksResultSet actualResult =
        metadataClient.listPrimaryKeys(session, TEST_CATALOG, TEST_SCHEMA, TEST_TABLE);
    assertEquals(actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED);
    assertEquals(actualResult.getStatementId(), METADATA_STATEMENT_ID);
    assertEquals(((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 1);
  }

  @Test
  void testListImportedKeys() throws Exception {
    ImportedKeysDatabricksResultSetAdapter resultSetAdapter =
        new ImportedKeysDatabricksResultSetAdapter();
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(
                "SHOW FOREIGN KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CROSS_REFERENCE)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    for (ResultColumn resultColumn : IMPORTED_KEYS_COLUMNS) {
      when(mockedResultSet.getObject(
              resultSetAdapter.mapColumn(resultColumn).getResultSetColumnName()))
          .thenReturn(TEST_COLUMN);
    }
    doReturn(14).when(mockedMetaData).getColumnCount();
    doReturn(PKTABLE_CAT.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(PKTABLE_SCHEM.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(PKTABLE_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(3);
    doReturn(PKCOLUMN_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(FKTABLE_CAT.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(FKTABLE_SCHEM.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    doReturn(FKTABLE_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(7);
    doReturn(FKCOLUMN_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(8);
    doReturn(KEY_SEQUENCE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(9);
    doReturn(UPDATE_RULE.getResultSetColumnName()).when(mockedMetaData).getColumnName(10);
    doReturn(DELETE_RULE.getResultSetColumnName()).when(mockedMetaData).getColumnName(11);
    doReturn(FK_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(12);
    doReturn(PK_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(13);
    doReturn(DEFERRABILITY.getResultSetColumnName()).when(mockedMetaData).getColumnName(14);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    try (DatabricksResultSet actualResult =
        metadataClient.listImportedKeys(session, TEST_CATALOG, TEST_SCHEMA, TEST_TABLE)) {
      assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
      assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
      assertEquals(1, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    }
  }

  @Test
  void testImportedKeys_throwsParseSyntaxError() throws Exception {
    DatabricksSQLException exception =
        new DatabricksSQLException(
            "syntax error at or near \"foreign\"", PARSE_SYNTAX_ERROR_SQL_STATE);
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(
                "SHOW FOREIGN KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CROSS_REFERENCE)))
        .thenThrow(exception);
    try (DatabricksResultSet actualResult =
        metadataClient.listImportedKeys(session, TEST_CATALOG, TEST_SCHEMA, TEST_TABLE)) {
      assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
      assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
      assertEquals(14, actualResult.getMetaData().getColumnCount());
      // Parse syntax error is handled gracefully to return empty result set
      assertEquals(0, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    }
  }

  @Test
  void testListExportedKeys() throws Exception {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    ResultSet resultSet = metadataClient.listExportedKeys(session, "catalog", "schema", "table");
    assertNotNull(resultSet);

    assertEquals(14, resultSet.getMetaData().getColumnCount());
    assertSame("PKTABLE_CAT", resultSet.getMetaData().getColumnName(1));
    assertSame("PKTABLE_SCHEM", resultSet.getMetaData().getColumnName(2));
    assertEquals("PKTABLE_NAME", resultSet.getMetaData().getColumnName(3));
    assertEquals("PKCOLUMN_NAME", resultSet.getMetaData().getColumnName(4));
    assertEquals("FKTABLE_CAT", resultSet.getMetaData().getColumnName(5));
    assertEquals("FKTABLE_SCHEM", resultSet.getMetaData().getColumnName(6));

    assertEquals(1, resultSet.getMetaData().isNullable(1));
    assertEquals(1, resultSet.getMetaData().isNullable(2));
    assertEquals(0, resultSet.getMetaData().isNullable(3));
    assertEquals(0, resultSet.getMetaData().isNullable(4));
    assertEquals(1, resultSet.getMetaData().isNullable(5));
    assertEquals(1, resultSet.getMetaData().isNullable(6));
    assertEquals(0, resultSet.getMetaData().isNullable(7));
    assertEquals(0, resultSet.getMetaData().isNullable(8));
    assertEquals(0, resultSet.getMetaData().isNullable(9));
    assertEquals(1, resultSet.getMetaData().isNullable(10));
    assertEquals(1, resultSet.getMetaData().isNullable(11));
    assertEquals(1, resultSet.getMetaData().isNullable(12));
    assertEquals(1, resultSet.getMetaData().isNullable(13));
    assertEquals(0, resultSet.getMetaData().isNullable(14));

    // Result set is empty
    assertFalse(resultSet.next());
  }

  @Test
  void testListCrossReferences() throws Exception {
    CrossReferenceKeysDatabricksResultSetAdapter resultSetAdapter =
        new CrossReferenceKeysDatabricksResultSetAdapter(
            "parentCatalog", "parentNamespace", "parentTable");
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(
                "SHOW FOREIGN KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CROSS_REFERENCE)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getString(PARENT_CATALOG_NAME.getResultSetColumnName()))
        .thenReturn("parentCatalog");
    when(mockedResultSet.getString(PARENT_NAMESPACE_NAME.getResultSetColumnName()))
        .thenReturn("parentNamespace");
    when(mockedResultSet.getString(PARENT_TABLE_NAME.getResultSetColumnName()))
        .thenReturn("parentTable");
    for (ResultColumn resultColumn : CROSS_REFERENCE_COLUMNS) {
      if (resultColumn.getResultSetColumnName().equals(PKTABLE_CAT.getResultSetColumnName())) {
        when(mockedResultSet.getObject(
                resultSetAdapter.mapColumn(resultColumn).getResultSetColumnName()))
            .thenReturn("parentCatalog");
      } else if (resultColumn
          .getResultSetColumnName()
          .equals(PKTABLE_SCHEM.getResultSetColumnName())) {
        when(mockedResultSet.getObject(
                resultSetAdapter.mapColumn(resultColumn).getResultSetColumnName()))
            .thenReturn("parentNamespace");
      } else if (resultColumn
          .getResultSetColumnName()
          .equals(PKTABLE_NAME.getResultSetColumnName())) {
        // Foreign keys available for the required parent catalog, schema, and table
        when(mockedResultSet.getObject(
                resultSetAdapter.mapColumn(resultColumn).getResultSetColumnName()))
            .thenReturn("parentTable");
      } else {
        when(mockedResultSet.getObject(
                resultSetAdapter.mapColumn(resultColumn).getResultSetColumnName()))
            .thenReturn(TEST_COLUMN);
      }
    }
    doReturn(14).when(mockedMetaData).getColumnCount();
    doReturn(PKTABLE_CAT.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(PKTABLE_SCHEM.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(PKTABLE_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(3);
    doReturn(PKCOLUMN_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(FKTABLE_CAT.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(FKTABLE_SCHEM.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    doReturn(FKTABLE_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(7);
    doReturn(FKCOLUMN_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(8);
    doReturn(KEY_SEQUENCE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(9);
    doReturn(UPDATE_RULE.getResultSetColumnName()).when(mockedMetaData).getColumnName(10);
    doReturn(DELETE_RULE.getResultSetColumnName()).when(mockedMetaData).getColumnName(11);
    doReturn(FK_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(12);
    doReturn(PK_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(13);
    doReturn(DEFERRABILITY.getResultSetColumnName()).when(mockedMetaData).getColumnName(14);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    try (DatabricksResultSet actualResult =
        metadataClient.listCrossReferences(
            session,
            "parentCatalog",
            "parentNamespace",
            "parentTable",
            TEST_CATALOG,
            TEST_SCHEMA,
            TEST_TABLE)) {
      assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
      assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
      assertEquals(1, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    }
  }

  /**
   * Tests that getCrossReference returns empty result set (not an exception) when foreign table is
   * null. Matches Thrift server behavior where null table means "unspecified" and returns empty.
   */
  @Test
  void testListCrossReferences_allForeignParamsNull_returnsEmpty() throws Exception {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksResultSet result =
        metadataClient.listCrossReferences(
            session, TEST_CATALOG, TEST_SCHEMA, TEST_TABLE, null, null, null);
    assertFalse(result.next(), "Should return empty when foreign table is null");
  }

  /**
   * Tests that getCrossReference returns empty result set when parent table is null but foreign
   * table is specified. Thrift server requires parentTable, but the null check is at the
   * DatabricksDatabaseMetaData layer. At this layer, null parentTable with null foreignTable
   * returns empty since foreignTable == null triggers the early return.
   */
  @Test
  void testListCrossReferences_bothTablesNull_returnsEmpty() throws Exception {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksResultSet result =
        metadataClient.listCrossReferences(session, null, null, null, null, null, null);
    assertFalse(result.next(), "Should return empty when both tables are null");
  }

  @Test
  void testListCrossReferences_throwsParseSyntaxError() throws Exception {
    DatabricksSQLException exception =
        new DatabricksSQLException(
            "syntax error at or near \"foreign\"", PARSE_SYNTAX_ERROR_SQL_STATE);
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(
                "SHOW FOREIGN KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CROSS_REFERENCE)))
        .thenThrow(exception);
    try (DatabricksResultSet actualResult =
        metadataClient.listCrossReferences(
            session,
            "parentCatalog",
            "parentSchema",
            "parentTable",
            TEST_CATALOG,
            TEST_SCHEMA,
            TEST_TABLE)) {
      assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
      assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
      assertEquals(14, actualResult.getMetaData().getColumnCount());
      // Parse syntax error is handled gracefully to return empty result set
      assertEquals(0, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    }
  }

  @Test
  void testListCrossReferences_notAvailable() throws Exception {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(
                "SHOW FOREIGN KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CROSS_REFERENCE)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getString(PARENT_CATALOG_NAME.getResultSetColumnName()))
        .thenReturn("parentCatalog");
    when(mockedResultSet.getString(PARENT_NAMESPACE_NAME.getResultSetColumnName()))
        .thenReturn("parentSchema");
    // Foreign keys from a different parent table while the requirement is `parentTable`
    when(mockedResultSet.getString(PARENT_TABLE_NAME.getResultSetColumnName()))
        .thenReturn("differentParentTable");
    doReturn(14).when(mockedMetaData).getColumnCount();
    doReturn(PKTABLE_CAT.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(PKTABLE_SCHEM.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(PKTABLE_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(3);
    doReturn(PKCOLUMN_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(FKTABLE_CAT.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(FKTABLE_SCHEM.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    doReturn(FKTABLE_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(7);
    doReturn(FKCOLUMN_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(8);
    doReturn(KEY_SEQUENCE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(9);
    doReturn(UPDATE_RULE.getResultSetColumnName()).when(mockedMetaData).getColumnName(10);
    doReturn(DELETE_RULE.getResultSetColumnName()).when(mockedMetaData).getColumnName(11);
    doReturn(FK_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(12);
    doReturn(PK_NAME.getResultSetColumnName()).when(mockedMetaData).getColumnName(13);
    doReturn(DEFERRABILITY.getResultSetColumnName()).when(mockedMetaData).getColumnName(14);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    try (DatabricksResultSet actualResult =
        metadataClient.listCrossReferences(
            session,
            "parentCatalog",
            "parentSchema",
            "parentTable",
            TEST_CATALOG,
            TEST_SCHEMA,
            TEST_TABLE)) {
      assertEquals(14, actualResult.getMetaData().getColumnCount());
      assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
      assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
      // No foreign keys for the required parent table
      assertEquals(0, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    }
  }

  @ParameterizedTest
  @MethodSource("listFunctionsTestParams")
  void testGetFunctions(
      String sql, String catalog, String schema, String functionPattern, String description)
      throws SQLException {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(sql),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    doReturn(6).when(mockedMetaData).getColumnCount();
    doReturn(FUNCTION_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(FUNCTION_SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(FUNCTION_CATALOG_COLUMN.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(3);
    doReturn(REMARKS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(FUNCTION_TYPE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(SPECIFIC_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    DatabricksResultSet actualResult =
        metadataClient.listFunctions(session, catalog, schema, functionPattern);
    assertEquals(
        actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED, description);
    assertEquals(actualResult.getStatementId(), GET_FUNCTIONS_STATEMENT_ID, description);
    assertEquals(
        ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 1, description);
  }

  @Test
  void testListFunctionsWithNullCatalog() throws SQLException {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    when(session.getCurrentCatalog()).thenReturn("current_catalog");
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    String expectedSQL =
        "SHOW FUNCTIONS IN CATALOG `current_catalog` SCHEMA LIKE 'testSchema' LIKE 'functionPattern'";
    when(mockClient.executeStatement(
            eq(expectedSQL),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    doReturn(6).when(mockedMetaData).getColumnCount();
    doReturn(FUNCTION_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(FUNCTION_SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(FUNCTION_CATALOG_COLUMN.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(3);
    doReturn(REMARKS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(FUNCTION_TYPE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(SPECIFIC_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);

    DatabricksResultSet actualResult =
        metadataClient.listFunctions(session, null, TEST_SCHEMA, TEST_FUNCTION_PATTERN);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(GET_FUNCTIONS_STATEMENT_ID, actualResult.getStatementId());
    assertEquals(1, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
  }

  @Test
  void nativeListFunctionsPreservesNullRequestedCatalog() throws SQLException {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    when(session.getCurrentCatalog()).thenReturn("current_catalog");
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);
    when(mockClient.executeStatement(
            eq(
                "SHOW FUNCTIONS IN CATALOG `current_catalog` SCHEMA LIKE 'testSchema' LIKE 'functionPattern'"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_FUNCTIONS)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.isThriftNativeMetadataResult()).thenReturn(true);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedMetaData.getColumnCount()).thenReturn(FUNCTION_COLUMNS.size());
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject(1)).thenReturn("current_catalog");
    when(mockedResultSet.getObject(2)).thenReturn(TEST_SCHEMA);
    when(mockedResultSet.getObject(3)).thenReturn("function");
    when(mockedResultSet.getObject(4)).thenReturn(null);
    when(mockedResultSet.getObject(5)).thenReturn((short) 1);
    when(mockedResultSet.getObject(6)).thenReturn("function");

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    DatabricksResultSet result =
        metadataClient.listFunctions(session, null, TEST_SCHEMA, TEST_FUNCTION_PATTERN);

    assertTrue(result.next());
    assertNull(result.getString("FUNCTION_CAT"));
    assertEquals("function", result.getString("FUNCTION_NAME"));
    assertFalse(result.next());
  }

  @Test
  void testKeyBasedOpsThrowForNullTable() {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksSQLException primaryKeysError =
        assertThrows(
            DatabricksSQLException.class,
            () -> metadataClient.listPrimaryKeys(session, TEST_CATALOG, TEST_SCHEMA, null),
            "listPrimaryKeys should throw for null table");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), primaryKeysError.getErrorCode());
    assertEquals(SYNTAX_OR_ACCESS_VIOLATION_SQLSTATE, primaryKeysError.getSQLState());

    DatabricksSQLException importedKeysError =
        assertThrows(
            DatabricksSQLException.class,
            () -> metadataClient.listImportedKeys(session, TEST_CATALOG, TEST_SCHEMA, null),
            "listImportedKeys should throw for null table");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), importedKeysError.getErrorCode());
    assertEquals(SYNTAX_OR_ACCESS_VIOLATION_SQLSTATE, importedKeysError.getSQLState());
  }

  @Test
  void testKeyBasedOpsThrowForEmptyTable() {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksSQLException primaryKeysError =
        assertThrows(
            DatabricksSQLException.class,
            () -> metadataClient.listPrimaryKeys(session, TEST_CATALOG, TEST_SCHEMA, ""),
            "listPrimaryKeys should throw for empty table");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), primaryKeysError.getErrorCode());
    assertEquals(OPERATION_ERROR_SQLSTATE, primaryKeysError.getSQLState());

    DatabricksSQLException importedKeysError =
        assertThrows(
            DatabricksSQLException.class,
            () -> metadataClient.listImportedKeys(session, TEST_CATALOG, TEST_SCHEMA, ""),
            "listImportedKeys should throw for empty table");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), importedKeysError.getErrorCode());
    assertEquals(OPERATION_ERROR_SQLSTATE, importedKeysError.getSQLState());
  }

  @Test
  void testKeyBasedOpsThrowForNullSchemaWithExplicitCatalog() {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksSQLException primaryKeysError =
        assertThrows(
            DatabricksSQLException.class,
            () -> metadataClient.listPrimaryKeys(session, "any_catalog", null, TEST_TABLE),
            "listPrimaryKeys should throw for null schema with explicit catalog");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), primaryKeysError.getErrorCode());
    assertEquals(OPERATION_ERROR_SQLSTATE, primaryKeysError.getSQLState());

    DatabricksSQLException importedKeysError =
        assertThrows(
            DatabricksSQLException.class,
            () -> metadataClient.listImportedKeys(session, "any_catalog", null, TEST_TABLE),
            "listImportedKeys should throw for null schema with explicit catalog");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), importedKeysError.getErrorCode());
    assertEquals(OPERATION_ERROR_SQLSTATE, importedKeysError.getSQLState());
  }

  @Test
  void testExportedKeysThrowsForNullTable() {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksSQLException exportedKeysError =
        assertThrows(
            DatabricksSQLException.class,
            () -> metadataClient.listExportedKeys(session, TEST_CATALOG, TEST_SCHEMA, null),
            "listExportedKeys should throw for null table");
    assertEquals(EXECUTE_STATEMENT_FAILED.getCode(), exportedKeysError.getErrorCode());
    assertEquals(SYNTAX_OR_ACCESS_VIOLATION_SQLSTATE, exportedKeysError.getSQLState());
  }

  private enum KeyedMetadataCall {
    PRIMARY_KEYS,
    IMPORTED_KEYS,
    EXPORTED_KEYS,
    CROSS_REFERENCE
  }

  private DatabricksResultSet callKeyedMetadata(
      KeyedMetadataCall call, String catalog, String schema, String table) throws SQLException {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    switch (call) {
      case PRIMARY_KEYS:
        return metadataClient.listPrimaryKeys(session, catalog, schema, table);
      case IMPORTED_KEYS:
        return metadataClient.listImportedKeys(session, catalog, schema, table);
      case EXPORTED_KEYS:
        return metadataClient.listExportedKeys(session, catalog, schema, table);
      default:
        return metadataClient.listCrossReferences(
            session, "parentCatalog", "parentSchema", "parentTable", catalog, schema, table);
    }
  }

  /**
   * Null-argument grid for key-based metadata when the session has no current catalog or schema.
   * Each row expects either an empty result (null SQLState) or the SQLState of the thrown "Invalid
   * argument" error, which is what the Thrift server returns for the same arguments.
   */
  private static Stream<Arguments> keyedMetadataNullArgumentParams() {
    String noTableState = SYNTAX_OR_ACCESS_VIOLATION_SQLSTATE;
    String noSchemaState = OPERATION_ERROR_SQLSTATE;
    return Stream.of(
        // null catalog: nothing to resolve it against, so the result is empty
        Arguments.of(KeyedMetadataCall.PRIMARY_KEYS, null, TEST_SCHEMA, TEST_TABLE, null),
        Arguments.of(KeyedMetadataCall.IMPORTED_KEYS, null, TEST_SCHEMA, TEST_TABLE, null),
        Arguments.of(KeyedMetadataCall.EXPORTED_KEYS, null, TEST_SCHEMA, TEST_TABLE, null),
        Arguments.of(KeyedMetadataCall.CROSS_REFERENCE, null, TEST_SCHEMA, TEST_TABLE, null),
        // null catalog and null schema
        Arguments.of(KeyedMetadataCall.PRIMARY_KEYS, null, null, TEST_TABLE, null),
        Arguments.of(KeyedMetadataCall.IMPORTED_KEYS, null, null, TEST_TABLE, null),
        Arguments.of(KeyedMetadataCall.EXPORTED_KEYS, null, null, TEST_TABLE, null),
        Arguments.of(KeyedMetadataCall.CROSS_REFERENCE, null, null, TEST_TABLE, null),
        // null schema with an explicit catalog
        Arguments.of(KeyedMetadataCall.PRIMARY_KEYS, TEST_CATALOG, null, TEST_TABLE, noSchemaState),
        Arguments.of(
            KeyedMetadataCall.IMPORTED_KEYS, TEST_CATALOG, null, TEST_TABLE, noSchemaState),
        Arguments.of(KeyedMetadataCall.EXPORTED_KEYS, TEST_CATALOG, null, TEST_TABLE, null),
        Arguments.of(
            KeyedMetadataCall.CROSS_REFERENCE, TEST_CATALOG, null, TEST_TABLE, noSchemaState),
        // null table
        Arguments.of(KeyedMetadataCall.PRIMARY_KEYS, TEST_CATALOG, TEST_SCHEMA, null, noTableState),
        Arguments.of(
            KeyedMetadataCall.IMPORTED_KEYS, TEST_CATALOG, TEST_SCHEMA, null, noTableState),
        Arguments.of(
            KeyedMetadataCall.EXPORTED_KEYS, TEST_CATALOG, TEST_SCHEMA, null, noTableState),
        Arguments.of(KeyedMetadataCall.CROSS_REFERENCE, TEST_CATALOG, TEST_SCHEMA, null, null),
        // all null
        Arguments.of(KeyedMetadataCall.PRIMARY_KEYS, null, null, null, noTableState),
        Arguments.of(KeyedMetadataCall.IMPORTED_KEYS, null, null, null, noTableState),
        Arguments.of(KeyedMetadataCall.EXPORTED_KEYS, null, null, null, noTableState),
        Arguments.of(KeyedMetadataCall.CROSS_REFERENCE, null, null, null, null));
  }

  @ParameterizedTest(name = "{0}({1}, {2}, {3}) -> {4}")
  @MethodSource("keyedMetadataNullArgumentParams")
  void testKeyedMetadataNullArguments_sessionWithoutCurrentCatalog(
      KeyedMetadataCall call, String catalog, String schema, String table, String errorSqlState)
      throws Exception {
    lenient().when(session.getCurrentCatalogAndSchema()).thenReturn(new String[] {null, null});

    if (errorSqlState != null) {
      DatabricksSQLException error =
          assertThrows(
              DatabricksSQLException.class, () -> callKeyedMetadata(call, catalog, schema, table));
      assertEquals(errorSqlState, error.getSQLState());
    } else {
      try (DatabricksResultSet result = callKeyedMetadata(call, catalog, schema, table)) {
        assertFalse(result.next());
      }
    }
  }

  private static Stream<Arguments> keyedMetadataCurrentCatalogParams() {
    String primaryKeys = "SHOW KEYS";
    String foreignKeys = "SHOW FOREIGN KEYS";
    return Stream.of(
        Arguments.of(
            KeyedMetadataCall.PRIMARY_KEYS,
            TEST_SCHEMA,
            primaryKeys
                + " IN CATALOG `currentCatalog` IN SCHEMA `testSchema` IN TABLE `testTable`",
            MetadataOperationType.GET_PRIMARY_KEYS),
        Arguments.of(
            KeyedMetadataCall.PRIMARY_KEYS,
            null,
            primaryKeys
                + " IN CATALOG `currentCatalog` IN SCHEMA `currentSchema` IN TABLE `testTable`",
            MetadataOperationType.GET_PRIMARY_KEYS),
        Arguments.of(
            KeyedMetadataCall.IMPORTED_KEYS,
            TEST_SCHEMA,
            foreignKeys
                + " IN CATALOG `currentCatalog` IN SCHEMA `testSchema` IN TABLE `testTable`",
            MetadataOperationType.GET_CROSS_REFERENCE),
        Arguments.of(
            KeyedMetadataCall.IMPORTED_KEYS,
            null,
            foreignKeys
                + " IN CATALOG `currentCatalog` IN SCHEMA `currentSchema` IN TABLE `testTable`",
            MetadataOperationType.GET_CROSS_REFERENCE));
  }

  /**
   * A null catalog is resolved against the session, and a missing object yields an empty result.
   */
  @ParameterizedTest(name = "{0} schema={1}")
  @MethodSource("keyedMetadataCurrentCatalogParams")
  void testKeyedMetadataNullCatalog_resolvesAgainstCurrentCatalog(
      KeyedMetadataCall call, String schema, String expectedSql, MetadataOperationType operation)
      throws Exception {
    when(session.getCurrentCatalogAndSchema())
        .thenReturn(new String[] {"currentCatalog", "currentSchema"});
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    when(mockClient.executeStatement(
            eq(expectedSql),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(operation)))
        .thenThrow(new DatabricksSQLException("not found", OBJECT_NOT_FOUND_SQL_STATE));

    try (DatabricksResultSet result = callKeyedMetadata(call, null, schema, TEST_TABLE)) {
      assertFalse(result.next());
    }
  }

  @Test
  void testListTypeInfo() {
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    assertNotNull(metadataClient.listTypeInfo(session));
  }

  @Test
  void testListTablesAllCatalogs() throws SQLException {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq("SHOW TABLES IN ALL CATALOGS SCHEMA LIKE 'testSchema' LIKE 'testTable'"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_TABLES)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    for (ResultColumn resultColumn : TABLE_COLUMNS) {
      when(mockedResultSet.getObject(resultColumn.getResultSetColumnName()))
          .thenReturn(TEST_COLUMN);
    }
    when(mockedResultSet.getObject("tableType")).thenReturn("TABLE");
    doReturn(10).when(mockedMetaData).getColumnCount();
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    doReturn(TABLE_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(3);
    doReturn(TABLE_TYPE_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(4);
    doReturn(REMARKS_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(5);
    doReturn(TYPE_CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(6);
    doReturn(TYPE_SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(7);
    doReturn(TYPE_NAME_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(8);
    doReturn(SELF_REFERENCING_COLUMN_NAME.getResultSetColumnName())
        .when(mockedMetaData)
        .getColumnName(9);
    doReturn(REF_GENERATION_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(10);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    DatabricksResultSet actualResult =
        metadataClient.listTables(session, null, TEST_SCHEMA, TEST_TABLE, null);
    assertEquals(actualResult.getStatementStatus().getState(), StatementState.SUCCEEDED);
    assertEquals(actualResult.getStatementId(), GET_TABLES_STATEMENT_ID);
    assertEquals(((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), 1);
  }

  @Test
  void testGetTablesAllCatalogs_throwsParseSyntaxError() throws Exception {
    DatabricksSQLException exception =
        new DatabricksSQLException("syntax error at or near \"IN\"", PARSE_SYNTAX_ERROR_SQL_STATE);
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq("SHOW TABLES IN ALL CATALOGS SCHEMA LIKE 'testSchema' LIKE 'testTable'"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_TABLES)))
        .thenThrow(exception);
    try (DatabricksResultSet actualResult =
        metadataClient.listTables(session, null, TEST_SCHEMA, TEST_TABLE, null)) {
      assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
      assertEquals(GET_TABLES_STATEMENT_ID, actualResult.getStatementId());
      assertEquals(10, actualResult.getMetaData().getColumnCount());
      // Parse syntax error is handled gracefully to return empty result set
      assertEquals(0, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    }
  }

  @Test
  void testListSchemasWithMultipleCatalogSupportEnabled() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    when(mockClient.getConnectionContext()).thenReturn(mock(IDatabricksConnectionContext.class));
    when(mockClient.getConnectionContext().getEnableMultipleCatalogSupport()).thenReturn(true);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    String expectedSQL = "SHOW SCHEMAS IN ALL CATALOGS";
    when(mockClient.executeStatement(
            eq(expectedSQL),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);

    when(mockedResultSet.next()).thenReturn(true, true, true, false);
    when(mockedResultSet.getObject("databaseName")).thenReturn("schema1", "schema2", "schema3");
    doReturn(2).when(mockedMetaData).getColumnCount();
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedResultSet.findColumn(CATALOG_RESULT_COLUMN.getResultSetColumnName()))
        .thenThrow(DatabricksSQLException.class);

    DatabricksResultSet actualResult = metadataClient.listSchemas(session, null, null);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
    assertEquals(3, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
  }

  @Test
  void testListSchemasWithMultipleCatalogSupportDisabled() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    when(session.getCurrentCatalog()).thenReturn("current_catalog");
    when(mockClient.getConnectionContext()).thenReturn(mock(IDatabricksConnectionContext.class));
    when(mockClient.getConnectionContext().getEnableMultipleCatalogSupport()).thenReturn(false);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    String expectedSQL = "SHOW SCHEMAS IN `current_catalog`";
    when(mockClient.executeStatement(
            eq(expectedSQL),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);

    when(mockedResultSet.next()).thenReturn(true, true, false);
    when(mockedResultSet.getObject("databaseName")).thenReturn("schema1", "schema2");
    doReturn(2).when(mockedMetaData).getColumnCount();
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedResultSet.findColumn(CATALOG_RESULT_COLUMN.getResultSetColumnName()))
        .thenThrow(DatabricksSQLException.class);

    DatabricksResultSet actualResult = metadataClient.listSchemas(session, null, null);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
    assertEquals(2, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
  }

  @Test
  void testListTables_handlesNullSqlStateWithoutNPE() throws Exception {
    DatabricksSQLException exception =
        new DatabricksSQLException(
            "[SCHEMA_NOT_FOUND] The schema cannot be found. SQLSTATE: 42704", (String) null);

    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq("SHOW TABLES IN CATALOG ``"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_TABLES)))
        .thenThrow(exception);

    // SCHEMA_NOT_FOUND is now treated as "object not found" and returns empty result
    // instead of throwing — per JDBC spec, non-existent objects should return empty rows
    DatabricksResultSet result = metadataClient.listTables(session, "", null, null, null);
    assertNotNull(result);
  }

  @Test
  void testListSchemas_handlesNullSqlStateWithoutNPE() throws Exception {
    DatabricksSQLException exception =
        new DatabricksSQLException(
            "syntax error at or near \"ALL CATALOGS\"", (String) null); // null SQL state

    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq("SHOW SCHEMAS IN ALL CATALOGS"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_SCHEMAS)))
        .thenThrow(exception);

    // This should throw the original exception, not NPE
    assertThrows(
        DatabricksSQLException.class, () -> metadataClient.listSchemas(session, null, null));
  }

  @Test
  void testListImportedKeys_handlesNullSqlStateWithoutNPE() throws Exception {
    DatabricksSQLException exception =
        new DatabricksSQLException(
            "syntax error at or near \"foreign\"", (String) null); // null SQL state

    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(
                "SHOW FOREIGN KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CROSS_REFERENCE)))
        .thenThrow(exception);

    // This should throw the original exception, not NPE
    assertThrows(
        DatabricksSQLException.class,
        () -> metadataClient.listImportedKeys(session, TEST_CATALOG, TEST_SCHEMA, TEST_TABLE));
  }

  @Test
  void testListCrossReferences_handlesNullSqlStateWithoutNPE() throws Exception {
    DatabricksSQLException exception =
        new DatabricksSQLException(
            "syntax error at or near \"foreign\"", (String) null); // null SQL state

    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(
                "SHOW FOREIGN KEYS IN CATALOG `catalog1` IN SCHEMA `testSchema` IN TABLE `testTable`"),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_CROSS_REFERENCE)))
        .thenThrow(exception);

    // This should throw the original exception, not NPE
    assertThrows(
        DatabricksSQLException.class,
        () ->
            metadataClient.listCrossReferences(
                session,
                "parentCatalog",
                "parentSchema",
                "parentTable",
                TEST_CATALOG,
                TEST_SCHEMA,
                TEST_TABLE));
  }

  @Test
  void testListCatalogsWithMultipleCatalogSupportDisabled() throws SQLException {
    when(session.getCurrentCatalog()).thenReturn("my_catalog");
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    DatabricksResultSet actualResult = metadataClient.listCatalogs(session);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(GET_CATALOGS_STATEMENT_ID, actualResult.getStatementId());
    assertEquals(1, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
    assertTrue(actualResult.next());
    assertEquals("my_catalog", actualResult.getString("TABLE_CAT"));
    verify(mockClient, never())
        .executeStatement(anyString(), any(), any(), any(), any(), any(), any());
  }

  @Test
  void testListTablesWithMultipleCatalogSupportDisabledAndDifferentCatalog() throws SQLException {
    when(session.getCurrentCatalog()).thenReturn("current_catalog");
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    // Try to access a different catalog - should return empty
    DatabricksResultSet actualResult =
        metadataClient.listTables(session, "different_catalog", null, null, null);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(GET_TABLES_STATEMENT_ID, actualResult.getStatementId());
    // Should return empty result set
    assertEquals(0, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
  }

  @Test
  void testListPrimaryKeysWithMultipleCatalogSupportDisabledAndDifferentCatalog()
      throws SQLException {
    when(session.getCurrentCatalog()).thenReturn("current_catalog");
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(false);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    // Try to access a different catalog - should return empty
    DatabricksResultSet actualResult =
        metadataClient.listPrimaryKeys(session, "different_catalog", "schema", "table");

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    assertEquals(METADATA_STATEMENT_ID, actualResult.getStatementId());
    // Should return empty result set
    assertEquals(0, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows());
  }

  @Test
  void testNoUnnecessaryGetCurrentCatalogCallWhenSupportEnabled() throws SQLException {
    when(session.getComputeResource()).thenReturn(mockedComputeResource);
    IDatabricksConnectionContext mockContext = mock(IDatabricksConnectionContext.class);
    when(mockContext.getEnableMultipleCatalogSupport()).thenReturn(true);
    when(mockClient.getConnectionContext()).thenReturn(mockContext);

    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);

    String expectedSQL = "SHOW SCHEMAS IN `test_catalog`";
    when(mockClient.executeStatement(
            eq(expectedSQL),
            eq(mockedComputeResource),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            any(MetadataOperationType.class)))
        .thenReturn(mockedResultSet);

    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject("databaseName")).thenReturn("schema1");
    doReturn(2).when(mockedMetaData).getColumnCount();
    doReturn(SCHEMA_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(1);
    doReturn(CATALOG_COLUMN.getResultSetColumnName()).when(mockedMetaData).getColumnName(2);
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    when(mockedResultSet.findColumn(CATALOG_RESULT_COLUMN.getResultSetColumnName()))
        .thenThrow(DatabricksSQLException.class);

    DatabricksResultSet actualResult = metadataClient.listSchemas(session, "test_catalog", null);

    assertEquals(StatementState.SUCCEEDED, actualResult.getStatementStatus().getState());
    // Verify getCurrentCatalog was NEVER called when support is enabled
    verify(session, never()).getCurrentCatalog();
  }

  // ==================== listProcedures tests ====================

  private static Stream<Arguments> listProceduresTestParams() {
    return Stream.of(
        Arguments.of(
            "SELECT routine_catalog, routine_schema, routine_name, comment, specific_name"
                + " FROM `catalog1`.information_schema.routines"
                + " WHERE routine_type = 'PROCEDURE'"
                + " AND routine_schema LIKE ?"
                + " AND routine_name LIKE ?"
                + " ORDER BY routine_catalog, routine_schema, routine_name",
            TEST_CATALOG,
            TEST_SCHEMA,
            TEST_PROCEDURE_PATTERN,
            "test for get procedures with catalog, schema and name pattern"),
        Arguments.of(
            "SELECT routine_catalog, routine_schema, routine_name, comment, specific_name"
                + " FROM `catalog1`.information_schema.routines"
                + " WHERE routine_type = 'PROCEDURE'"
                + " AND routine_name LIKE ?"
                + " ORDER BY routine_catalog, routine_schema, routine_name",
            TEST_CATALOG,
            null,
            TEST_PROCEDURE_PATTERN,
            "test for get procedures without schema"),
        Arguments.of(
            "SELECT routine_catalog, routine_schema, routine_name, comment, specific_name"
                + " FROM `catalog1`.information_schema.routines"
                + " WHERE routine_type = 'PROCEDURE'"
                + " AND routine_schema LIKE ?"
                + " ORDER BY routine_catalog, routine_schema, routine_name",
            TEST_CATALOG,
            TEST_SCHEMA,
            null,
            "test for get procedures without name pattern"),
        Arguments.of(
            "SELECT routine_catalog, routine_schema, routine_name, comment, specific_name"
                + " FROM system.information_schema.routines"
                + " WHERE routine_type = 'PROCEDURE'"
                + " ORDER BY routine_catalog, routine_schema, routine_name",
            null,
            null,
            null,
            "test for get procedures with null catalog"));
  }

  @ParameterizedTest
  @MethodSource("listProceduresTestParams")
  void testListProcedures(
      String sql, String catalog, String schema, String procedurePattern, String description)
      throws SQLException {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(sql),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_PROCEDURES)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject("routine_catalog")).thenReturn("main");
    when(mockedResultSet.getObject("routine_schema")).thenReturn("default");
    when(mockedResultSet.getObject("routine_name")).thenReturn("test_proc");
    when(mockedResultSet.getObject("comment")).thenReturn(null);
    when(mockedResultSet.getObject("specific_name")).thenReturn("test_proc");
    doReturn(5).when(mockedMetaData).getColumnCount();
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    DatabricksResultSet actualResult =
        metadataClient.listProcedures(session, catalog, schema, procedurePattern);
    assertEquals(
        StatementState.SUCCEEDED, actualResult.getStatementStatus().getState(), description);
    assertEquals(GET_PROCEDURES_STATEMENT_ID, actualResult.getStatementId(), description);
    assertEquals(
        1, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), description);
  }

  // ==================== listProcedureColumns tests ====================

  private static Stream<Arguments> listProcedureColumnsTestParams() {
    return Stream.of(
        Arguments.of(
            "SELECT p.specific_catalog, p.specific_schema, p.specific_name,"
                + " p.parameter_name, p.parameter_mode, p.is_result,"
                + " p.data_type,"
                + " p.numeric_precision, p.numeric_precision_radix, p.numeric_scale,"
                + " p.character_maximum_length, p.character_octet_length,"
                + " p.ordinal_position, p.parameter_default, p.comment"
                + " FROM `catalog1`.information_schema.parameters p"
                + " JOIN `catalog1`.information_schema.routines r"
                + " ON p.specific_catalog = r.specific_catalog"
                + " AND p.specific_schema = r.specific_schema"
                + " AND p.specific_name = r.specific_name"
                + " WHERE r.routine_type = 'PROCEDURE'"
                + " AND p.specific_schema LIKE ?"
                + " AND p.specific_name LIKE ?"
                + " AND p.parameter_name LIKE ?"
                + " ORDER BY p.specific_catalog, p.specific_schema, p.specific_name, p.ordinal_position",
            TEST_CATALOG,
            TEST_SCHEMA,
            TEST_PROCEDURE_PATTERN,
            TEST_COLUMN_PATTERN,
            "test for get procedure columns with all filters"),
        Arguments.of(
            "SELECT p.specific_catalog, p.specific_schema, p.specific_name,"
                + " p.parameter_name, p.parameter_mode, p.is_result,"
                + " p.data_type,"
                + " p.numeric_precision, p.numeric_precision_radix, p.numeric_scale,"
                + " p.character_maximum_length, p.character_octet_length,"
                + " p.ordinal_position, p.parameter_default, p.comment"
                + " FROM `catalog1`.information_schema.parameters p"
                + " JOIN `catalog1`.information_schema.routines r"
                + " ON p.specific_catalog = r.specific_catalog"
                + " AND p.specific_schema = r.specific_schema"
                + " AND p.specific_name = r.specific_name"
                + " WHERE r.routine_type = 'PROCEDURE'"
                + " AND p.specific_name LIKE ?"
                + " ORDER BY p.specific_catalog, p.specific_schema, p.specific_name, p.ordinal_position",
            TEST_CATALOG,
            null,
            TEST_PROCEDURE_PATTERN,
            null,
            "test for get procedure columns without schema and column pattern"),
        Arguments.of(
            "SELECT p.specific_catalog, p.specific_schema, p.specific_name,"
                + " p.parameter_name, p.parameter_mode, p.is_result,"
                + " p.data_type,"
                + " p.numeric_precision, p.numeric_precision_radix, p.numeric_scale,"
                + " p.character_maximum_length, p.character_octet_length,"
                + " p.ordinal_position, p.parameter_default, p.comment"
                + " FROM system.information_schema.parameters p"
                + " JOIN system.information_schema.routines r"
                + " ON p.specific_catalog = r.specific_catalog"
                + " AND p.specific_schema = r.specific_schema"
                + " AND p.specific_name = r.specific_name"
                + " WHERE r.routine_type = 'PROCEDURE'"
                + " ORDER BY p.specific_catalog, p.specific_schema, p.specific_name, p.ordinal_position",
            null,
            null,
            null,
            null,
            "test for get procedure columns with null catalog and no filters"));
  }

  @ParameterizedTest
  @MethodSource("listProcedureColumnsTestParams")
  void testListProcedureColumns(
      String sql,
      String catalog,
      String schema,
      String procedurePattern,
      String columnPattern,
      String description)
      throws SQLException {
    when(session.getComputeResource()).thenReturn(WAREHOUSE_COMPUTE);
    DatabricksMetadataQueryClient metadataClient = new DatabricksMetadataQueryClient(mockClient);
    when(mockClient.executeStatement(
            eq(sql),
            eq(WAREHOUSE_COMPUTE),
            any(),
            eq(StatementType.METADATA),
            eq(session),
            any(),
            eq(MetadataOperationType.GET_PROCEDURE_COLUMNS)))
        .thenReturn(mockedResultSet);
    when(mockedResultSet.next()).thenReturn(true, false);
    when(mockedResultSet.getObject("specific_catalog")).thenReturn("main");
    when(mockedResultSet.getObject("specific_schema")).thenReturn("default");
    when(mockedResultSet.getObject("specific_name")).thenReturn("test_proc");
    when(mockedResultSet.getObject("parameter_name")).thenReturn("x");
    when(mockedResultSet.getObject("parameter_mode")).thenReturn("IN");
    when(mockedResultSet.getObject("is_result")).thenReturn("NO");
    when(mockedResultSet.getObject("data_type")).thenReturn("INT");
    when(mockedResultSet.getObject("numeric_precision")).thenReturn(null);
    when(mockedResultSet.getObject("numeric_precision_radix")).thenReturn(2);
    when(mockedResultSet.getObject("numeric_scale")).thenReturn(null);
    when(mockedResultSet.getObject("character_maximum_length")).thenReturn(null);
    when(mockedResultSet.getObject("character_octet_length")).thenReturn(null);
    when(mockedResultSet.getObject("ordinal_position")).thenReturn(0);
    when(mockedResultSet.getObject("parameter_default")).thenReturn(null);
    when(mockedResultSet.getObject("comment")).thenReturn(null);
    doReturn(15).when(mockedMetaData).getColumnCount();
    when(mockedResultSet.getMetaData()).thenReturn(mockedMetaData);
    DatabricksResultSet actualResult =
        metadataClient.listProcedureColumns(
            session, catalog, schema, procedurePattern, columnPattern);
    assertEquals(
        StatementState.SUCCEEDED, actualResult.getStatementStatus().getState(), description);
    assertEquals(GET_PROCEDURE_COLUMNS_STATEMENT_ID, actualResult.getStatementId(), description);
    assertEquals(
        1, ((DatabricksResultSetMetaData) actualResult.getMetaData()).getTotalRows(), description);
  }
}
