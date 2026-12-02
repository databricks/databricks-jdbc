package com.databricks.jdbc.dbclient.impl.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy.RetryClass;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SqlRequestTypeTest {

  @Test
  void everyRequestTypeHasTheSpecifiedRetryClass() {
    Map<SqlRequestType, RetryClass> expected = new EnumMap<>(SqlRequestType.class);
    // SEA
    expected.put(SqlRequestType.CREATE_SESSION, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.CLOSE_SESSION, RetryClass.CLEANUP);
    expected.put(SqlRequestType.EXECUTE_STATEMENT, RetryClass.NON_IDEMPOTENT);
    expected.put(SqlRequestType.EXECUTE_METADATA_QUERY, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_STATEMENT_STATUS, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.CANCEL_STATEMENT, RetryClass.CLEANUP);
    expected.put(SqlRequestType.CLOSE_STATEMENT, RetryClass.CLEANUP);
    expected.put(SqlRequestType.GET_RESULT_CHUNKS, RetryClass.IDEMPOTENT);
    // Thrift
    expected.put(SqlRequestType.OPEN_SESSION, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_OPERATION_STATUS, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.FETCH_RESULTS, RetryClass.NON_IDEMPOTENT);
    expected.put(SqlRequestType.GET_RESULT_SET_METADATA, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.CANCEL_OPERATION, RetryClass.CLEANUP);
    expected.put(SqlRequestType.CLOSE_OPERATION, RetryClass.CLEANUP);
    expected.put(SqlRequestType.GET_CATALOGS, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_SCHEMAS, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_TABLES, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_COLUMNS, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_FUNCTIONS, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_PRIMARY_KEYS, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_CROSS_REFERENCE, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_TYPE_INFO, RetryClass.IDEMPOTENT);
    expected.put(SqlRequestType.GET_TABLE_TYPES, RetryClass.IDEMPOTENT);

    assertEquals(SqlRequestType.values().length, expected.size(), "every type is classified");
    expected.forEach(
        (type, retryClass) -> {
          assertEquals(retryClass, type.retryClass(), "" + type);
          assertEquals(retryClass != RetryClass.NON_IDEMPOTENT, type.isIdempotent(), "" + type);
        });
  }

  @Test
  void everyTcliServiceCallMapsToItsType() {
    Map<String, SqlRequestType> expected = new LinkedHashMap<>();
    expected.put("OpenSession", SqlRequestType.OPEN_SESSION);
    expected.put("CloseSession", SqlRequestType.CLOSE_SESSION);
    expected.put("ExecuteStatement", SqlRequestType.EXECUTE_STATEMENT);
    expected.put("GetOperationStatus", SqlRequestType.GET_OPERATION_STATUS);
    expected.put("FetchResults", SqlRequestType.FETCH_RESULTS);
    expected.put("GetResultSetMetadata", SqlRequestType.GET_RESULT_SET_METADATA);
    expected.put("CancelOperation", SqlRequestType.CANCEL_OPERATION);
    expected.put("CloseOperation", SqlRequestType.CLOSE_OPERATION);
    expected.put("GetCatalogs", SqlRequestType.GET_CATALOGS);
    expected.put("GetSchemas", SqlRequestType.GET_SCHEMAS);
    expected.put("GetTables", SqlRequestType.GET_TABLES);
    expected.put("GetColumns", SqlRequestType.GET_COLUMNS);
    expected.put("GetFunctions", SqlRequestType.GET_FUNCTIONS);
    expected.put("GetPrimaryKeys", SqlRequestType.GET_PRIMARY_KEYS);
    expected.put("GetCrossReference", SqlRequestType.GET_CROSS_REFERENCE);
    expected.put("GetTypeInfo", SqlRequestType.GET_TYPE_INFO);
    expected.put("GetTableTypes", SqlRequestType.GET_TABLE_TYPES);

    expected.forEach(
        (method, type) -> assertEquals(type, SqlRequestType.fromThriftMethod(method), method));
  }

  @Test
  void callsOutsideThePolicyAreUnclassified() {
    assertNull(SqlRequestType.fromThriftMethod("GetInfo"));
    assertNull(SqlRequestType.fromThriftMethod("GetDelegationToken"));
    assertNull(SqlRequestType.fromThriftMethod("opensession"));
    assertNull(SqlRequestType.fromThriftMethod(""));
    assertNull(SqlRequestType.fromThriftMethod(null));
  }
}
