package com.databricks.jdbc.dbclient.impl.retry;

import java.util.HashMap;
import java.util.Map;

/**
 * SQL API requests that share {@link SqlRetryPolicy} on both backends. The idempotency of each type
 * selects its retry strategy.
 */
public enum SqlRequestType {
  // Both backends
  CLOSE_SESSION(true, "CloseSession"),
  EXECUTE_STATEMENT(false, "ExecuteStatement"),

  // SEA
  CREATE_SESSION(true, null),
  EXECUTE_METADATA_QUERY(true, null),
  GET_STATEMENT_STATUS(true, null),
  CANCEL_STATEMENT(true, null),
  CLOSE_STATEMENT(true, null),
  GET_RESULT_CHUNKS(true, null),

  // Thrift
  OPEN_SESSION(true, "OpenSession"),
  GET_OPERATION_STATUS(true, "GetOperationStatus"),
  // FETCH_NEXT moves the server cursor, so a retried fetch whose response was lost skips rows.
  FETCH_RESULTS(false, "FetchResults"),
  GET_RESULT_SET_METADATA(true, "GetResultSetMetadata"),
  CANCEL_OPERATION(true, "CancelOperation"),
  CLOSE_OPERATION(true, "CloseOperation"),
  GET_CATALOGS(true, "GetCatalogs"),
  GET_SCHEMAS(true, "GetSchemas"),
  GET_TABLES(true, "GetTables"),
  GET_COLUMNS(true, "GetColumns"),
  GET_FUNCTIONS(true, "GetFunctions"),
  GET_PRIMARY_KEYS(true, "GetPrimaryKeys"),
  GET_CROSS_REFERENCE(true, "GetCrossReference"),
  GET_TYPE_INFO(true, "GetTypeInfo"),
  GET_TABLE_TYPES(true, "GetTableTypes");

  private static final Map<String, SqlRequestType> BY_THRIFT_METHOD = new HashMap<>();

  static {
    for (SqlRequestType type : values()) {
      if (type.thriftMethod != null) {
        BY_THRIFT_METHOD.put(type.thriftMethod, type);
      }
    }
  }

  private final boolean idempotent;
  private final String thriftMethod;

  SqlRequestType(boolean idempotent, String thriftMethod) {
    this.idempotent = idempotent;
    this.thriftMethod = thriftMethod;
  }

  public boolean isIdempotent() {
    return idempotent;
  }

  /** Returns the type of a TCLIService call, or null for a method outside the policy. */
  public static SqlRequestType fromThriftMethod(String method) {
    return method == null ? null : BY_THRIFT_METHOD.get(method);
  }
}
