package com.databricks.jdbc.dbclient.impl.retry;

import com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy.RetryClass;
import java.util.HashMap;
import java.util.Map;

/**
 * SQL API requests that share {@link SqlRetryPolicy} on both backends. The retry class of each type
 * selects its retry strategy and limits.
 */
public enum SqlRequestType {
  // Both backends
  CLOSE_SESSION(RetryClass.CLEANUP, "CloseSession"),
  EXECUTE_STATEMENT(RetryClass.NON_IDEMPOTENT, "ExecuteStatement"),

  // SEA
  CREATE_SESSION(RetryClass.IDEMPOTENT, null),
  EXECUTE_METADATA_QUERY(RetryClass.IDEMPOTENT, null),
  GET_STATEMENT_STATUS(RetryClass.IDEMPOTENT, null),
  CANCEL_STATEMENT(RetryClass.CLEANUP, null),
  CLOSE_STATEMENT(RetryClass.CLEANUP, null),
  GET_RESULT_CHUNKS(RetryClass.IDEMPOTENT, null),

  // Thrift
  OPEN_SESSION(RetryClass.IDEMPOTENT, "OpenSession"),
  GET_OPERATION_STATUS(RetryClass.IDEMPOTENT, "GetOperationStatus"),
  // FETCH_NEXT moves the server cursor, so a retried fetch whose response was lost skips rows.
  FETCH_RESULTS(RetryClass.NON_IDEMPOTENT, "FetchResults"),
  GET_RESULT_SET_METADATA(RetryClass.IDEMPOTENT, "GetResultSetMetadata"),
  CANCEL_OPERATION(RetryClass.CLEANUP, "CancelOperation"),
  CLOSE_OPERATION(RetryClass.CLEANUP, "CloseOperation"),
  GET_CATALOGS(RetryClass.IDEMPOTENT, "GetCatalogs"),
  GET_SCHEMAS(RetryClass.IDEMPOTENT, "GetSchemas"),
  GET_TABLES(RetryClass.IDEMPOTENT, "GetTables"),
  GET_COLUMNS(RetryClass.IDEMPOTENT, "GetColumns"),
  GET_FUNCTIONS(RetryClass.IDEMPOTENT, "GetFunctions"),
  GET_PRIMARY_KEYS(RetryClass.IDEMPOTENT, "GetPrimaryKeys"),
  GET_CROSS_REFERENCE(RetryClass.IDEMPOTENT, "GetCrossReference"),
  GET_TYPE_INFO(RetryClass.IDEMPOTENT, "GetTypeInfo"),
  GET_TABLE_TYPES(RetryClass.IDEMPOTENT, "GetTableTypes");

  private static final Map<String, SqlRequestType> BY_THRIFT_METHOD = new HashMap<>();

  static {
    for (SqlRequestType type : values()) {
      if (type.thriftMethod != null) {
        BY_THRIFT_METHOD.put(type.thriftMethod, type);
      }
    }
  }

  private final RetryClass retryClass;
  private final String thriftMethod;

  SqlRequestType(RetryClass retryClass, String thriftMethod) {
    this.retryClass = retryClass;
    this.thriftMethod = thriftMethod;
  }

  public RetryClass retryClass() {
    return retryClass;
  }

  public boolean isIdempotent() {
    return retryClass != RetryClass.NON_IDEMPOTENT;
  }

  /** Returns the type of a TCLIService call, or null for a method outside the policy. */
  public static SqlRequestType fromThriftMethod(String method) {
    return method == null ? null : BY_THRIFT_METHOD.get(method);
  }
}
