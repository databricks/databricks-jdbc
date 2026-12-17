package com.databricks.jdbc.common;

/**
 * Enum representing metadata operation types for SEA metadata logging. These values are sent as
 * HTTP headers to track which metadata operation is being performed.
 */
public enum MetadataOperationType {
  GET_CATALOGS("GetCatalogs", true),
  GET_SCHEMAS("GetSchemas", true),
  GET_TABLES("GetTables", true),
  GET_COLUMNS("GetColumns", true),
  GET_FUNCTIONS("GetFunctions", true),
  GET_PRIMARY_KEYS("GetPrimaryKeys", true),
  GET_CROSS_REFERENCE("GetCrossReference", true),
  GET_PROCEDURES("GetProcedures", false),
  GET_PROCEDURE_COLUMNS("GetProcedureColumns", false);

  private final String headerValue;
  private final boolean thriftNativeSupported;

  MetadataOperationType(String headerValue, boolean thriftNativeSupported) {
    this.headerValue = headerValue;
    this.thriftNativeSupported = thriftNativeSupported;
  }

  /** Returns the header value to be sent in the HTTP request. */
  public String getHeaderValue() {
    return headerValue;
  }

  /**
   * Returns whether this operation runs as native Thrift metadata. On warehouses this controls the
   * thrift-native metadata header; on all-purpose clusters native operations request {@code
   * ARROW_STREAM} and all others request {@code ARROW_BATCH}.
   */
  public boolean isThriftNativeSupported() {
    return thriftNativeSupported;
  }
}
