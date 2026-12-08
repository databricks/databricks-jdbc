package com.databricks.jdbc.common;

/**
 * Enum representing metadata operation types for SEA metadata logging. These values are sent as
 * HTTP headers to track which metadata operation is being performed.
 */
public enum MetadataOperationType {
  GET_CATALOGS("GetCatalogs", true, true),
  GET_SCHEMAS("GetSchemas", true, true),
  GET_TABLES("GetTables", true, true),
  GET_COLUMNS("GetColumns", true, true),
  GET_FUNCTIONS("GetFunctions", true, true),
  GET_PRIMARY_KEYS("GetPrimaryKeys", true, true),
  GET_CROSS_REFERENCE("GetCrossReference", true, true),
  GET_PROCEDURES("GetProcedures", false, false),
  GET_PROCEDURE_COLUMNS("GetProcedureColumns", false, false);

  private final String headerValue;
  private final boolean thriftNativeSupported;
  private final boolean apcNativeMetadata;

  MetadataOperationType(
      String headerValue, boolean thriftNativeSupported, boolean apcNativeMetadata) {
    this.headerValue = headerValue;
    this.thriftNativeSupported = thriftNativeSupported;
    this.apcNativeMetadata = apcNativeMetadata;
  }

  /** Returns the header value to be sent in the HTTP request. */
  public String getHeaderValue() {
    return headerValue;
  }

  public boolean isThriftNativeSupported() {
    return thriftNativeSupported;
  }

  /**
   * Returns whether this operation runs as native metadata on an all-purpose cluster. The server
   * requires native metadata operations to request {@code ARROW_STREAM} and all other operations to
   * request {@code ARROW_BATCH}; this is independent of {@link #isThriftNativeSupported()}, which
   * only controls the warehouse thrift-native metadata header.
   */
  public boolean isApcNativeMetadata() {
    return apcNativeMetadata;
  }
}
