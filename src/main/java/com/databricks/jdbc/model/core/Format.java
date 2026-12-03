package com.databricks.jdbc.model.core;

import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

/** SQL Execution API result formats, including the APC-only native Arrow-batch shape. */
public enum Format {
  ARROW_STREAM,
  ARROW_BATCH,
  COLUMN_BASED_SET,
  CSV,
  JSON_ARRAY,
  UNKNOWN;

  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(Format.class);

  @JsonCreator
  public static Format fromWireValue(String value) {
    if ("6".equals(value)) {
      return COLUMN_BASED_SET;
    }
    if (value != null) {
      for (Format format : values()) {
        if (format.name().equals(value)) {
          return format;
        }
      }
    }
    LOGGER.warn("Unrecognized result format from server: {}", value);
    return UNKNOWN;
  }

  @JsonValue
  public String wireValue() {
    return name();
  }
}
