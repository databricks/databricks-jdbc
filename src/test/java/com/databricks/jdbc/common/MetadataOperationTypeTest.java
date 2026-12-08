package com.databricks.jdbc.common;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests for {@link MetadataOperationType} enum. */
public class MetadataOperationTypeTest {

  @Test
  void testAllEnumValuesExist() {
    assertEquals(9, MetadataOperationType.values().length);
  }

  @ParameterizedTest
  @CsvSource({
    "GET_CATALOGS, GetCatalogs, true, true",
    "GET_SCHEMAS, GetSchemas, true, true",
    "GET_TABLES, GetTables, true, true",
    "GET_COLUMNS, GetColumns, true, true",
    "GET_FUNCTIONS, GetFunctions, true, true",
    "GET_PRIMARY_KEYS, GetPrimaryKeys, true, true",
    "GET_CROSS_REFERENCE, GetCrossReference, true, true",
    "GET_PROCEDURES, GetProcedures, false, false",
    "GET_PROCEDURE_COLUMNS, GetProcedureColumns, false, false"
  })
  void testHeaderAndThriftNativeSupport(
      String enumName,
      String expectedHeaderValue,
      boolean thriftNativeSupported,
      boolean apcNativeMetadata) {
    MetadataOperationType operationType = MetadataOperationType.valueOf(enumName);
    assertEquals(expectedHeaderValue, operationType.getHeaderValue());
    assertEquals(thriftNativeSupported, operationType.isThriftNativeSupported());
    assertEquals(apcNativeMetadata, operationType.isApcNativeMetadata());
  }
}
