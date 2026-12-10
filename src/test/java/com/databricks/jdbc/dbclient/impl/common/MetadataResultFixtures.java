package com.databricks.jdbc.dbclient.impl.common;

import com.databricks.jdbc.api.impl.DatabricksResultSet;
import com.databricks.jdbc.common.Nullable;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.sdk.service.sql.StatementState;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** One-row metadata source results with the columns and values the server sends. */
public final class MetadataResultFixtures {
  private MetadataResultFixtures() {}

  /** A SHOW COLUMNS row, SEA's getColumns source; the server sends no size or scale for TIME. */
  public static DatabricksResultSet showColumns(String columnType) {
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
            "c",
            "peco",
            "default",
            "t",
            columnType,
            null,
            null,
            null,
            "true",
            null,
            1,
            null,
            null,
            null));
  }

  /**
   * An information_schema.parameters row, the getProcedureColumns source on both backends. The
   * server reports a TIME(p) parameter as data_type TIME with no precision or scale.
   */
  public static DatabricksResultSet procedureParameter(String dataType) {
    return inlineResult(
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
            "peco", "default", "p", "t", "IN", "NO", dataType, null, null, null, null, null, 0,
            null, null));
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
}
