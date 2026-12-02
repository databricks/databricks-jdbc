package com.databricks.jdbc.api.impl;

import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.model.core.*;
import com.databricks.jdbc.model.core.Format;
import com.databricks.sdk.service.sql.StatementState;
import java.util.Collections;

/** Result sets shared by the TIME test suites. */
final class TimeFixtures {
  private TimeFixtures() {}

  /** A one-row SEA {@code JSON_ARRAY} result with one column named {@code clock}. */
  static DatabricksResultSet inlineResult(
      String type, String value, boolean strict, boolean complex) throws Exception {
    IDatabricksSession session = mock(IDatabricksSession.class);
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(session.getConnectionContext()).thenReturn(context);
    when(context.isStrictGetObjectConversionEnabled()).thenReturn(strict);
    when(context.isComplexDatatypeSupportEnabled()).thenReturn(complex);
    ColumnInfo column =
        new ColumnInfo()
            .setName("clock")
            .setTypeText(type)
            .setTypeName(DatabricksTypeUtil.getColumnInfoType(type));
    if (type.startsWith("ARRAY")) column.setTypeName(ColumnInfoTypeName.ARRAY);
    if (type.startsWith("MAP")) column.setTypeName(ColumnInfoTypeName.MAP);
    ResultManifest manifest =
        new ResultManifest()
            .setFormat(Format.JSON_ARRAY)
            .setTotalChunkCount(1L)
            .setTotalRowCount(1L)
            .setSchema(
                new ResultSchema()
                    .setColumnCount(1L)
                    .setColumns(Collections.singletonList(column)));
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        new StatementId("time-inline"),
        new ResultData()
            .setChunkIndex(0L)
            .setDataArray(Collections.singletonList(Collections.singletonList(value))),
        manifest,
        StatementType.QUERY,
        session,
        null);
  }

  /** A result set that reads one column from {@code execution}. */
  static DatabricksResultSet executionResult(
      ColumnInfo column, IExecutionResult execution, boolean complex) throws Exception {
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(context.isComplexDatatypeSupportEnabled()).thenReturn(complex);
    DatabricksResultSetMetaData metadata =
        new DatabricksResultSetMetaData(
            new StatementId("time-execution"),
            new ResultManifest()
                .setSchema(
                    new ResultSchema()
                        .setColumnCount(1L)
                        .setColumns(Collections.singletonList(column))),
            false,
            context);
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        new StatementId("time-execution"),
        StatementType.QUERY,
        null,
        execution,
        metadata,
        complex);
  }
}
