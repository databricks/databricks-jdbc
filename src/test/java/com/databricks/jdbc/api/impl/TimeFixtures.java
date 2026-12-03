package com.databricks.jdbc.api.impl;

import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.converters.ArrowToJavaObjectConverter;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.model.core.*;
import com.databricks.jdbc.model.core.Format;
import com.databricks.sdk.service.sql.StatementState;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeStampMicroTZVector;

/** Result sets and readers shared by the TIME test suites. */
final class TimeFixtures {
  private TimeFixtures() {}

  /** A column whose type name is derived from {@code type}, as the SEA manifest reports it. */
  static ColumnInfo column(String name, String type) {
    ColumnInfo column =
        new ColumnInfo()
            .setName(name)
            .setTypeText(type)
            .setTypeName(DatabricksTypeUtil.getColumnInfoType(type));
    if (type.startsWith("ARRAY")) column.setTypeName(ColumnInfoTypeName.ARRAY);
    if (type.startsWith("MAP")) column.setTypeName(ColumnInfoTypeName.MAP);
    if (type.startsWith("STRUCT")) column.setTypeName(ColumnInfoTypeName.STRUCT);
    return column;
  }

  /** A one-row SEA {@code JSON_ARRAY} result with one column named {@code clock}. */
  static DatabricksResultSet inlineResult(
      String type, String value, boolean strict, boolean complex) throws Exception {
    return inlineResult(
        Collections.singletonList(column("clock", type)),
        Collections.singletonList(value),
        strict,
        complex);
  }

  /** A one-row SEA {@code JSON_ARRAY} result with the given columns and text values. */
  static DatabricksResultSet inlineResult(
      List<ColumnInfo> columns, List<String> values, boolean strict, boolean complex)
      throws Exception {
    IDatabricksSession session = mock(IDatabricksSession.class);
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(session.getConnectionContext()).thenReturn(context);
    when(context.isStrictGetObjectConversionEnabled()).thenReturn(strict);
    when(context.isComplexDatatypeSupportEnabled()).thenReturn(complex);
    ResultManifest manifest =
        new ResultManifest()
            .setFormat(Format.JSON_ARRAY)
            .setTotalChunkCount(1L)
            .setTotalRowCount(1L)
            .setSchema(
                new ResultSchema().setColumnCount((long) columns.size()).setColumns(columns));
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        new StatementId("time-inline"),
        new ResultData().setChunkIndex(0L).setDataArray(Collections.singletonList(values)),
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

  /**
   * A one-row TIMESTAMP result whose value is decoded from an Arrow vector in {@code sessionZone},
   * as Thrift and SEA send it. {@code clock} is the value as that session renders it.
   */
  static DatabricksResultSet arrowTimestampResult(String sessionZone, String clock)
      throws Exception {
    Object value = null;
    if (clock != null) {
      try (RootAllocator allocator = new RootAllocator();
          TimeStampMicroTZVector vector =
              new TimeStampMicroTZVector("clock", allocator, sessionZone)) {
        Instant instant =
            LocalDateTime.parse(clock.replace(' ', 'T')).atZone(ZoneId.of(sessionZone)).toInstant();
        vector.allocateNew(1);
        vector.setSafe(0, ChronoUnit.MICROS.between(Instant.EPOCH, instant));
        vector.setValueCount(1);
        value =
            ArrowToJavaObjectConverter.convert(
                vector, 0, ColumnInfoTypeName.TIMESTAMP, "TIMESTAMP", new ColumnInfo());
      }
    }
    IExecutionResult execution = mock(IExecutionResult.class, CALLS_REAL_METHODS);
    doReturn(true, false).when(execution).next();
    doReturn(value).when(execution).getObject(0);
    return executionResult(column("clock", "TIMESTAMP"), execution, false);
  }

  static String read(InputStream input) throws Exception {
    return input == null ? null : read(new InputStreamReader(input, StandardCharsets.UTF_8));
  }

  static String read(Reader reader) throws Exception {
    if (reader == null) {
      return null;
    }
    try (Reader input = reader) {
      StringBuilder text = new StringBuilder();
      char[] buffer = new char[64];
      int count;
      while ((count = input.read(buffer)) != -1) {
        text.append(buffer, 0, count);
      }
      return text.toString();
    }
  }
}
