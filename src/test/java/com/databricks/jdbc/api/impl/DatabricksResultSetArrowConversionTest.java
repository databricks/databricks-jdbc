package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.impl.converters.ConverterHelper;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.sdk.service.sql.StatementState;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.function.Consumer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

/** Pins getter results for Arrow-backed SEA result sets, including nulls. */
@ExtendWith(MockitoExtension.class)
class DatabricksResultSetArrowConversionTest {
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;"
          + "AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;";
  private static final String TIME_ZONE = "Etc/UTC";
  private static final long TS_MICROS = 1_700_000_000_123_456L;

  @Mock IDatabricksSession session;

  @Test
  void testTypedGettersReuseConvertersAcrossRows() throws Exception {
    when(session.getConnectionContext())
        .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, new Properties()));

    try (MockedStatic<ConverterHelper> converters =
            mockStatic(ConverterHelper.class, CALLS_REAL_METHODS);
        DatabricksResultSet rs = newResultSet()) {
      converters.verify(() -> ConverterHelper.getConverterForColumnType(anyInt(), any()), times(8));
      converters.clearInvocations();

      int rows = 0;
      while (rs.next()) {
        rs.getBoolean(1);
        rs.getString(1);
        rs.getInt(2);
        rs.getLong(3);
        rs.getDouble(4);
        rs.getFloat(5);
        rs.getString(6);
        rs.getTimestamp(7);
        rs.getBigDecimal(8);
        rows++;
      }
      assertEquals(3, rows);
      converters.verify(() -> ConverterHelper.getConverterForColumnType(anyInt(), any()), never());
    }
  }

  @Test
  void testPrimitiveAndCommonTypesThroughArrowStream() throws Exception {
    when(session.getConnectionContext())
        .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, new Properties()));

    try (DatabricksResultSet rs = newResultSet()) {
      // Row 1: values
      assertTrue(rs.next());
      assertTrue(rs.getBoolean(1));
      assertFalse(rs.wasNull());
      assertEquals(Boolean.TRUE, rs.getObject(1));
      assertEquals(1, rs.getInt(1));
      assertEquals("true", rs.getString(1));

      assertEquals(7, rs.getInt(2));
      assertEquals(Integer.valueOf(7), rs.getObject(2));
      assertEquals(7L, rs.getLong(2));
      assertEquals(7.0, rs.getDouble(2));
      assertEquals("7", rs.getString(2));

      assertEquals(1_234_567_890_123L, rs.getLong(3));
      assertEquals(Long.valueOf(1_234_567_890_123L), rs.getObject(3));
      assertEquals("1234567890123", rs.getString(3));

      assertEquals(1.5, rs.getDouble(4));
      assertEquals(Double.valueOf(1.5), rs.getObject(4));
      assertEquals(1.5f, rs.getFloat(4));
      assertEquals(1, rs.getInt(4));
      assertEquals("1.5", rs.getString(4));

      assertEquals(2.25f, rs.getFloat(5));
      assertEquals(Float.valueOf(2.25f), rs.getObject(5));
      assertEquals(2.25, rs.getDouble(5));
      assertEquals("2.25", rs.getString(5));

      assertEquals("héllo", rs.getString(6));
      assertEquals("héllo", rs.getObject(6));

      Timestamp expectedTs =
          Timestamp.valueOf(
              LocalDateTime.ofInstant(
                  Instant.ofEpochSecond(TS_MICROS / 1_000_000, (TS_MICROS % 1_000_000) * 1_000),
                  ZoneId.of(TIME_ZONE)));
      assertEquals(expectedTs, rs.getTimestamp(7));
      assertEquals(expectedTs, rs.getObject(7));
      assertFalse(rs.wasNull());

      assertEquals(new BigDecimal("12345.67"), rs.getBigDecimal(8));
      assertEquals(new BigDecimal("12345.67"), rs.getObject(8));
      assertEquals(new BigDecimal("12345.7"), rs.getBigDecimal(8, 1));
      assertEquals(12345.67, rs.getDouble(8));
      assertEquals("12345.67", rs.getString(8));

      // Row 2: nulls in every column
      assertTrue(rs.next());
      assertFalse(rs.getBoolean(1));
      assertTrue(rs.wasNull());
      assertEquals(0, rs.getInt(2));
      assertTrue(rs.wasNull());
      assertEquals(0L, rs.getLong(3));
      assertTrue(rs.wasNull());
      assertEquals(0.0, rs.getDouble(4));
      assertTrue(rs.wasNull());
      assertEquals(0.0f, rs.getFloat(5));
      assertTrue(rs.wasNull());
      assertNull(rs.getString(6));
      assertTrue(rs.wasNull());
      assertNull(rs.getTimestamp(7));
      assertTrue(rs.wasNull());
      assertNull(rs.getBigDecimal(8));
      assertTrue(rs.wasNull());
      for (int col = 1; col <= 8; col++) {
        assertNull(rs.getObject(col), "column " + col);
        assertTrue(rs.wasNull());
      }

      // Row 3: negative and boundary values
      assertTrue(rs.next());
      assertFalse(rs.getBoolean(1));
      assertFalse(rs.wasNull());
      assertEquals(Integer.MIN_VALUE, rs.getInt(2));
      assertEquals(Long.MAX_VALUE, rs.getLong(3));
      assertEquals(-0.0, rs.getDouble(4));
      assertEquals(-0.5f, rs.getFloat(5));
      assertEquals("", rs.getString(6));
      assertFalse(rs.wasNull());
      assertEquals(Timestamp.valueOf(LocalDateTime.of(1970, 1, 1, 0, 0)), rs.getTimestamp(7));
      assertEquals(new BigDecimal("-0.01"), rs.getBigDecimal(8));

      assertFalse(rs.next());
    }
  }

  @Test
  void testMultiByteStringWideDecimalAndDateThroughArrowStream() throws Exception {
    when(session.getConnectionContext())
        .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, new Properties()));
    String text = "日本語 😀 ünïcödé";
    // 38 digits, so the unscaled value does not fit in 64 bits
    BigDecimal wide = new BigDecimal("12345678901234567890123456789012.345678");
    List<ColumnInfo> columns =
        List.of(
            column(0, ColumnInfoTypeName.STRING, "STRING"),
            column(1, ColumnInfoTypeName.DECIMAL, "DECIMAL(38,6)")
                .setTypePrecision(38L)
                .setTypeScale(6L),
            column(2, ColumnInfoTypeName.DATE, "DATE"));
    List<Field> fields =
        List.of(
            field("c0", ArrowType.Utf8.INSTANCE, "STRING"),
            field("c1", new ArrowType.Decimal(38, 6, 128), "DECIMAL(38,6)"),
            field("c2", new ArrowType.Date(DateUnit.DAY), "DATE"));
    byte[] attachment =
        arrowBytes(
            fields,
            2,
            root -> {
              VarCharVector strings = (VarCharVector) root.getVector(0);
              DecimalVector decimals = (DecimalVector) root.getVector(1);
              DateDayVector dates = (DateDayVector) root.getVector(2);
              strings.setSafe(0, text.getBytes(StandardCharsets.UTF_8));
              decimals.setSafe(0, wide);
              dates.setSafe(0, (int) LocalDate.of(2024, 2, 29).toEpochDay());
              strings.setSafe(1, "ß".getBytes(StandardCharsets.UTF_8));
              decimals.setSafe(1, wide.negate());
              dates.setSafe(1, (int) LocalDate.of(1500, 3, 1).toEpochDay());
            });

    try (DatabricksResultSet rs = newResultSet(columns, attachment, 2)) {
      assertTrue(rs.next());
      assertEquals(text, rs.getObject(1));
      assertEquals(text, rs.getString(1));
      assertEquals(wide, rs.getObject(2));
      assertEquals(wide, rs.getBigDecimal(2));
      assertEquals("12345678901234567890123456789012.345678", rs.getString(2));
      assertEquals(Date.valueOf("2024-02-29"), rs.getObject(3));
      assertEquals(Date.valueOf("2024-02-29"), rs.getDate(3));
      assertEquals("2024-02-29", rs.getString(3));
      // java.sql.Date is mutable, so every call returns a new instance.
      assertNotSame(rs.getObject(3), rs.getObject(3));

      assertTrue(rs.next());
      assertEquals("ß", rs.getObject(1));
      assertEquals(wide.negate(), rs.getObject(2));
      assertEquals(Date.valueOf("1500-03-01"), rs.getObject(3));
      assertEquals(Date.valueOf("1500-03-01"), rs.getDate(3));
      assertFalse(rs.next());
    }
  }

  private DatabricksResultSet newResultSet() throws Exception {
    List<ColumnInfo> columns = new ArrayList<>();
    columns.add(column(0, ColumnInfoTypeName.BOOLEAN, "BOOLEAN"));
    columns.add(column(1, ColumnInfoTypeName.INT, "INT"));
    columns.add(column(2, ColumnInfoTypeName.LONG, "BIGINT"));
    columns.add(column(3, ColumnInfoTypeName.DOUBLE, "DOUBLE"));
    columns.add(column(4, ColumnInfoTypeName.FLOAT, "FLOAT"));
    columns.add(column(5, ColumnInfoTypeName.STRING, "STRING"));
    columns.add(column(6, ColumnInfoTypeName.TIMESTAMP, "TIMESTAMP"));
    columns.add(
        column(7, ColumnInfoTypeName.DECIMAL, "DECIMAL(18,2)")
            .setTypePrecision(18L)
            .setTypeScale(2L));
    return newResultSet(columns, arrowBytes(), 3);
  }

  private DatabricksResultSet newResultSet(List<ColumnInfo> columns, byte[] attachment, long rows)
      throws Exception {
    ResultManifest manifest =
        new ResultManifest()
            .setFormat(Format.ARROW_STREAM)
            .setSchema(new ResultSchema().setColumnCount((long) columns.size()).setColumns(columns))
            .setTotalRowCount(rows)
            .setTotalChunkCount(1L);
    ResultData data = new ResultData().setRowCount(rows).setRowOffset(0L);
    data.setAttachment(attachment);
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        new StatementId("statement-id"),
        data,
        manifest,
        StatementType.QUERY,
        session,
        null);
  }

  private static ColumnInfo column(long position, ColumnInfoTypeName typeName, String typeText) {
    return new ColumnInfo()
        .setName("c" + position)
        .setPosition(position)
        .setTypeName(typeName)
        .setTypeText(typeText);
  }

  private static Field field(String name, ArrowType type, String sqlName) {
    return new Field(
        name,
        new FieldType(
            true, type, null, Collections.singletonMap("Spark:DataType:SqlName", sqlName)),
        null);
  }

  private static byte[] arrowBytes() throws Exception {
    List<Field> fields = new ArrayList<>();
    fields.add(field("c0", ArrowType.Bool.INSTANCE, "BOOLEAN"));
    fields.add(field("c1", new ArrowType.Int(32, true), "INT"));
    fields.add(field("c2", new ArrowType.Int(64, true), "BIGINT"));
    fields.add(field("c3", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE), "DOUBLE"));
    fields.add(field("c4", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE), "FLOAT"));
    fields.add(field("c5", ArrowType.Utf8.INSTANCE, "STRING"));
    fields.add(field("c6", new ArrowType.Timestamp(TimeUnit.MICROSECOND, TIME_ZONE), "TIMESTAMP"));
    fields.add(field("c7", new ArrowType.Decimal(18, 2, 128), "DECIMAL(18,2)"));
    return arrowBytes(
        fields,
        3,
        root -> {
          BitVector booleans = (BitVector) root.getVector(0);
          IntVector ints = (IntVector) root.getVector(1);
          BigIntVector bigints = (BigIntVector) root.getVector(2);
          Float8Vector doubles = (Float8Vector) root.getVector(3);
          Float4Vector floats = (Float4Vector) root.getVector(4);
          VarCharVector strings = (VarCharVector) root.getVector(5);
          TimeStampMicroTZVector timestamps = (TimeStampMicroTZVector) root.getVector(6);
          DecimalVector decimals = (DecimalVector) root.getVector(7);

          booleans.setSafe(0, 1);
          ints.setSafe(0, 7);
          bigints.setSafe(0, 1_234_567_890_123L);
          doubles.setSafe(0, 1.5);
          floats.setSafe(0, 2.25f);
          strings.setSafe(0, "héllo".getBytes(StandardCharsets.UTF_8));
          timestamps.setSafe(0, TS_MICROS);
          decimals.setSafe(0, new BigDecimal("12345.67"));
          // Row 1 is left null in every vector.
          booleans.setSafe(2, 0);
          ints.setSafe(2, Integer.MIN_VALUE);
          bigints.setSafe(2, Long.MAX_VALUE);
          doubles.setSafe(2, -0.0);
          floats.setSafe(2, -0.5f);
          strings.setSafe(2, new byte[0]);
          timestamps.setSafe(2, 0L);
          decimals.setSafe(2, new BigDecimal("-0.01"));
        });
  }

  /** Writes one record batch of {@code rows} rows, filled by {@code fill}, as an IPC stream. */
  private static byte[] arrowBytes(List<Field> fields, int rows, Consumer<VectorSchemaRoot> fill)
      throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (BufferAllocator allocator = new RootAllocator();
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(fields), allocator);
        ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
      root.allocateNew();
      fill.accept(root);
      root.getFieldVectors().forEach(v -> v.setValueCount(rows));
      root.setRowCount(rows);
      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return out.toByteArray();
  }
}
