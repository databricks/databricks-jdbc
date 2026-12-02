package com.databricks.jdbc.api.impl.arrow;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.DatabricksResultSet;
import com.databricks.jdbc.api.impl.DatabricksResultSetMetaData;
import com.databricks.jdbc.api.impl.IExecutionResult;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.sdk.service.sql.BaseChunkInfo;
import com.databricks.sdk.service.sql.StatementState;
import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.Struct;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class NestedDecimalResultSetTest {
  static Stream<Arguments> timeDecimalCases() {
    return Stream.concat(
            decimalCases(),
            Stream.of(false, true)
                .map(complex -> Arguments.of(complex, new BigDecimal("1.20"), 10, 2)))
        .flatMap(
            sample ->
                Stream.of("MAP", "ARRAY_OF_MAP", "MAP_OF_ARRAY", "STRUCT")
                    .map(
                        shape -> {
                          Object[] values = sample.get();
                          return Arguments.of(shape, values[0], values[1], values[2], values[3]);
                        }));
  }

  @ParameterizedTest
  @MethodSource("timeDecimalCases")
  void realArrowTimeAndDecimalKeepExactText(
      String shape, boolean complex, BigDecimal decimal, int precision, int scale)
      throws Exception {
    String decimalType = "DECIMAL(" + precision + "," + scale + ")";
    Field clock =
        new Field("key", FieldType.notNullable(new ArrowType.Time(TimeUnit.NANOSECOND, 64)), null);
    Field amount =
        new Field(
            "element", FieldType.nullable(new ArrowType.Decimal(precision, scale, 128)), null);
    Field amounts =
        new Field(
            "value",
            FieldType.nullable(ArrowType.List.INSTANCE),
            Collections.singletonList(amount));
    Field value =
        shape.equals("MAP_OF_ARRAY") ? amounts : new Field("value", amount.getFieldType(), null);
    Field entries =
        new Field(
            "entries",
            FieldType.notNullable(ArrowType.Struct.INSTANCE),
            Arrays.asList(clock, value));
    Field map =
        new Field(
            "element",
            FieldType.nullable(new ArrowType.Map(false)),
            Collections.singletonList(entries));
    Field root;
    String metadata;
    ColumnInfoTypeName type;
    if (shape.equals("STRUCT")) {
      root =
          new Field(
              "st", FieldType.nullable(ArrowType.Struct.INSTANCE), Arrays.asList(clock, amounts));
      metadata = "STRUCT<key:TIME(6),value:ARRAY<" + decimalType + ">>";
      type = ColumnInfoTypeName.STRUCT;
    } else if (shape.equals("ARRAY_OF_MAP")) {
      root =
          new Field(
              "arr", FieldType.nullable(ArrowType.List.INSTANCE), Collections.singletonList(map));
      metadata = "ARRAY<MAP<TIME(6)," + decimalType + ">>";
      type = ColumnInfoTypeName.ARRAY;
    } else {
      root = map;
      metadata =
          "MAP<TIME(6),"
              + (shape.equals("MAP_OF_ARRAY") ? "ARRAY<" + decimalType + ">" : decimalType)
              + ">";
      type = ColumnInfoTypeName.MAP;
    }
    try (RootAllocator allocator = new RootAllocator();
        org.apache.arrow.vector.FieldVector vector = root.createVector(allocator)) {
      vector.allocateNew();
      MapVector mapVector = null;
      StructVector data;
      if (shape.equals("STRUCT")) {
        data = (StructVector) vector;
      } else {
        if (shape.equals("ARRAY_OF_MAP")) {
          ((ListVector) vector).startNewValue(0);
          mapVector = (MapVector) ((ListVector) vector).getDataVector();
        } else {
          mapVector = (MapVector) vector;
        }
        mapVector.startNewValue(0);
        data = (StructVector) mapVector.getDataVector();
      }
      data.setIndexDefined(0);
      data.getChild("key", TimeNanoVector.class)
          .setSafe(0, java.time.LocalTime.parse("09:15:00.123456").toNanoOfDay());
      boolean arrayValue = shape.equals("MAP_OF_ARRAY") || shape.equals("STRUCT");
      if (arrayValue) {
        ListVector list = data.getChild("value", ListVector.class);
        list.startNewValue(0);
        ((DecimalVector) list.getDataVector()).setSafe(0, decimal);
        list.endValue(0, 1);
      } else {
        data.getChild("value", DecimalVector.class).setSafe(0, decimal);
      }
      if (mapVector != null) {
        mapVector.endValue(0, 1);
      }
      if (shape.equals("ARRAY_OF_MAP")) {
        ((ListVector) vector).endValue(0, 1);
      }
      vector.setValueCount(1);
      String amountText =
          arrayValue ? "[" + decimal.toPlainString() + "]" : decimal.toPlainString();
      String expected = "{\"09:15:00.123456\":" + amountText + "}";
      if (shape.equals("STRUCT")) {
        expected = "{\"key\":\"09:15:00.123456\",\"value\":" + amountText + "}";
      } else if (shape.equals("ARRAY_OF_MAP")) {
        expected =
            complex
                ? "[" + expected + "]"
                : "[[{\"key\":\"09:15:00.123456\",\"value\":" + amountText + "}]]";
      }
      try (ResultSet result = resultSet(vector, metadata, type, complex)) {
        assertEquals(expected, result.getString(1));
        assertEquals(expected, result.getObject(1).toString());
      }
    }
  }

  static Stream<Arguments> decimalCases() {
    return Stream.of(
            new String[] {"12345678901234567890.0123456789", "38", "10"},
            new String[] {"0.0000000000", "20", "10"},
            new String[] {"0.00000012", "10", "8"},
            new String[] {"0.00000000000000000000000000000000000001", "38", "38"})
        .flatMap(
            sample ->
                Stream.of(false, true)
                    .map(
                        complex ->
                            Arguments.of(
                                complex,
                                new BigDecimal(sample[0]),
                                Integer.parseInt(sample[1]),
                                Integer.parseInt(sample[2]))));
  }

  @ParameterizedTest
  @MethodSource("decimalCases")
  void realArrowArrayKeepsDecimals(boolean complex, BigDecimal decimal, int precision, int scale)
      throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        ListVector vector = ListVector.empty("arr", allocator)) {
      DecimalVector decimals =
          (DecimalVector)
              vector
                  .addOrGetVector(FieldType.nullable(new ArrowType.Decimal(precision, scale, 128)))
                  .getVector();
      vector.allocateNew();
      vector.startNewValue(0);
      decimals.setSafe(0, decimal);
      decimals.setNull(1);
      vector.endValue(0, 2);
      vector.setValueCount(1);
      try (ResultSet result =
          resultSet(
              vector,
              "ARRAY<DECIMAL(" + precision + "," + scale + ")>",
              ColumnInfoTypeName.ARRAY,
              complex)) {
        assertEquals("[" + decimal.toPlainString() + ",null]", result.getString(1));
        if (complex) {
          assertArrayEquals(new Object[] {decimal, null}, (Object[]) result.getArray(1).getArray());
          assertArrayEquals(
              new Object[] {decimal, null},
              (Object[]) ((java.sql.Array) result.getObject(1)).getArray());
        } else {
          assertEquals(result.getString(1), result.getObject(1));
          assertThrows(java.sql.SQLException.class, () -> result.getArray(1));
        }
      }
    }
  }

  @ParameterizedTest
  @MethodSource("decimalCases")
  void realArrowStructKeepsDecimals(boolean complex, BigDecimal decimal, int precision, int scale)
      throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        StructVector vector = StructVector.empty("st", allocator)) {
      DecimalVector decimals =
          vector.addOrGet(
              "d",
              FieldType.nullable(new ArrowType.Decimal(precision, scale, 128)),
              DecimalVector.class);
      vector.allocateNew();
      vector.setIndexDefined(0);
      decimals.setSafe(0, decimal);
      vector.setValueCount(1);
      try (ResultSet result =
          resultSet(
              vector,
              "STRUCT<d:DECIMAL(" + precision + "," + scale + ")>",
              ColumnInfoTypeName.STRUCT,
              complex)) {
        assertEquals("{\"d\":" + decimal.toPlainString() + "}", result.getString(1));
        if (complex) {
          assertArrayEquals(new Object[] {decimal}, ((Struct) result.getObject(1)).getAttributes());
        } else {
          assertEquals(result.getString(1), result.getObject(1));
        }
      }
    }
  }

  @ParameterizedTest
  @MethodSource("decimalCases")
  void realArrowMapKeepsDecimals(boolean complex, BigDecimal decimal, int precision, int scale)
      throws Exception {
    Field entries =
        new Field(
            "entries",
            FieldType.notNullable(new ArrowType.Struct()),
            Arrays.asList(
                new Field("key", FieldType.notNullable(new ArrowType.Utf8()), null),
                new Field(
                    "value",
                    FieldType.nullable(new ArrowType.Decimal(precision, scale, 128)),
                    null)));
    Field field =
        new Field(
            "mp", FieldType.nullable(new ArrowType.Map(false)), Collections.singletonList(entries));
    try (RootAllocator allocator = new RootAllocator();
        MapVector vector = (MapVector) field.createVector(allocator)) {
      vector.allocateNew();
      StructVector data = (StructVector) vector.getDataVector();
      vector.startNewValue(0);
      data.setIndexDefined(0);
      data.getChild("key", VarCharVector.class).setSafe(0, new byte[] {'d'});
      data.getChild("value", DecimalVector.class).setSafe(0, decimal);
      vector.endValue(0, 1);
      vector.setValueCount(1);
      try (ResultSet result =
          resultSet(
              vector,
              "MAP<STRING,DECIMAL(" + precision + "," + scale + ")>",
              ColumnInfoTypeName.MAP,
              complex)) {
        assertEquals("{\"d\":" + decimal.toPlainString() + "}", result.getString(1));
        if (complex) {
          assertEquals(decimal, ((Map<?, ?>) result.getObject(1)).get("d"));
        } else {
          assertEquals(result.getString(1), result.getObject(1));
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void realArrowDecimalMapKeyUsesPlainScale(boolean complex) throws Exception {
    Field entries =
        new Field(
            "entries",
            FieldType.notNullable(new ArrowType.Struct()),
            Arrays.asList(
                new Field("key", FieldType.notNullable(new ArrowType.Decimal(38, 18, 128)), null),
                new Field("value", FieldType.nullable(new ArrowType.Int(32, true)), null)));
    Field field =
        new Field(
            "mp", FieldType.nullable(new ArrowType.Map(false)), Collections.singletonList(entries));
    try (RootAllocator allocator = new RootAllocator();
        MapVector vector = (MapVector) field.createVector(allocator)) {
      vector.allocateNew();
      StructVector data = (StructVector) vector.getDataVector();
      vector.startNewValue(0);
      data.setIndexDefined(0);
      data.getChild("key", DecimalVector.class).setSafe(0, new BigDecimal("0.000000000000000000"));
      data.getChild("value", IntVector.class).setSafe(0, 1);
      vector.endValue(0, 1);
      vector.setValueCount(1);
      try (ResultSet result =
          resultSet(vector, "MAP<DECIMAL(38,18),INT>", ColumnInfoTypeName.MAP, complex)) {
        assertEquals(
            complex ? "{\"0.000000000000000000\":1}" : "{0.000000000000000000:1}",
            result.getString(1));
        if (complex) {
          assertEquals(1, ((Map<?, ?>) result.getObject(1)).get("0.000000000000000000"));
        } else {
          assertEquals(result.getString(1), result.getObject(1));
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void realArrowFieldNamesDoNotChangeNondecimalLeaves(boolean complex) throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        StructVector vector = StructVector.empty("st", allocator)) {
      BigIntVector decision =
          vector.addOrGet(
              "decision", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);
      VarCharVector description =
          vector.addOrGet(
              "description", FieldType.nullable(new ArrowType.Utf8()), VarCharVector.class);
      Float8Vector floating =
          vector.addOrGet(
              "f",
              FieldType.nullable(
                  new ArrowType.FloatingPoint(
                      org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)),
              Float8Vector.class);
      vector.allocateNew();
      vector.setIndexDefined(0);
      decision.setSafe(0, 9007199254740993L);
      description.setSafe(0, new byte[] {'x'});
      floating.setSafe(0, 1.0E7);
      vector.setValueCount(1);
      try (ResultSet result =
          resultSet(
              vector,
              "STRUCT<decision:BIGINT,description:STRING,f:DOUBLE>",
              ColumnInfoTypeName.STRUCT,
              complex)) {
        assertEquals(
            "{\"decision\":9007199254740993,\"description\":\"x\",\"f\":"
                + (complex ? "1.0E7}" : "1.0E+7}"),
            result.getString(1));
      }
    }
  }

  private ResultSet resultSet(
      ValueVector vector, String metadata, ColumnInfoTypeName type, boolean complex)
      throws Exception {
    ArrowResultChunk chunk =
        ArrowResultChunk.builder()
            .withStatementId(new StatementId("nested-decimal"))
            .withChunkInfo(new BaseChunkInfo().setChunkIndex(0L).setRowOffset(0L).setRowCount(1L))
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    chunk.recordBatchList = Collections.singletonList(Collections.singletonList(vector));
    chunk.arrowMetadata = Collections.singletonList(metadata);
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    assertTrue(iterator.nextRow());
    IDatabricksSession session = mock(IDatabricksSession.class);
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(session.getConnectionContext()).thenReturn(context);
    when(context.isComplexDatatypeSupportEnabled()).thenReturn(complex);
    ColumnInfo info =
        new ColumnInfo()
            .setName("decimal_column")
            .setPosition(0L)
            .setTypeName(type)
            .setTypeText(metadata);
    IExecutionResult execution = mock(IExecutionResult.class);
    when(execution.getObject(0))
        .thenAnswer(
            invocation ->
                ArrowStreamResult.getObjectWithComplexTypeHandling(
                    session, iterator, 0, type, metadata, info));
    DatabricksResultSetMetaData resultMetadata =
        new DatabricksResultSetMetaData(
            new StatementId("nested-decimal"),
            new ResultManifest()
                .setSchema(
                    new ResultSchema()
                        .setColumns(Collections.singletonList(info))
                        .setColumnCount(1L)),
            false,
            context);
    return new DatabricksResultSet(
        new StatementStatus().setState(StatementState.SUCCEEDED),
        new StatementId("nested-decimal"),
        StatementType.QUERY,
        null,
        execution,
        resultMetadata,
        complex);
  }
}
