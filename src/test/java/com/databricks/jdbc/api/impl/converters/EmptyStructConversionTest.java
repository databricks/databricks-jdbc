package com.databricks.jdbc.api.impl.converters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.DatabricksArray;
import com.databricks.jdbc.common.TelemetryLogLevel;
import com.databricks.jdbc.exception.DatabricksDriverException;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.TelemetryHelper;
import java.sql.Struct;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

class EmptyStructConversionTest {
  static Stream<Arguments> arrayCases() {
    return Stream.of("STRUCT<>", "STRUCT< >", "STRUCT<\t\r\n >")
        .flatMap(type -> Stream.of("[]", "[null]", "[{}]").map(json -> Arguments.of(type, json)));
  }

  static Stream<Arguments> mapCases() {
    return Stream.of("STRUCT<>", "STRUCT< >", "STRUCT<\t\r\n >")
        .flatMap(
            type ->
                Stream.of("{}", "{\"d\":null}", "{\"d\":{}}")
                    .map(json -> Arguments.of(type, json)));
  }

  @ParameterizedTest
  @MethodSource("arrayCases")
  void realArrowArrayAcceptsEmptyStructs(String structType, String json) throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        ListVector vector = ListVector.empty("arr", allocator)) {
      StructVector structs =
          (StructVector)
              vector.addOrGetVector(FieldType.nullable(new ArrowType.Struct())).getVector();
      vector.allocateNew();
      vector.startNewValue(0);
      if ("[{}]".equals(json)) {
        structs.setIndexDefined(0);
      } else if ("[null]".equals(json)) {
        structs.setNull(0);
      }
      vector.endValue(0, "[]".equals(json) ? 0 : 1);
      vector.setValueCount(1);

      DatabricksArray array =
          (DatabricksArray)
              ArrowToJavaObjectConverter.convert(
                  vector,
                  0,
                  ColumnInfoTypeName.ARRAY,
                  "ARRAY<" + structType + ">",
                  new ColumnInfo());

      assertEquals(json, array.toString());
      Object[] elements = (Object[]) array.getArray();
      if ("[]".equals(json)) {
        assertArrayEquals(new Object[0], elements);
      } else if ("[null]".equals(json)) {
        assertArrayEquals(new Object[] {null}, elements);
      } else {
        assertEquals(1, elements.length);
        assertArrayEquals(
            new Object[0], assertInstanceOf(Struct.class, elements[0]).getAttributes());
      }
    }
  }

  @ParameterizedTest
  @MethodSource("mapCases")
  void realArrowMapAcceptsEmptyStructs(String structType, String json) throws Exception {
    Field entries =
        new Field(
            "entries",
            FieldType.notNullable(new ArrowType.Struct()),
            Arrays.asList(
                new Field("key", FieldType.notNullable(new ArrowType.Utf8()), null),
                new Field(
                    "value", FieldType.nullable(new ArrowType.Struct()), Collections.emptyList())));
    Field field =
        new Field(
            "mp", FieldType.nullable(new ArrowType.Map(false)), Collections.singletonList(entries));
    try (RootAllocator allocator = new RootAllocator();
        MapVector vector = (MapVector) field.createVector(allocator)) {
      vector.allocateNew();
      vector.startNewValue(0);
      if (!"{}".equals(json)) {
        StructVector data = (StructVector) vector.getDataVector();
        data.setIndexDefined(0);
        data.getChild("key", VarCharVector.class).setSafe(0, new byte[] {'d'});
        StructVector value = data.getChild("value", StructVector.class);
        if ("{\"d\":{}}".equals(json)) {
          value.setIndexDefined(0);
        } else {
          value.setNull(0);
        }
      }
      vector.endValue(0, "{}".equals(json) ? 0 : 1);
      vector.setValueCount(1);

      Map<?, ?> map =
          (Map<?, ?>)
              ArrowToJavaObjectConverter.convert(
                  vector,
                  0,
                  ColumnInfoTypeName.MAP,
                  "MAP<STRING," + structType + ">",
                  new ColumnInfo());

      assertEquals(json, map.toString());
      assertEquals("{}".equals(json) ? 0 : 1, map.size());
      if ("{\"d\":{}}".equals(json)) {
        assertArrayEquals(
            new Object[0], assertInstanceOf(Struct.class, map.get("d")).getAttributes());
      } else if (!map.isEmpty()) {
        assertTrue(map.containsKey("d"));
        assertNull(map.get("d"));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"STRUCT<>", "STRUCT< >", "STRUCT<\t\r\n >"})
  void realArrowStructAcceptsZeroFields(String metadata) throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        StructVector vector = StructVector.empty("st", allocator)) {
      vector.allocateNew();
      vector.setIndexDefined(0);
      vector.setValueCount(1);

      Struct struct =
          (Struct)
              ArrowToJavaObjectConverter.convert(
                  vector, 0, ColumnInfoTypeName.STRUCT, metadata, new ColumnInfo());

      assertArrayEquals(new Object[0], struct.getAttributes());
      assertEquals(metadata, struct.getSQLTypeName());
      assertEquals("{}", struct.toString());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"STRUCT<broken>", "STRUCT<,>", "STRUCT<field:INT,>"})
  void realArrowStructStillRejectsMalformedFields(String metadata) {
    try (RootAllocator allocator = new RootAllocator();
        StructVector vector = StructVector.empty("st", allocator);
        MockedStatic<TelemetryHelper> telemetry = mockStatic(TelemetryHelper.class)) {
      vector.allocateNew();
      vector.setIndexDefined(0);
      vector.setValueCount(1);

      DatabricksDriverException exception =
          assertThrows(
              DatabricksDriverException.class,
              () ->
                  ArrowToJavaObjectConverter.convert(
                      vector, 0, ColumnInfoTypeName.STRUCT, metadata, new ColumnInfo()));

      assertTrue(exception.getMessage().startsWith("Invalid STRUCT field metadata: "));
      ArgumentCaptor<String> errorName = ArgumentCaptor.forClass(String.class);
      telemetry.verify(
          () ->
              TelemetryHelper.exportFailureLog(
                  any(),
                  errorName.capture(),
                  eq(exception.getMessage()),
                  eq(TelemetryLogLevel.ERROR)));
      assertEquals("COMPLEX_DATA_TYPE_STRUCT_CONVERSION_ERROR", errorName.getValue());
      assertEquals(1016, DatabricksDriverErrorCode.valueOf(errorName.getValue()).getCode());
    }
  }
}
