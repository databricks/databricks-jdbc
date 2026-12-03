package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.converters.ArrowToJavaObjectConverter;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.TelemetryHelper;
import java.sql.Time;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class TimeValidationTest {
  @ParameterizedTest
  @CsvSource({
    "ARRAY,-1",
    "ARRAY,86400000",
    "STRUCT,-1",
    "STRUCT,86400000",
    "MAP,-1",
    "MAP,86400000"
  })
  void nestedMillisecondsRejectOutOfDayValues(String shape, int milliseconds) throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        TimeMilliVector scalar = new TimeMilliVector("clock", allocator);
        FieldVector nested = nestedMillis(allocator, shape, milliseconds)) {
      scalar.allocateNew(1);
      scalar.setSafe(0, milliseconds);
      DatabricksSQLException topLevel =
          assertThrows(
              DatabricksSQLException.class,
              () ->
                  ArrowToJavaObjectConverter.convert(
                      scalar, 0, ColumnInfoTypeName.TIME, "TIME(3)", new ColumnInfo()));
      assertResultSetError(topLevel);
      DatabricksParsingException exception =
          assertThrows(
              DatabricksParsingException.class,
              () ->
                  ArrowToJavaObjectConverter.convert(
                      nested, 0, null, metadata(shape), new ColumnInfo()));
      assertResultSetError(exception);
      assertEquals("Invalid TIME value", exception.getMessage());
    }
  }

  @ParameterizedTest
  @CsvSource({
    "ARRAY,0,00:00:00", "ARRAY,33300123,09:15:00.123", "ARRAY,86399999,23:59:59.999",
    "STRUCT,0,00:00:00", "STRUCT,33300123,09:15:00.123", "STRUCT,86399999,23:59:59.999",
    "MAP,0,00:00:00", "MAP,33300123,09:15:00.123", "MAP,86399999,23:59:59.999"
  })
  void nestedMillisecondsKeepValidBoundaries(String shape, int milliseconds, String clock)
      throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        FieldVector vector = nestedMillis(allocator, shape, milliseconds)) {
      Object value =
          ArrowToJavaObjectConverter.convert(vector, 0, null, metadata(shape), new ColumnInfo());
      String expected =
          shape.equals("ARRAY") ? "[\"" + clock + "\"]" : "{\"clock\":\"" + clock + "\"}";
      assertEquals(expected, value.toString());
    }
  }

  @ParameterizedTest
  @CsvSource({"false,Time", "false,String", "true,Time", "true,String"})
  void invalidTimeTypedGettersKeepOneResultSetError(boolean strict, String target)
      throws Exception {
    List<String> names = new ArrayList<>();
    try (MockedStatic<TelemetryHelper> telemetry = mockStatic(TelemetryHelper.class);
        DatabricksResultSet result =
            TimeFixtures.inlineResult("TIME(6)", "not-a-clock", strict, false)) {
      telemetry
          .when(() -> TelemetryHelper.exportFailureLog(any(), anyString(), anyString(), any()))
          .thenAnswer(
              invocation -> {
                names.add(invocation.getArgument(1, String.class));
                return null;
              });
      assertTrue(result.next());
      Class<?> type = target.equals("Time") ? Time.class : String.class;
      DatabricksSQLException exception =
          assertThrows(DatabricksSQLException.class, () -> result.getObject(1, type));
      assertResultSetError(exception);
      assertEquals(Collections.singletonList("RESULT_SET_ERROR"), names);
      assertEquals(1004, DatabricksDriverErrorCode.valueOf(names.get(0)).getCode());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void nonTimeTypedConversionKeepsInvalidState(boolean strict) throws Exception {
    try (DatabricksResultSet result =
        TimeFixtures.inlineResult("STRING", "not-an-int", strict, false)) {
      assertTrue(result.next());
      DatabricksSQLException exception =
          assertThrows(DatabricksSQLException.class, () -> result.getObject(1, Integer.class));
      assertEquals("INVALID_STATE", exception.getSQLState());
      assertEquals(0, exception.getErrorCode());
      assertNotNull(exception.getCause());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void timeColumnRejectsOtherJavaTimeTypes(boolean strict) throws Exception {
    try (DatabricksResultSet result =
        TimeFixtures.inlineResult("TIME(6)", "01:02:03.123456", strict, false)) {
      assertTrue(result.next());
      DatabricksSQLException exception =
          assertThrows(DatabricksSQLException.class, () -> result.getObject(1, LocalDate.class));
      assertEquals(
          "Cannot convert a TIME column to java.time.LocalDate; the only java.time type a TIME"
              + " column converts to is java.time.LocalTime",
          exception.getMessage());
      assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), exception.getSQLState());
      assertEquals(1005, exception.getErrorCode());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void localTimeGetterRejectsInvalidColumns(boolean strict) throws Exception {
    try (DatabricksResultSet result =
        TimeFixtures.inlineResult("TIME(6)", "01:02:03.123456", strict, false)) {
      assertTrue(result.next());
      for (int index : new int[] {-1, 0, 2, 99}) {
        DatabricksSQLException exception =
            assertThrows(
                DatabricksSQLException.class, () -> result.getObject(index, LocalTime.class));
        assertEquals("INVALID_STATE", exception.getSQLState());
        assertEquals(0, exception.getErrorCode());
      }
      assertThrows(
          DatabricksSQLException.class, () -> result.getObject("missing", LocalTime.class));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "86399999999,false",
    "86399999999,true",
    "86400000000000,false",
    "86400000000000,true"
  })
  void numericJsonTimeWithoutPhysicalUnitIsInvalid(long count, boolean complex) {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    String json = "[" + count + "]";
    DatabricksParsingException exception =
        assertThrows(
            DatabricksParsingException.class,
            () -> {
              if (complex) parser.parseJsonStringToDbArray(json, "ARRAY<TIME(6)>");
              else parser.formatComplexTypeStringForResult(json, "ARRAY", "ARRAY<TIME(6)>");
            });
    assertEquals("Invalid TIME value", exception.getMessage());
    assertResultSetError(exception);
    assertInstanceOf(DateTimeException.class, exception.getCause());
  }

  @Test
  void unitScalingOverflowIsInvalid() throws Exception {
    long overflowingMicros = 18446744073709552L;
    try (RootAllocator allocator = new RootAllocator();
        TimeMicroVector vector = new TimeMicroVector("t", allocator)) {
      vector.allocateNew(1);
      vector.setSafe(0, overflowingMicros);
      DatabricksSQLException exception =
          assertThrows(
              DatabricksSQLException.class,
              () ->
                  ArrowToJavaObjectConverter.convert(
                      vector, 0, ColumnInfoTypeName.TIME, "TIME(6)", new ColumnInfo()));
      assertInstanceOf(ArithmeticException.class, exception.getCause());
      assertEquals("Invalid TIME value", exception.getMessage());
    }
    Field child =
        new Field(
            "element", FieldType.nullable(new ArrowType.Time(TimeUnit.MICROSECOND, 64)), null);
    Field array =
        new Field(
            "array", FieldType.nullable(ArrowType.List.INSTANCE), Collections.singletonList(child));
    ComplexDataTypeParser parser = new ComplexDataTypeParser(true, null, array);
    DatabricksParsingException exception =
        assertThrows(
            DatabricksParsingException.class,
            () -> parser.parseJsonStringToDbArray("[" + overflowingMicros + "]", "ARRAY<TIME(6)>"));
    assertInstanceOf(ArithmeticException.class, exception.getCause());
  }

  @Test
  void decodeErrorsOmitCellText() throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        BigIntVector vector = new BigIntVector("t", allocator)) {
      vector.allocateNew(1);
      vector.setSafe(0, 86400000000000L);
      DatabricksSQLException exception =
          assertThrows(
              DatabricksSQLException.class,
              () ->
                  ArrowToJavaObjectConverter.convert(
                      vector, 0, ColumnInfoTypeName.TIME, "TIME(6)", new ColumnInfo()));
      assertNotNull(exception.getCause());
      assertFalse(exception.getMessage().contains("86400000000000"));
      assertEquals(1004, exception.getErrorCode());
    }
    DatabricksParsingException structError =
        assertThrows(
            DatabricksParsingException.class,
            () ->
                new ComplexDataTypeParser()
                    .parseJsonStringToDbStruct(
                        "{\"clock\":\"09:15:xx\"}", "STRUCT<clock:TIME(6)>"));
    assertNotNull(structError.getCause());
    assertEquals(1004, structError.getErrorCode());
    assertFalse(structError.getMessage().contains("09:15:xx"));
  }

  @Test
  void malformedTimeJsonKeepsJsonParsingError() {
    assertJsonParsingError(
        () -> new ComplexDataTypeParser().parseJsonStringToDbArray("[broken", "ARRAY<TIME(6)>"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "\"invalid\"", "null", "[]", "{\"value\":\"09:15:00\"}"})
  void malformedTimeMapEntriesKeepJsonParsingError(String entry) {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    String json = "[{\"key\":\"valid\",\"value\":\"09:15:00\"}," + entry + "]";
    String metadata = "MAP<STRING,TIME(6)>";
    assertAll(
        () -> assertMalformedTimeMap(() -> parser.parseJsonStringToDbMap(json, metadata)),
        () ->
            assertMalformedTimeMap(
                () -> parser.parseJsonStringToDbArray("[" + json + "]", "ARRAY<" + metadata + ">")),
        () ->
            assertMalformedTimeMap(
                () ->
                    parser.parseJsonStringToDbStruct(
                        "{\"clocks\":" + json + "}", "STRUCT<clocks:" + metadata + ">")));
  }

  private static void assertMalformedTimeMap(Executable parse) {
    assertEquals("Failed to parse JSON map", assertJsonParsingError(parse).getMessage());
  }

  private static DatabricksParsingException assertJsonParsingError(Executable parse) {
    DatabricksParsingException exception = assertThrows(DatabricksParsingException.class, parse);
    assertEquals(DatabricksDriverErrorCode.JSON_PARSING_ERROR.name(), exception.getSQLState());
    assertEquals(DatabricksDriverErrorCode.JSON_PARSING_ERROR.getCode(), exception.getErrorCode());
    assertEquals(1032, exception.getErrorCode());
    return exception;
  }

  private static void assertResultSetError(DatabricksSQLException exception) {
    assertEquals("RESULT_SET_ERROR", exception.getSQLState());
    assertEquals(1004, exception.getErrorCode());
  }

  private static String metadata(String shape) {
    switch (shape) {
      case "ARRAY":
        return "ARRAY<TIME(3)>";
      case "STRUCT":
        return "STRUCT<clock:TIME(3)>";
      default:
        return "MAP<STRING,TIME(3)>";
    }
  }

  private static FieldVector nestedMillis(RootAllocator allocator, String shape, int milliseconds) {
    Field time =
        new Field(
            shape.equals("ARRAY") ? "element" : shape.equals("MAP") ? "value" : "clock",
            FieldType.nullable(new ArrowType.Time(TimeUnit.MILLISECOND, 32)),
            null);
    Field field;
    if (shape.equals("MAP")) {
      Field key = new Field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null);
      Field entries =
          new Field(
              "entries",
              FieldType.notNullable(ArrowType.Struct.INSTANCE),
              Arrays.asList(key, time));
      field =
          new Field(
              "clocks",
              FieldType.nullable(new ArrowType.Map(false)),
              Collections.singletonList(entries));
    } else {
      field =
          new Field(
              "clocks",
              FieldType.nullable(
                  shape.equals("ARRAY") ? ArrowType.List.INSTANCE : ArrowType.Struct.INSTANCE),
              Collections.singletonList(time));
    }
    FieldVector vector = field.createVector(allocator);
    vector.allocateNew();
    if (vector instanceof MapVector) {
      MapVector map = (MapVector) vector;
      StructVector entries = (StructVector) map.getDataVector();
      map.startNewValue(0);
      ((VarCharVector) entries.getChild("key")).setSafe(0, new byte[] {'c', 'l', 'o', 'c', 'k'});
      ((TimeMilliVector) entries.getChild("value")).setSafe(0, milliseconds);
      entries.setIndexDefined(0);
      map.endValue(0, 1);
    } else if (vector instanceof ListVector) {
      ListVector array = (ListVector) vector;
      array.startNewValue(0);
      ((TimeMilliVector) array.getDataVector()).setSafe(0, milliseconds);
      array.endValue(0, 1);
    } else {
      StructVector struct = (StructVector) vector;
      ((TimeMilliVector) struct.getChild("clock")).setSafe(0, milliseconds);
      struct.setIndexDefined(0);
    }
    vector.setValueCount(1);
    return vector;
  }
}
