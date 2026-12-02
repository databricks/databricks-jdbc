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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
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
            TimeRoundTwoRegressionTest.inlineResult("TIME(6)", "not-a-clock", strict, false)) {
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
        TimeRoundTwoRegressionTest.inlineResult("STRING", "not-an-int", strict, false)) {
      assertTrue(result.next());
      DatabricksSQLException exception =
          assertThrows(DatabricksSQLException.class, () -> result.getObject(1, Integer.class));
      assertEquals("INVALID_STATE", exception.getSQLState());
      assertEquals(0, exception.getErrorCode());
      assertNotNull(exception.getCause());
    }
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
