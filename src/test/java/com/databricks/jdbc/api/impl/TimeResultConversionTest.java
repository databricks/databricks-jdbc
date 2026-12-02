package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.converters.JavaTimeConverter;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.DatabricksThriftUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksDriverException;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.client.thrift.generated.*;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.TelemetryHelper;
import com.databricks.sdk.service.sql.StatementState;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class TimeResultConversionTest {
  @ParameterizedTest
  @ValueSource(strings = {"INT", "ARRAY<TIME(6)>", "STRUCT<clock:TIME(6)>", "MAP<STRING,TIME(6)>"})
  void nonTimeMapValuesDoNotAllocateTimeSidecars(String valueType) throws Exception {
    DatabricksMap<String, Object> values =
        new DatabricksMap<>(Collections.singletonMap("a", null), "MAP<STRING," + valueType + ">");
    Map<?, ?> sidecar = timeSidecar(values);
    assertSame(Collections.emptyMap(), sidecar);
    assertNull(sidecar.get(new Object()));
    assertFalse(sidecar.containsKey(new Object()));
    assertNull(sidecar.remove(new Object()));
    values.put("b", null);
    values.remove("a");
    assertEquals("{\"b\":null}", values.toString());
    assertTrue(sidecar.isEmpty());
  }

  @Test
  void timeMapValuesKeepIdentitySidecars() throws Exception {
    DatabricksMap<String, Object> values =
        new DatabricksMap<>(
            Collections.singletonMap("a", "09:15:00.123456"), "MAP<STRING,TIME(6)>");
    Map<?, ?> sidecar = timeSidecar(values);
    assertInstanceOf(IdentityHashMap.class, sidecar);
    assertEquals(LocalTime.parse("09:15:00.123456"), sidecar.get(values.get("a")));
    assertEquals("{\"a\":\"09:15:00.123456\"}", values.toString());
  }

  private static Map<?, ?> timeSidecar(DatabricksMap<?, ?> values) throws Exception {
    java.lang.reflect.Field sidecar = DatabricksMap.class.getDeclaredField("timeValues");
    sidecar.setAccessible(true);
    return (Map<?, ?>) sidecar.get(values);
  }

  @Test
  void explicitNullTimeKeysKeepTheirPlaceholder() throws Exception {
    DatabricksMap<?, ?> values =
        new ComplexDataTypeParser()
            .parseJsonStringToDbMap("[{\"key\":null,\"value\":1}]", "MAP<TIME(6),INT>");
    assertEquals(1, values.get("null"));
    assertEquals("{\"null\":1}", values.toString());
    assertSame(Collections.emptyMap(), timeSidecar(values));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "[1]|MAP<STRING,TIME(6)>|JSON_PARSING_ERROR|1032",
        "[\"not-a-clock\"]|ARRAY<TIME(6)>|RESULT_SET_ERROR|1004"
      })
  void publicFormatterPreservesErrorTaxonomy(
      String json, String metadata, DatabricksDriverErrorCode code, int numericCode) {
    List<String> emittedNames = new ArrayList<>();
    try (MockedStatic<TelemetryHelper> telemetry = mockStatic(TelemetryHelper.class)) {
      telemetry
          .when(() -> TelemetryHelper.exportFailureLog(any(), anyString(), anyString(), any()))
          .thenAnswer(
              invocation -> {
                emittedNames.add(invocation.getArgument(1, String.class));
                return null;
              });
      DatabricksDriverException exception =
          assertThrows(
              DatabricksDriverException.class,
              () ->
                  new ComplexDataTypeParser()
                      .formatComplexTypeString(
                          json, metadata.substring(0, metadata.indexOf('<')), metadata));
      DatabricksParsingException cause =
          assertInstanceOf(DatabricksParsingException.class, exception.getCause());
      assertEquals(code.name(), cause.getSQLState());
      assertEquals(numericCode, cause.getErrorCode());
      assertFalse(emittedNames.isEmpty());
      String emittedName = emittedNames.get(emittedNames.size() - 1);
      assertEquals(code.name(), emittedName);
      assertEquals(numericCode, DatabricksDriverErrorCode.valueOf(emittedName).getCode());
      assertEquals(cause.getMessage(), exception.getMessage());
      assertFalse(exception.getMessage().contains(json));
    }
  }

  @ParameterizedTest
  @CsvSource({"NANOSECOND,3", "MICROSECOND,6"})
  void serializedArrowTimeSchemasReachThriftColumnMetadata(TimeUnit unit, int scale)
      throws Exception {
    Map<String, String> fieldMetadata =
        unit == TimeUnit.NANOSECOND
            ? Collections.singletonMap("SPARK::time::precision", Integer.toString(scale))
            : Collections.emptyMap();
    Field field =
        new Field(
            "clock", new FieldType(true, new ArrowType.Time(unit, 64), null, fieldMetadata), null);
    Schema schema = new Schema(Collections.singletonList(field));
    TTypeDesc type =
        new TTypeDesc()
            .setTypes(
                Collections.singletonList(
                    TTypeEntry.primitiveEntry(new TPrimitiveTypeEntry(TTypeId.STRING_TYPE))));
    TGetResultSetMetadataResp manifest =
        new TGetResultSetMetadataResp()
            .setArrowSchema(schema.serializeAsMessage())
            .setSchema(
                new TTableSchema()
                    .setColumns(
                        Collections.singletonList(
                            new TColumnDesc()
                                .setColumnName("clock")
                                .setTypeDesc(type)
                                .setPosition(0))));
    List<String> arrowMetadata = DatabricksThriftUtil.getArrowMetadata(manifest);
    assertEquals(Collections.singletonList("TIME(" + scale + ")"), arrowMetadata);
    DatabricksResultSetMetaData metadata =
        new DatabricksResultSetMetaData(
            new StatementId("serialized-time"),
            manifest,
            0,
            1,
            arrowMetadata,
            mock(IDatabricksConnectionContext.class));
    assertEquals(Types.TIME, metadata.getColumnType(1));
    assertEquals("TIME", metadata.getColumnTypeName(1));
    assertEquals(scale, metadata.getScale(1));
  }

  @Test
  void seaInlineStringCanonicalizesTimeFractions() throws Exception {
    try (DatabricksResultSet result =
        TimeFixtures.inlineResult("ARRAY<TIME(6)>", "[\"09:15:00.120000\"]", false, false)) {
      assertTrue(result.next());
      assertEquals("[\"09:15:00.12\"]", result.getString(1));
      assertEquals("[\"09:15:00.12\"]", result.getString("clock"));
    }
  }

  @Test
  void seaInlineStringRejectsMalformedTimeLeaves() throws Exception {
    try (DatabricksResultSet result =
        TimeFixtures.inlineResult("ARRAY<TIME(6)>", "[\"not-a-clock\"]", false, false)) {
      assertTrue(result.next());
      DatabricksParsingException exception =
          assertThrows(DatabricksParsingException.class, () -> result.getString(1));
      assertEquals("Invalid TIME value", exception.getMessage());
      assertEquals("RESULT_SET_ERROR", exception.getSQLState());
      assertEquals(1004, exception.getErrorCode());
    }
  }

  static Stream<Arguments> seaInlineNestedTimes() {
    String map = "{\"a\":\"01:02:03.000001\",\"b\":\"01:02:03.0001\",\"c\":\"01:02:03.0002\"}";
    List<String[]> rows =
        Arrays.asList(
            new String[] {
              "ARRAY<TIME(6)>", "[\"01:02:03.123456\",null]", "[\"01:02:03.123456\",null]"
            },
            new String[] {
              "MAP<TIME(6),INT>",
              "{\"01:02:03.0001\":\"1\",\"01:02:03.0002\":\"2\"}",
              "{\"01:02:03.0001\":1,\"01:02:03.0002\":2}"
            },
            new String[] {"ARRAY<MAP<STRING,TIME(6)>>", "[" + map + "]", null},
            new String[] {"STRUCT<m:MAP<STRING,TIME(6)>>", "{\"m\":" + map + "}", null},
            new String[] {"MAP<STRING,MAP<STRING,TIME(6)>>", "{\"m\":" + map + "}", null},
            new String[] {
              "STRUCT<a:STRUCT<b:ARRAY<MAP<STRING,TIME(6)>>>>",
              "{\"a\":{\"b\":[" + map + "]}}",
              null
            });
    List<Arguments> cases = new ArrayList<>();
    for (String[] row : rows) {
      for (boolean complex : new boolean[] {false, true}) {
        cases.add(Arguments.of(row[0], row[1], row[2] == null ? row[1] : row[2], complex));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest
  @MethodSource("seaInlineNestedTimes")
  void seaInlineNestedTimeKeepsExactText(
      String type, String json, String objectText, boolean complex) throws Exception {
    try (DatabricksResultSet result = TimeFixtures.inlineResult(type, json, false, complex)) {
      assertTrue(result.next());
      assertEquals(json, result.getString(1), type);
      assertEquals(objectText, result.getObject(1).toString(), type);
    }
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    Object typed;
    if (type.startsWith("ARRAY")) {
      typed = parser.parseJsonStringToDbArray(json, type);
    } else if (type.startsWith("MAP")) {
      typed = parser.parseJsonStringToDbMap(json, type);
    } else {
      typed = parser.parseJsonStringToDbStruct(json, type);
    }
    assertEquals(objectText, typed.toString(), type);
  }

  @Test
  void seaInlineStringKeepsEmptyStructBesideTime() throws Exception {
    String json = "{\"a\":{},\"t\":\"01:02:03\"}";
    String metadata = "STRUCT<a:STRUCT<>,t:TIME(0)>";
    assertEquals(
        json, new ComplexDataTypeParser().formatComplexTypeString(json, "STRUCT", metadata));
    try (DatabricksResultSet result = TimeFixtures.inlineResult(metadata, json, false, false)) {
      assertTrue(result.next());
      assertEquals(json, result.getString(1));
    }
  }

  @Test
  void explicitNullMapKeysKeepTimeValues() throws Exception {
    DatabricksMap<String, Object> values =
        new ComplexDataTypeParser()
            .parseJsonStringToDbMap(
                "[{\"key\":null,\"value\":\"09:15:00.123456\"}]", "MAP<STRING,TIME(6)>");
    assertInstanceOf(Time.class, values.get("null"));
    assertEquals("{\"null\":\"09:15:00.123456\"}", values.toString());
  }

  @Test
  void supportedTimeTypeMapTargetsConvertValues() throws Exception {
    for (boolean complex : new boolean[] {false, true}) {
      try (DatabricksResultSet result =
          TimeFixtures.inlineResult("TIME(6)", "09:15:00.123456", false, complex)) {
        assertTrue(result.next());
        Map<String, Class<?>> timeMap = Collections.singletonMap("TIME", Time.class);
        Object mapped = result.getObject(1, timeMap);
        assertEquals(result.getTime(1), mapped);
        assertEquals(123, Math.floorMod(((Time) mapped).getTime(), 1000L));
        assertEquals(
            "09:15:00.123456", result.getObject(1, Collections.singletonMap("TIME", String.class)));
        assertEquals(
            LocalTime.parse("09:15:00.123456"),
            result.getObject(1, Collections.singletonMap("TIME", LocalTime.class)));
        assertFalse(result.wasNull());
      }
      try (DatabricksResultSet result =
          TimeFixtures.inlineResult("TIME(6)", null, false, complex)) {
        assertTrue(result.next());
        assertNull(result.getObject(1, Collections.singletonMap("TIME", Time.class)));
        assertTrue(result.wasNull());
        assertNull(result.getObject(1, Collections.singletonMap("TIME", String.class)));
        assertTrue(result.wasNull());
      }
    }
  }

  static Stream<Class<?>> unsupportedTimeTypes() {
    return Stream.of(LocalDate.class, LocalDateTime.class, Instant.class, OffsetDateTime.class);
  }

  @ParameterizedTest
  @MethodSource("unsupportedTimeTypes")
  void unsupportedJavaTimeTypeMapTargetsKeepTime(Class<?> target) throws Exception {
    String json = "[\"01:02:03.123456\"]";
    DatabricksArray array =
        new ComplexDataTypeParser().parseJsonStringToDbArray(json, "ARRAY<TIME(6)>");
    DatabricksStruct struct =
        new ComplexDataTypeParser()
            .parseJsonStringToDbStruct("{\"t\":\"01:02:03.123456\"}", "STRUCT<t:TIME(6)>");
    Map<String, Class<?>> mapping = Collections.singletonMap("TIME", target);
    assertNull(JavaTimeConverter.findJavaTimeMapping(mapping, "TIME"));
    assertNull(JavaTimeConverter.getJavaTimeMapping(mapping, "TIME(6)"));
    assertSame(array.getArray(), array.getArray(mapping));
    assertArrayEquals(struct.getAttributes(), struct.getAttributes(mapping));
    for (boolean complex : new boolean[] {false, true}) {
      try (DatabricksResultSet result =
          TimeFixtures.inlineResult("TIME(6)", "01:02:03.123456", false, complex)) {
        assertTrue(result.next());
        Time mapped = assertInstanceOf(Time.class, result.getObject(1, mapping));
        assertEquals(result.getTime(1), mapped);
        assertEquals(123, Math.floorMod(mapped.getTime(), 1000L));
        assertEquals(mapped, result.getObject("clock", mapping));
        assertFalse(result.wasNull());
      }
      try (DatabricksResultSet result =
          TimeFixtures.inlineResult("TIME(6)", null, false, complex)) {
        assertTrue(result.next());
        assertNull(result.getObject(1, mapping));
        assertTrue(result.wasNull());
      }
    }
    assertEquals(
        LocalTime.parse("01:02:03.123456"),
        ((Object[]) array.getArray(Collections.singletonMap("TIME", LocalTime.class)))[0]);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void localTimeRequestsOnNonTimeColumnsKeepExistingBehavior(boolean strict) throws Exception {
    IDatabricksSession session = mock(IDatabricksSession.class);
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(session.getConnectionContext()).thenReturn(context);
    when(context.isStrictGetObjectConversionEnabled()).thenReturn(strict);
    List<ColumnInfo> columns =
        Arrays.asList(
            new ColumnInfo()
                .setName("ts")
                .setTypeName(ColumnInfoTypeName.TIMESTAMP)
                .setTypeText("TIMESTAMP"),
            new ColumnInfo()
                .setName("s")
                .setTypeName(ColumnInfoTypeName.STRING)
                .setTypeText("STRING"),
            new ColumnInfo().setName("i").setTypeName(ColumnInfoTypeName.INT).setTypeText("INT"));
    ResultManifest manifest =
        new ResultManifest()
            .setFormat(Format.JSON_ARRAY)
            .setTotalChunkCount(1L)
            .setTotalRowCount(1L)
            .setSchema(new ResultSchema().setColumns(columns).setColumnCount(3L));
    try (DatabricksResultSet result =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            new StatementId("time-other-columns"),
            new ResultData()
                .setChunkIndex(0L)
                .setDataArray(
                    Collections.singletonList(
                        Arrays.asList("2024-01-02 03:04:05.678", "09:15:00", "5"))),
            manifest,
            StatementType.QUERY,
            session,
            null)) {
      assertTrue(result.next());
      for (int column = 1; column <= 3; column++) {
        final int index = column;
        if (strict) {
          DatabricksSQLException exception =
              assertThrows(
                  DatabricksSQLException.class, () -> result.getObject(index, LocalTime.class));
          assertEquals(
              DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), exception.getSQLState());
          assertEquals(1005, exception.getErrorCode());
        } else {
          Object value = result.getObject(column, LocalTime.class);
          assertEquals(result.getString(column), value);
        }
      }
    }
    assertNull(
        JavaTimeConverter.findJavaTimeMapping(
            Collections.singletonMap("TIMESTAMP", LocalTime.class), "TIMESTAMP"));
    DatabricksStruct struct =
        new ComplexDataTypeParser()
            .parseJsonStringToDbStruct("{\"ts\":1704164645000000}", "STRUCT<ts:TIMESTAMP>");
    assertInstanceOf(
        Timestamp.class,
        struct.getAttributes(Collections.singletonMap("TIMESTAMP", LocalTime.class))[0]);
  }
}
