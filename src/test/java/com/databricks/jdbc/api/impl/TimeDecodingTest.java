package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.converters.ArrowToJavaObjectConverter;
import com.databricks.jdbc.api.impl.converters.ConverterHelper;
import com.databricks.jdbc.api.impl.converters.JavaTimeConverter;
import com.databricks.jdbc.api.impl.converters.TimeConverter;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.client.thrift.generated.*;
import com.databricks.jdbc.model.core.*;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.stream.Stream;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TimeDecodingTest {
  @ParameterizedTest
  @CsvSource({
    "09:15:00,09:15:00",
    "09:15:00.123,09:15:00.123",
    "09:15:00.123456,09:15:00.123456",
    "23:59:59.999999,23:59:59.999999",
    "00:00:00,00:00:00",
    "09:15:00.120000,09:15:00.12"
  })
  void exactClockText(String input, String expected) throws Exception {
    assertEquals(expected, new TimeConverter().toString(LocalTime.parse(input)));
    assertEquals(expected, new TimeConverter().toString(input));
    assertEquals(expected, new TimeConverter().toString(LocalTime.parse(input).toNanoOfDay()));
  }

  @Test
  void physicalArrowTimeUnits() throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        TimeSecVector seconds = new TimeSecVector("t", allocator);
        TimeMilliVector millis = new TimeMilliVector("t", allocator);
        TimeMicroVector micros = new TimeMicroVector("t", allocator);
        TimeNanoVector nanos = new TimeNanoVector("t", allocator)) {
      seconds.allocateNew(1);
      seconds.setSafe(0, 33300);
      millis.allocateNew(1);
      millis.setSafe(0, 33300123);
      micros.allocateNew(1);
      micros.setSafe(0, 33300123456L);
      nanos.allocateNew(1);
      nanos.setSafe(0, 33300123456789L);
      ValueVector[] vectors = {seconds, millis, micros, nanos};
      String[] clocks = {"09:15:00", "09:15:00.123", "09:15:00.123456", "09:15:00.123456789"};
      for (int index = 0; index < vectors.length; index++) {
        assertEquals(
            LocalTime.parse(clocks[index]),
            ArrowToJavaObjectConverter.convert(
                vectors[index], 0, ColumnInfoTypeName.STRING, "TIME(6)", new ColumnInfo()));
        assertEquals(
            LocalTime.parse(clocks[index]),
            ArrowToJavaObjectConverter.convert(vectors[index], 0, null, null, new ColumnInfo()));
      }
    }
  }

  @Test
  void arrowTimeMetadataFallback() {
    Field field =
        new Field(
            "t",
            new FieldType(
                true,
                new ArrowType.Time(TimeUnit.NANOSECOND, 64),
                null,
                Collections.singletonMap("SPARK::time::precision", "3")),
            null);
    assertEquals("TIME(3)", DatabricksTypeUtil.getArrowTypeText(field));
    assertFalse(DatabricksTypeUtil.isTimeType("TIMESTAMP_NTZ"));
    assertEquals(ColumnInfoTypeName.TIME, DatabricksTypeUtil.getColumnInfoType("time(3)"));
  }

  @Test
  void nanosecondArrowFallbackMetadataMatchesClockText() throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        TimeNanoVector vector = new TimeNanoVector("clock", allocator)) {
      vector.allocateNew(1);
      vector.setSafe(0, 33300123456789L);
      String typeText = DatabricksTypeUtil.getArrowTypeText(vector.getField());
      assertEquals("TIME(9)", typeText);
      Object decoded =
          ArrowToJavaObjectConverter.convert(vector, 0, null, typeText, new ColumnInfo());
      String clockText = new TimeConverter().toString(decoded);
      assertEquals("09:15:00.123456789", clockText);
      assertArrayEquals(
          new int[] {clockText.length(), 9}, DatabricksTypeUtil.getTimePrecisionAndScale(typeText));
    }
  }

  @Test
  void resultSetTimeGettersPreservePrecisionAndNulls() throws Exception {
    ColumnInfo column = new ColumnInfo().setName("clock").setTypeText("TIME(6)");
    IExecutionResult execution = mock(IExecutionResult.class, CALLS_REAL_METHODS);
    LocalTime exact = LocalTime.parse("09:15:00.123456");
    when(execution.getObject(0)).thenReturn(exact);
    try (DatabricksResultSet result = TimeFixtures.executionResult(column, execution, false)) {
      assertEquals("09:15:00.123456", result.getString(1));
      assertEquals(result.getString(1), result.getString("clock"));
      assertEquals(exact, result.getObject(1, LocalTime.class));
      assertEquals(exact, result.getObject("clock", LocalTime.class));
      Time time = result.getTime(1);
      assertEquals(123, Math.floorMod(time.getTime(), 1000));
      assertEquals(time, result.getTime("clock"));
      assertEquals(time, result.getObject(1));
      assertEquals(time, result.getObject("clock"));
      assertFalse(result.wasNull());
      when(execution.getObject(0)).thenReturn(null);
      assertNull(result.getObject(1, LocalTime.class));
      assertTrue(result.wasNull());
      assertNull(result.getString(1));
      assertNull(result.getTime(1));
      assertNull(result.getObject(1));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 3, 6, 7, 8, 9})
  void thriftEmptyAndNonEmptyTimeMetadata(int precision) throws Exception {
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    TTypeDesc type =
        new TTypeDesc()
            .setTypes(
                Collections.singletonList(
                    TTypeEntry.primitiveEntry(new TPrimitiveTypeEntry(TTypeId.STRING_TYPE))));
    TColumnDesc column = new TColumnDesc().setColumnName("t").setTypeDesc(type).setPosition(0);
    TGetResultSetMetadataResp manifest =
        new TGetResultSetMetadataResp()
            .setSchema(new TTableSchema().setColumns(Collections.singletonList(column)));
    for (long rows : new long[] {0, 1}) {
      DatabricksResultSetMetaData metadata =
          new DatabricksResultSetMetaData(
              new StatementId("time"),
              manifest,
              rows,
              1,
              Collections.singletonList("TIME(" + precision + ")"),
              context);
      assertEquals(Types.TIME, metadata.getColumnType(1));
      assertEquals("TIME", metadata.getColumnTypeName(1));
      assertEquals("java.sql.Time", metadata.getColumnClassName(1));
      assertEquals(precision, metadata.getScale(1));
      assertEquals(precision == 0 ? 8 : 9 + precision, metadata.getPrecision(1));
      assertEquals(precision == 0 ? 8 : 9 + precision, metadata.getColumnDisplaySize(1));
    }
  }

  @Test
  void invalidTimeUsesExistingErrorCode() {
    DatabricksSQLException exception =
        assertThrows(DatabricksSQLException.class, () -> new TimeConverter().toTime("not a time"));
    assertEquals(DatabricksDriverErrorCode.RESULT_SET_ERROR.name(), exception.getSQLState());
    assertEquals(DatabricksDriverErrorCode.RESULT_SET_ERROR.getCode(), exception.getErrorCode());
    assertFalse(exception.getMessage().contains("not a time"));
  }

  @Test
  void nestedTypedTimePreservesExactText() throws Exception {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    DatabricksArray array =
        parser.parseJsonStringToDbArray(
            "[\"09:15:00.123456\",null,\"00:00:00\"]", "ARRAY<TIME(6)>");
    assertEquals(Types.TIME, array.getBaseType());
    assertInstanceOf(Time.class, ((Object[]) array.getArray())[0]);
    assertEquals(
        LocalTime.parse("09:15:00.123456"),
        ((Object[]) array.getArray(Collections.singletonMap("TIME", LocalTime.class)))[0]);
    assertEquals("[\"09:15:00.123456\",null,\"00:00:00\"]", array.toString());
    DatabricksMap<String, Object> map =
        parser.parseJsonStringToDbMap(
            "[{\"key\":\"a\",\"value\":\"09:15:00.123456\"},{\"key\":\"b\",\"value\":null}]",
            "MAP<STRING,TIME(6)>");
    assertInstanceOf(Time.class, map.get("a"));
    assertEquals("{\"a\":\"09:15:00.123456\",\"b\":null}", map.toString());
    DatabricksStruct struct =
        parser.parseJsonStringToDbStruct(
            "{\"at\":\"09:15:00.123456\",\"inner\":{\"at\":\"23:59:59.999999\"}}",
            "STRUCT<at:TIME(6),inner:STRUCT<at:TIME(6)>>");
    assertInstanceOf(Time.class, struct.getAttributes()[0]);
    assertEquals(
        LocalTime.parse("09:15:00.123456"),
        struct.getAttributes(Collections.singletonMap("TIME", LocalTime.class))[0]);
    assertEquals(
        "{\"at\":\"09:15:00.123456\",\"inner\":{\"at\":\"23:59:59.999999\"}}", struct.toString());
  }

  static Stream<Arguments> containerMutations() {
    return Stream.of(
        Arguments.of(Time.valueOf("12:34:56"), "12:34:56"),
        Arguments.of("not a time", "not a time"));
  }

  /**
   * Containers render their current values, not the parsed TIME text. A Time replacement is applied
   * to the struct in place, through the Time that getAttributes() returns.
   */
  @ParameterizedTest
  @MethodSource("containerMutations")
  void mutatedContainersRenderTheirCurrentValues(Object replacement, String text) throws Exception {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    Map<String, Class<?>> localTimes = Collections.singletonMap("TIME", LocalTime.class);
    DatabricksArray array =
        parser.parseJsonStringToDbArray("[\"09:15:00.123456\"]", "ARRAY<TIME(6)>");
    ((Object[]) array.getArray())[0] = replacement;
    assertEquals("[\"" + text + "\"]", array.toString());
    DatabricksStruct struct =
        parser.parseJsonStringToDbStruct("{\"at\":\"09:15:00.123456\"}", "STRUCT<at:TIME(6)>");
    if (replacement instanceof Time) {
      ((Time) struct.getAttributes()[0]).setTime(((Time) replacement).getTime());
    } else {
      struct.getAttributes()[0] = replacement;
    }
    assertEquals("{\"at\":\"" + text + "\"}", struct.toString());
    DatabricksMap<String, Object> map =
        parser.parseJsonStringToDbMap("{\"a\":\"09:15:00.123456\"}", "MAP<STRING,TIME(6)>");
    map.put("a", replacement);
    assertEquals("{\"a\":\"" + text + "\"}", map.toString());
    if (replacement instanceof Time) {
      assertEquals(LocalTime.parse(text), ((Object[]) array.getArray(localTimes))[0]);
      assertEquals(LocalTime.parse(text), struct.getAttributes(localTimes)[0]);
    }
  }

  @Test
  void scalarAndNullArrowValues() throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        BigIntVector vector = new BigIntVector("time", allocator)) {
      vector.allocateNew(3);
      vector.setSafe(0, 33300123456000L);
      vector.setSafe(1, 0L);
      vector.setNull(2);
      vector.setValueCount(3);
      assertEquals(
          LocalTime.parse("09:15:00.123456"),
          ArrowToJavaObjectConverter.convert(vector, 0, null, "TIME(6)", new ColumnInfo()));
      assertEquals(
          LocalTime.MIDNIGHT,
          ArrowToJavaObjectConverter.convert(
              vector, 1, ColumnInfoTypeName.STRING, "TIME(6)", new ColumnInfo()));
      assertNull(ArrowToJavaObjectConverter.convert(vector, 2, null, "TIME(6)", new ColumnInfo()));
    }
  }

  @Test
  void jdbcTimeSurfaces() throws Exception {
    Object exact = LocalTime.parse("09:15:00.123456");
    assertEquals(
        "09:15:00.123456",
        ConverterHelper.getConverterForColumnType(Types.TIME, "TIME").toString(exact));
    Time time = (Time) ConverterHelper.convertSqlTypeToJavaType(Types.TIME, exact);
    assertEquals("09:15:00", time.toString());
    assertEquals(123, Math.floorMod(time.getTime(), 1000));
    assertEquals(exact, JavaTimeConverter.convert(LocalTime.class, Types.TIME, "TIME", exact));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 3, 6, 7, 8, 9})
  void seaEmptyTimeMetadata(int precision) throws Exception {
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    String typeText = "TIME(" + precision + ")";
    ColumnInfo column = new ColumnInfo().setName("t").setTypeText(typeText);
    ResultManifest manifest =
        new ResultManifest()
            .setSchema(
                new ResultSchema().setColumnCount(1L).setColumns(Collections.singletonList(column)))
            .setTotalRowCount(0L);
    DatabricksResultSetMetaData metadata =
        new DatabricksResultSetMetaData(new StatementId("time"), manifest, false, context);
    assertEquals(Types.TIME, metadata.getColumnType(1));
    assertEquals("TIME", metadata.getColumnTypeName(1));
    assertEquals("java.sql.Time", metadata.getColumnClassName(1));
    assertEquals(precision, metadata.getScale(1));
    assertEquals(precision == 0 ? 8 : 9 + precision, metadata.getPrecision(1));
    assertEquals(precision == 0 ? 8 : 9 + precision, metadata.getColumnDisplaySize(1));
    assertEquals(
        Types.TIME,
        DatabricksTypeUtil.getColumnType(DatabricksTypeUtil.getColumnInfoType(typeText)));
  }

  @Test
  void nestedTimeText() throws Exception {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    assertEquals(
        "[\"09:15:30.5\",null]",
        parser.formatComplexTypeString("[\"09:15:30.5\",null]", "ARRAY", "ARRAY<TIME(6)>"));
    assertEquals(
        "{\"a\":\"09:15:30.5\",\"b\":null}",
        parser.formatComplexTypeString(
            "[{\"key\":\"a\",\"value\":\"09:15:30.5\"},{\"key\":\"b\",\"value\":null}]",
            "MAP",
            "MAP<STRING,TIME(6)>"));
    assertEquals(
        "{\"at\":\"09:15:30.5\",\"inner\":{\"at\":\"23:59:59.999999\"}}",
        parser.formatComplexTypeString(
            "{\"at\":\"09:15:30.5\",\"inner\":{\"at\":\"23:59:59.999999\"}}",
            "STRUCT",
            "STRUCT<at:TIME(6),inner:STRUCT<at:TIME(6)>>"));
  }

  /**
   * getTime(column, UTC Calendar) returns the clock of {@code getTimestamp(column)} as milliseconds
   * on 1970-01-01, in JVM zones ahead of, at and behind UTC. "text" rows are values without an
   * offset; "arrow" rows are TIMESTAMP values sent in a UTC session, and on Arrow the Timestamp's
   * fields hold the session wall clock, so those rows follow the same rule as text.
   *
   * <p>The rule: a value with milliseconds keeps its second when {@code getTimestamp(column)} is
   * dated after 1970-01-01 and its time of day is earlier than the JVM zone's UTC offset on
   * 1970-01-01, although its Time is then before the epoch. Values with milliseconds whose {@code
   * getTimestamp(column)} is before the epoch (such as 1970-01-01 00:30:00.123456 in Asia/Tokyo)
   * are still one second early in {@code TimestampConverter.toTime}; their rows expect that.
   */
  static Stream<Arguments> calendarTimes() {
    Map<String, String> epoch = new LinkedHashMap<>();
    epoch.put("UTC", "1970-01-01 00:00:00.123");
    epoch.put("Asia/Tokyo", "1970-01-01 09:00:00.123");
    epoch.put("America/Los_Angeles", "1969-12-31 16:00:00.123");
    List<Arguments> cases = new ArrayList<>();
    for (Map.Entry<String, String> zone : epoch.entrySet()) {
      for (String clock :
          Arrays.asList("00:00:00", "01:02:03.123", "00:30:00.5", "12:00:00.250", "23:59:59.999")) {
        cases.add(Arguments.of(zone.getKey(), "text", "TIME(6)", clock, 0));
      }
      for (String type : Arrays.asList("TIMESTAMP", "TIMESTAMP_NTZ")) {
        for (String clock : Arrays.asList("01:02:03.123", "00:30:00.5", "12:00:00.250")) {
          cases.add(Arguments.of(zone.getKey(), "text", type, "2024-01-02 " + clock, 0));
        }
        cases.add(Arguments.of(zone.getKey(), "text", type, zone.getValue(), 0));
      }
      for (String type : Arrays.asList("TIME(6)", "TIMESTAMP", "TIMESTAMP_NTZ")) {
        cases.add(Arguments.of(zone.getKey(), "text", type, null, 0));
      }
    }
    String[][] boundaries = {
      {"UTC", "1970-01-01 00:30:00.123456", "0"},
      {"UTC", "1969-12-31 23:30:00.123", "1000"},
      {"America/Los_Angeles", "1970-01-01 00:30:00.123456", "0"},
      {"Asia/Tokyo", "1970-01-01 00:30:00.123456", "1000"},
      {"Asia/Tokyo", "1970-01-01 08:59:59.123", "1000"},
      {"Asia/Tokyo", "1970-01-02 00:30:00.123", "0"},
      // As Arrow TIMESTAMP this is 01:02:03.123Z, 10:02 in Tokyo; getTimestamp reads 01:02:03.123.
      {"Asia/Tokyo", "2024-01-02 01:02:03.123", "0"},
      // A fraction below one millisecond: getTime keeps no fraction, so this was never early.
      {"Asia/Tokyo", "2024-01-02 01:02:03.000456", "0"},
      {"Asia/Tokyo", "2024-01-02 12:00:00.250", "0"},
      // UTC-10:40 on 1970-01-01, so values after 1970 are never early there.
      {"Pacific/Kiritimati", "2024-01-02 01:02:03.123", "0"}
    };
    for (String[] row : boundaries) {
      int early = Integer.parseInt(row[2]);
      cases.add(Arguments.of(row[0], "arrow", "TIMESTAMP", row[1], early));
      cases.add(Arguments.of(row[0], "text", "TIMESTAMP_NTZ", row[1], early));
    }
    cases.add(Arguments.of("UTC", "arrow", "TIMESTAMP", null, 0));
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2} {3} early={4}")
  @MethodSource("calendarTimes")
  void getTimeWithCalendarKeepsMilliseconds(
      String zone, String source, String type, String value, int early) throws Exception {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      try (DatabricksResultSet result =
          source.equals("arrow")
              ? TimeFixtures.arrowTimestampResult("Etc/UTC", value)
              : TimeFixtures.inlineResult(type, value, false, false)) {
        assertTrue(result.next());
        Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        long unchanged = calendar.getTimeInMillis();
        if (value == null) {
          assertNull(result.getTime(1, calendar));
          assertNull(result.getTime("clock", calendar));
        } else {
          String clock = value.substring(value.indexOf(' ') + 1);
          long expected = LocalTime.parse(clock).toNanoOfDay() / 1_000_000 - early;
          assertEquals(expected, result.getTime(1, calendar).getTime());
          assertEquals(expected, result.getTime("clock", calendar).getTime());
        }
        assertEquals(unchanged, calendar.getTimeInMillis());
      }
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @Test
  void nestedArrowFieldsUseTheirOwnTimeUnits() throws Exception {
    Field key =
        new Field("key", FieldType.nullable(new ArrowType.Time(TimeUnit.MICROSECOND, 64)), null);
    Field at =
        new Field("at", FieldType.nullable(new ArrowType.Time(TimeUnit.MILLISECOND, 32)), null);
    Field element =
        new Field("element", FieldType.nullable(new ArrowType.Time(TimeUnit.SECOND, 32)), null);
    Field array =
        new Field(
            "array",
            FieldType.nullable(ArrowType.List.INSTANCE),
            Collections.singletonList(element));
    Field value =
        new Field("value", FieldType.nullable(ArrowType.Struct.INSTANCE), Arrays.asList(at, array));
    Field entries =
        new Field(
            "entries", FieldType.nullable(ArrowType.Struct.INSTANCE), Arrays.asList(key, value));
    Field map =
        new Field(
            "map",
            FieldType.nullable(new ArrowType.Map(false)),
            Collections.singletonList(entries));
    ComplexDataTypeParser parser = new ComplexDataTypeParser(true, null, map);
    String metadata = "MAP<TIME(6),STRUCT<at:TIME(3),array:ARRAY<TIME(0)>>>";
    String json =
        "[{\"key\":3723000100,\"value\":{\"at\":33300123,\"array\":[33300]}},"
            + "{\"key\":3723000200,\"value\":{\"at\":33300123,\"array\":[33300]}}]";
    String expected =
        "{\"01:02:03.0001\":{\"at\":\"09:15:00.123\",\"array\":[\"09:15:00\"]},"
            + "\"01:02:03.0002\":{\"at\":\"09:15:00.123\",\"array\":[\"09:15:00\"]}}";
    assertEquals(expected, parser.formatComplexTypeString(json, "MAP", metadata));
    DatabricksMap<?, ?> decoded = parser.parseJsonStringToDbMap(json, metadata);
    assertEquals(2, decoded.size());
    assertEquals(expected, decoded.toString());
  }

  @Test
  void nestedArrowVectorUsesChildTimeUnit() throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        ListVector vector = ListVector.empty("times", allocator)) {
      TimeMicroVector child =
          (TimeMicroVector)
              vector
                  .addOrGetVector(FieldType.nullable(new ArrowType.Time(TimeUnit.MICROSECOND, 64)))
                  .getVector();
      vector.allocateNew();
      vector.startNewValue(0);
      child.setSafe(0, 33300123456L);
      vector.endValue(0, 1);
      vector.setValueCount(1);
      Object result =
          ArrowToJavaObjectConverter.convert(
              vector, 0, ColumnInfoTypeName.ARRAY, "ARRAY<TIME(6)>", new ColumnInfo());
      assertEquals("[\"09:15:00.123456\"]", result.toString());
    }
  }

  @Test
  void timeMapKeysKeepDistinctFractions() throws Exception {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    String json =
        "[{\"key\":\"01:02:03.0001\",\"value\":1},{\"key\":\"01:02:03.0002\",\"value\":2}]";
    String expected = "{\"01:02:03.0001\":1,\"01:02:03.0002\":2}";
    DatabricksMap<?, ?> map = parser.parseJsonStringToDbMap(json, "MAP<TIME(6),INT>");
    assertEquals(2, map.size());
    assertEquals(expected, map.toString());
    assertEquals(expected, parser.formatComplexTypeString(json, "MAP", "MAP<TIME(6),INT>"));
    for (boolean complex : new boolean[] {false, true}) {
      ColumnInfo column =
          new ColumnInfo()
              .setName("clocks")
              .setTypeName(ColumnInfoTypeName.MAP)
              .setTypeText("MAP<TIME(6),INT>");
      IExecutionResult execution = mock(IExecutionResult.class);
      when(execution.getObject(0))
          .thenReturn(
              complex ? map : parser.formatComplexTypeString(json, "MAP", "MAP<TIME(6),INT>"));
      try (DatabricksResultSet result = TimeFixtures.executionResult(column, execution, complex)) {
        assertEquals(expected, result.getString(1));
        assertEquals(expected, result.getString("clocks"));
        if (complex) assertEquals(2, ((Map<?, ?>) result.getObject(1)).size());
      }
    }
  }

  @Test
  void describeAndArrayMetadataKeepTimePrecision() throws Exception {
    DatabricksResultSetMetaData describe =
        new DatabricksResultSetMetaData(
            new StatementId("time-describe"),
            Collections.singletonList("clock"),
            Collections.singletonList("time(6)"),
            mock(IDatabricksConnectionContext.class));
    assertTimeMetadata(describe, 1);
    DatabricksArray array =
        new ComplexDataTypeParser()
            .parseJsonStringToDbArray("[\"09:15:00.123456\"]", "ARRAY<TIME(6)>");
    try (ResultSet result = array.getResultSet()) {
      assertTimeMetadata(result.getMetaData(), 2);
    }
  }

  private static void assertTimeMetadata(ResultSetMetaData metadata, int column) throws Exception {
    assertEquals(Types.TIME, metadata.getColumnType(column));
    assertEquals("java.sql.Time", metadata.getColumnClassName(column));
    assertEquals(15, metadata.getPrecision(column));
    assertEquals(6, metadata.getScale(column));
    assertEquals(15, metadata.getColumnDisplaySize(column));
  }

  @Test
  void timestampConversionUsesEpochDateAndExactClock() throws Exception {
    Timestamp expected = Timestamp.valueOf("1970-01-01 09:15:00.123456");
    assertEquals(expected, new TimeConverter().toTimestamp(LocalTime.parse("09:15:00.123456")));
  }
}
