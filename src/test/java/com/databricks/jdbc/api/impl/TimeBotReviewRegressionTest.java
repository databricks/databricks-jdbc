package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;

import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalTime;
import java.util.Collections;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TimeBotReviewRegressionTest {
  @ParameterizedTest
  @ValueSource(strings = {"1", "\"invalid\"", "null", "[]", "{\"value\":\"09:15:00\"}"})
  void malformedTimeMapEntriesKeepParsingErrors(String entry) {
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
    DatabricksParsingException exception = assertThrows(DatabricksParsingException.class, parse);
    assertEquals("Failed to parse JSON map", exception.getMessage());
    assertEquals(DatabricksDriverErrorCode.JSON_PARSING_ERROR.name(), exception.getSQLState());
    assertEquals(1032, exception.getErrorCode());
  }

  @Test
  void explicitNullTimeMapKeysRemainValid() throws Exception {
    DatabricksMap<String, Object> values =
        new ComplexDataTypeParser()
            .parseJsonStringToDbMap(
                "[{\"key\":null,\"value\":\"09:15:00.123456\"}]", "MAP<STRING,TIME(6)>");
    assertInstanceOf(Time.class, values.get("null"));
    assertEquals("{\"null\":\"09:15:00.123456\"}", values.toString());
  }

  @ParameterizedTest
  @ValueSource(strings = {"put", "putAll", "entrySet", "replace", "compute"})
  void replacingTimeMapValuesWithEqualMillisecondsDropsExactSidecar(String operation)
      throws Exception {
    DatabricksMap<String, Object> map =
        new ComplexDataTypeParser()
            .parseJsonStringToDbMap(
                "{\"a\":\"09:15:00.123456\",\"b\":\"09:15:00.123789\"}", "MAP<STRING,TIME(6)>");
    assertEquals("{\"a\":\"09:15:00.123456\",\"b\":\"09:15:00.123789\"}", map.toString());
    Time replacement = new Time(((Time) map.get("a")).getTime());
    switch (operation) {
      case "put":
        map.put("a", replacement);
        break;
      case "putAll":
        map.putAll(Collections.singletonMap("a", replacement));
        break;
      case "entrySet":
        map.entrySet().iterator().next().setValue(replacement);
        break;
      case "replace":
        map.replace("a", replacement);
        break;
      case "compute":
        map.compute("a", (key, value) -> replacement);
        break;
      default:
        fail("Unexpected operation: " + operation);
    }
    assertSame(replacement, map.get("a"));
    assertEquals("{\"a\":\"09:15:00.123\",\"b\":\"09:15:00.123789\"}", map.toString());
  }

  @ParameterizedTest
  @ValueSource(ints = {6, 9})
  void arrayResultSetStringsKeepExactTimeAndFollowMutation(int precision) throws Exception {
    String fraction = precision == 6 ? "123456" : "123456789";
    String lastFraction = precision == 6 ? "999999" : "999999999";
    DatabricksArray array =
        new ComplexDataTypeParser()
            .parseJsonStringToDbArray(
                "[\"09:15:00."
                    + fraction
                    + "\",null,\"00:00:00\",\"23:59:59."
                    + lastFraction
                    + "\"]",
                "ARRAY<TIME(" + precision + ")>");
    try (ResultSet result = array.getResultSet()) {
      assertTrue(result.next());
      assertEquals("09:15:00." + fraction, result.getString(2));
      assertExactArrayTimeGetters(result, "09:15:00." + fraction);
      assertEquals(result.getString(2), result.getString("VALUE"));
      assertFalse(result.wasNull());
      assertInstanceOf(Time.class, result.getObject(2));
      assertEquals(123, Math.floorMod(result.getTime(2).getTime(), 1000L));
      assertEquals(123, Math.floorMod(((Time) result.getObject(2)).getTime(), 1000L));
      assertEquals(result.getTime(2), result.getObject(2, Time.class));
      ((Time) ((Object[]) array.getArray())[0]).setTime(Time.valueOf("12:34:56").getTime());
      assertEquals("12:34:56", result.getString(2));
      assertExactArrayTimeGetters(result, "12:34:56");
      assertEquals(LocalTime.of(12, 34, 56), result.getObject(2, LocalTime.class));
      assertTrue(result.next());
      assertNull(result.getString(2));
      assertTrue(result.wasNull());
      assertExactArrayTimeGetters(result, null);
      assertNull(result.getTime(2));
      assertNull(result.getObject(2));
      assertTrue(result.next());
      assertEquals("00:00:00", result.getString(2));
      assertExactArrayTimeGetters(result, "00:00:00");
      assertFalse(result.wasNull());
      assertTrue(result.next());
      assertEquals("23:59:59." + lastFraction, result.getString(2));
      assertExactArrayTimeGetters(result, "23:59:59." + lastFraction);
      assertFalse(result.next());
    }
    try (ResultSet result =
        array.getResultSet(4, 1, Collections.singletonMap("TIME", LocalTime.class))) {
      assertTrue(result.next());
      assertEquals(4L, result.getLong(1));
      assertEquals("23:59:59." + lastFraction, result.getString(2));
      assertEquals(LocalTime.parse("23:59:59." + lastFraction), result.getObject(2));
      assertExactArrayTimeGetters(result, "23:59:59." + lastFraction);
    }
  }

  private static void assertExactArrayTimeGetters(ResultSet result, String clock) throws Exception {
    Timestamp timestamp = clock == null ? null : Timestamp.valueOf("1970-01-01 " + clock);
    assertAll(
        () -> assertEquals(clock, result.getObject(2, String.class)),
        () -> assertEquals(clock, result.getObject("VALUE", String.class)),
        () ->
            assertEquals(
                clock, result.getObject(2, Collections.singletonMap("TIME", String.class))),
        () ->
            assertEquals(
                clock, result.getObject("VALUE", Collections.singletonMap("TIME", String.class))),
        () -> assertEquals(timestamp, result.getTimestamp(2)),
        () -> assertEquals(timestamp, result.getTimestamp("VALUE")),
        () -> assertEquals(timestamp, result.getObject(2, Timestamp.class)),
        () ->
            assertEquals(
                timestamp, result.getObject(2, Collections.singletonMap("TIME", Timestamp.class))),
        () -> assertEquals(clock, read(result.getCharacterStream(2))),
        () -> assertEquals(clock, read(result.getCharacterStream("VALUE"))),
        () -> assertEquals(clock, read(result.getAsciiStream(2))),
        () -> assertEquals(clock, read(result.getAsciiStream("VALUE"))),
        () -> assertEquals(clock, read(result.getUnicodeStream(2))),
        () -> assertEquals(clock, read(result.getUnicodeStream("VALUE"))));
    assertEquals(clock == null, result.wasNull());
    assertAll(
        () -> assertThrows(SQLFeatureNotSupportedException.class, () -> result.getNString(2)),
        () -> assertThrows(SQLFeatureNotSupportedException.class, () -> result.getNString("VALUE")),
        () ->
            assertThrows(
                SQLFeatureNotSupportedException.class, () -> result.getNCharacterStream(2)),
        () ->
            assertThrows(
                SQLFeatureNotSupportedException.class, () -> result.getNCharacterStream("VALUE")));
  }

  private static String read(InputStream input) throws Exception {
    return input == null ? null : read(new InputStreamReader(input, StandardCharsets.UTF_8));
  }

  private static String read(Reader reader) throws Exception {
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

  @Test
  void supportedTimeTypeMapsConvertNonNullValues() throws Exception {
    for (boolean complex : new boolean[] {false, true}) {
      try (DatabricksResultSet result =
          TimeRoundTwoRegressionTest.inlineResult("TIME(6)", "09:15:00.123456", false, complex)) {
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
          TimeRoundTwoRegressionTest.inlineResult("TIME(6)", null, false, complex)) {
        assertTrue(result.next());
        assertNull(result.getObject(1, Collections.singletonMap("TIME", Time.class)));
        assertTrue(result.wasNull());
        assertNull(result.getObject(1, Collections.singletonMap("TIME", String.class)));
        assertTrue(result.wasNull());
      }
    }
  }
}
