package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;

import com.databricks.jdbc.api.impl.converters.ArrowToJavaObjectConverter;
import com.databricks.jdbc.api.impl.converters.JavaTimeConverter;
import com.databricks.jdbc.api.impl.converters.WKTConverter;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.impl.UnionMapWriter;
import org.apache.arrow.vector.complex.writer.VarCharWriter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class ComplexDataTypeParserTest {

  private ComplexDataTypeParser parser;

  @BeforeEach
  void setUp() {
    parser = new ComplexDataTypeParser();
  }

  @Test
  void testParseJsonStringToDbArray_valid() throws DatabricksParsingException {
    String json = "[1,2,3]";

    DatabricksArray dbArray = parser.parseJsonStringToDbArray(json, "ARRAY<INT>");
    assertNotNull(dbArray);

    try {
      Object[] elements = (Object[]) dbArray.getArray();
      assertEquals(3, elements.length);
      assertEquals(1, elements[0]);
      assertEquals(2, elements[1]);
      assertEquals(3, elements[2]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testParseJsonStringToDbArray_baseTypeDescribesElements() throws Exception {
    // {array metadata, JSON value, expected getBaseTypeName(), expected getBaseType()}
    Object[][] cases = {
      {"ARRAY<MAP<STRING,INT>>", "[{\"a\":1}]", "MAP<STRING,INT>", Types.OTHER},
      {"ARRAY<TINYINT>", "[1]", "TINYINT", Types.TINYINT},
      {"ARRAY<TIMESTAMP_NTZ>", "[\"2023-10-05 15:20:30\"]", "TIMESTAMP_NTZ", Types.TIMESTAMP},
      {
        "ARRAY<INTERVAL DAY TO SECOND>",
        "[\"1 02:03:04.000000000\"]",
        "INTERVAL DAY TO SECOND",
        Types.VARCHAR
      },
      {"ARRAY<VOID>", "[null]", "VOID", Types.VARCHAR},
      {"ARRAY<VARIANT>", "[\"{\\\"k\\\":1}\"]", "VARIANT", Types.OTHER},
      {"ARRAY<GEOMETRY(ANY)>", "[null]", "GEOMETRY(ANY)", Types.OTHER},
      {"ARRAY<STRING COLLATE UTF8_LCASE>", "[\"a\"]", "STRING COLLATE UTF8_LCASE", Types.VARCHAR},
      {"ARRAY<DECIMAL(10,2)>", "[\"1.25\"]", "DECIMAL(10,2)", Types.DECIMAL},
      {"ARRAY<INT NOT NULL>", "[1]", "INT", Types.INTEGER},
    };
    for (Object[] c : cases) {
      String metadata = (String) c[0];
      DatabricksArray dbArray = parser.parseJsonStringToDbArray((String) c[1], metadata);
      assertEquals(c[2], dbArray.getBaseTypeName(), metadata);
      assertEquals(c[3], dbArray.getBaseType(), metadata);
    }
  }

  @Test
  void testParseJsonStringToDbArray_invalidJson() {
    String invalidJson = "[1, 2"; // missing bracket
    Exception ex =
        assertThrows(
            DatabricksParsingException.class,
            () -> parser.parseJsonStringToDbArray(invalidJson, "ARRAY<INT>"));
    assertTrue(ex.getMessage().contains("Failed to parse JSON array from"));
  }

  @Test
  void testParseJsonStringToDbMap_valid() throws DatabricksParsingException {

    String json = "{\"k1\":100, \"k2\":200}";

    DatabricksMap<String, Object> dbMap = parser.parseJsonStringToDbMap(json, "MAP<STRING,INT>");
    assertNotNull(dbMap);
    assertEquals(2, dbMap.size());
    assertEquals(100, dbMap.get("k1"));
    assertEquals(200, dbMap.get("k2"));
  }

  @Test
  void testParseJsonStringToDbMap_invalidJson() {
    String invalidJson = "{\"k1\":100";
    Exception ex =
        assertThrows(
            DatabricksParsingException.class,
            () -> parser.parseJsonStringToDbMap(invalidJson, "MAP<STRING,INT>"));
    assertTrue(ex.getMessage().contains("Failed to parse JSON map from"));
  }

  @Test
  void testParseJsonStringToDbStruct_valid() throws DatabricksParsingException {
    String json = "{\"name\":\"Alice\", \"age\":30}";

    DatabricksStruct dbStruct =
        parser.parseJsonStringToDbStruct(json, "STRUCT<name:STRING,age:INT>");
    assertNotNull(dbStruct);

    try {
      Object[] attrs = dbStruct.getAttributes();
      // Typically the order is [name, age]
      assertEquals(2, attrs.length);
      assertEquals("Alice", attrs[0]);
      assertEquals(30, attrs[1]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testParseJsonStringToDbStruct_invalidJson() {
    String invalidJson = "{\"name\":\"Alice\""; // missing brace
    Exception ex =
        assertThrows(
            DatabricksParsingException.class,
            () -> parser.parseJsonStringToDbStruct(invalidJson, "STRUCT<name:STRING,age:INT>"));
    assertTrue(ex.getMessage().contains("Failed to parse JSON struct from"));
  }

  @Test
  void testComplexPrimitiveConversions() throws DatabricksParsingException {
    // We'll parse a small JSON struct that includes DECIMAL, DATE, TIME, TIMESTAMP, etc.
    String json =
        "{"
            + "\"dec\":\"123.45\","
            + "\"dt\":\"2023-10-05\","
            + "\"tm\":\"12:34:56\","
            + "\"ts\":\"2023-10-05 15:20:30\""
            + "}";

    DatabricksStruct dbStruct =
        parser.parseJsonStringToDbStruct(json, "STRUCT<dec:DECIMAL,dt:DATE,tm:TIME,ts:TIMESTAMP>");
    assertNotNull(dbStruct);

    try {
      Object[] attrs = dbStruct.getAttributes();
      assertEquals(4, attrs.length);

      // decimal => BigDecimal("123.45")
      assertEquals("123.45", attrs[0].toString());
      // date => 2023-10-05
      assertEquals(Date.valueOf("2023-10-05"), attrs[1]);
      // time => 12:34:56
      assertEquals(Time.valueOf("12:34:56"), attrs[2]);
      // timestamp => 2023-10-05 15:20:30
      assertEquals(Timestamp.valueOf("2023-10-05 15:20:30"), attrs[3]);

    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testComplexPrimitiveTimestampWithOffset() throws DatabricksParsingException {
    String json = "{\"ts\":\"2025-03-18T12:08:31.552223-07:00\"}";

    DatabricksStruct dbStruct = parser.parseJsonStringToDbStruct(json, "STRUCT<ts:TIMESTAMP>");
    assertNotNull(dbStruct);

    try {
      Object[] attrs = dbStruct.getAttributes();
      assertEquals(1, attrs.length);
      Timestamp ts = (Timestamp) attrs[0];
      assertNotNull(ts);
      // TimestampConverter converts offset timestamps to local time, ignoring the offset
      // Verify the local datetime components instead of epoch millis to avoid timezone issues
      assertEquals("2025-03-18 12:08:31.552223", ts.toString());
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testDateAsEpochDayInStruct() throws DatabricksParsingException {
    // Reproduces GitHub issue #1247: Date fields within ARRAY<STRUCT> are serialized
    // as epoch day integers instead of ISO-8601 strings when coming from Arrow.
    // Arrow's getObject() on nested types returns epoch day integers for DATE fields.
    // 20487 = epoch day for 2026-02-03
    String json = "[{\"event_date\":20487}]";

    DatabricksArray dbArray =
        parser.parseJsonStringToDbArray(json, "ARRAY<STRUCT<event_date:DATE>>");
    assertNotNull(dbArray);

    try {
      Object[] elements = (Object[]) dbArray.getArray();
      assertEquals(1, elements.length);
      DatabricksStruct struct = (DatabricksStruct) elements[0];
      Object[] attrs = struct.getAttributes();
      assertEquals(1, attrs.length);
      assertEquals(Date.valueOf("2026-02-03"), attrs[0]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testDateAsEpochDayInArray() throws DatabricksParsingException {
    // DATE inside a plain ARRAY — Arrow returns epoch day integers
    String json = "[20487, 20488]";

    DatabricksArray dbArray = parser.parseJsonStringToDbArray(json, "ARRAY<DATE>");
    assertNotNull(dbArray);

    try {
      Object[] elements = (Object[]) dbArray.getArray();
      assertEquals(2, elements.length);
      assertEquals(Date.valueOf("2026-02-03"), elements[0]);
      assertEquals(Date.valueOf("2026-02-04"), elements[1]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testDateAsEpochDayInMap() throws DatabricksParsingException {
    // DATE as value in a MAP — Arrow returns epoch day integers
    String json = "{\"key1\":20487, \"key2\":20488}";

    DatabricksMap<String, Object> dbMap = parser.parseJsonStringToDbMap(json, "MAP<STRING,DATE>");
    assertNotNull(dbMap);

    assertEquals(Date.valueOf("2026-02-03"), dbMap.get("key1"));
    assertEquals(Date.valueOf("2026-02-04"), dbMap.get("key2"));
  }

  @Test
  void testInvalidDateStringInStructThrowsOriginalException() {
    // Non-numeric invalid date string should throw IllegalArgumentException, not
    // NumberFormatException
    String json = "[{\"event_date\":\"2026/02/03\"}]";

    assertThrows(
        IllegalArgumentException.class,
        () -> parser.parseJsonStringToDbArray(json, "ARRAY<STRUCT<event_date:DATE>>"));
  }

  @Test
  void testDateAsStringInStruct() throws DatabricksParsingException {
    // Ensure ISO-8601 date strings still work in nested structs
    String json = "[{\"event_date\":\"2026-02-03\"}]";

    DatabricksArray dbArray =
        parser.parseJsonStringToDbArray(json, "ARRAY<STRUCT<event_date:DATE>>");
    assertNotNull(dbArray);

    try {
      Object[] elements = (Object[]) dbArray.getArray();
      assertEquals(1, elements.length);
      DatabricksStruct struct = (DatabricksStruct) elements[0];
      Object[] attrs = struct.getAttributes();
      assertEquals(1, attrs.length);
      assertEquals(Date.valueOf("2026-02-03"), attrs[0]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testTimestampAsEpochMicrosInStruct() throws DatabricksParsingException {
    // TIMESTAMP inside STRUCT — Arrow serializes as epoch microseconds
    // 1696519230000000 micros represents the UTC wall-clock value 2023-10-05 15:20:30.
    String json = "{\"ts\":1696519230000000}";

    DatabricksStruct dbStruct = parser.parseJsonStringToDbStruct(json, "STRUCT<ts:TIMESTAMP>");
    assertNotNull(dbStruct);

    try {
      Object[] attrs = dbStruct.getAttributes();
      assertEquals(1, attrs.length);
      assertInstanceOf(Timestamp.class, attrs[0]);
      Timestamp ts = (Timestamp) attrs[0];
      assertEquals(Timestamp.valueOf("2023-10-05 15:20:30"), ts);
      assertEquals(0, ts.getNanos() % 1_000_000); // no sub-millisecond component
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testTimestampAsEpochMicrosInArray() throws DatabricksParsingException {
    // TIMESTAMP inside plain ARRAY — Arrow serializes as epoch microseconds
    String json = "[1696519230000000]";

    DatabricksArray dbArray = parser.parseJsonStringToDbArray(json, "ARRAY<TIMESTAMP>");
    assertNotNull(dbArray);

    try {
      Object[] elements = (Object[]) dbArray.getArray();
      assertEquals(1, elements.length);
      assertInstanceOf(Timestamp.class, elements[0]);
      Timestamp ts = (Timestamp) elements[0];
      assertEquals(Timestamp.valueOf("2023-10-05 15:20:30"), ts);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testTimestampAsEpochMicrosInMap() throws DatabricksParsingException {
    // TIMESTAMP as value in MAP — Arrow serializes as epoch microseconds
    String json = "{\"key1\":1696519230000000}";

    DatabricksMap<String, Object> dbMap =
        parser.parseJsonStringToDbMap(json, "MAP<STRING,TIMESTAMP>");
    assertNotNull(dbMap);

    Object val = dbMap.get("key1");
    assertInstanceOf(Timestamp.class, val);
    assertEquals(Timestamp.valueOf("2023-10-05 15:20:30"), val);
  }

  @Test
  void testTimestampNtzAsStringInStruct() throws DatabricksParsingException {
    // TIMESTAMP_NTZ with string format should be handled, not fall through to STRING
    String json = "{\"ts\":\"2023-10-05 15:20:30\"}";

    DatabricksStruct dbStruct = parser.parseJsonStringToDbStruct(json, "STRUCT<ts:TIMESTAMP_NTZ>");
    assertNotNull(dbStruct);

    try {
      Object[] attrs = dbStruct.getAttributes();
      assertEquals(1, attrs.length);
      assertInstanceOf(Timestamp.class, attrs[0]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testTimestampNtzAsArrayComponentsInStruct() throws DatabricksParsingException {
    // Server actually returns TIMESTAMP_NTZ as array of components: [year,month,day,hour,min,sec]
    // Confirmed via E2E: [{"event_ts_ntz":[2023,10,5,15,20,30]}]
    String json = "{\"ts_ntz\":[2023,10,5,15,20,30]}";

    DatabricksStruct dbStruct =
        parser.parseJsonStringToDbStruct(json, "STRUCT<ts_ntz:TIMESTAMP_NTZ>");
    assertNotNull(dbStruct);

    try {
      Object[] attrs = dbStruct.getAttributes();
      assertEquals(1, attrs.length);
      assertInstanceOf(Timestamp.class, attrs[0]);
      // TIMESTAMP_NTZ is timezone-independent — Timestamp.valueOf(LocalDateTime) is used,
      // so toLocalDateTime() gives back the exact components regardless of JVM timezone.
      Timestamp ts = (Timestamp) attrs[0];
      assertEquals(java.time.LocalDateTime.of(2023, 10, 5, 15, 20, 30), ts.toLocalDateTime());
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testBinaryAsBase64InStruct() throws DatabricksParsingException {
    // BINARY inside STRUCT — server returns base64-encoded strings
    // Confirmed via E2E: [{"bin_data":"QUJD"}] for CAST('ABC' AS BINARY)
    // "QUJD" is base64 for "ABC"
    String json = "{\"bin_data\":\"QUJD\"}";

    DatabricksStruct dbStruct = parser.parseJsonStringToDbStruct(json, "STRUCT<bin_data:BINARY>");
    assertNotNull(dbStruct);

    try {
      Object[] attrs = dbStruct.getAttributes();
      assertEquals(1, attrs.length);
      assertInstanceOf(byte[].class, attrs[0]);
      assertArrayEquals("ABC".getBytes(), (byte[]) attrs[0]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testBinaryAsBase64InArray() throws DatabricksParsingException {
    // BINARY inside ARRAY — server returns base64-encoded strings
    // Confirmed via E2E: ["QUJD","WFla"] for ARRAY(CAST('ABC' AS BINARY), CAST('XYZ' AS BINARY))
    String json = "[\"QUJD\",\"WFla\"]";

    DatabricksArray dbArray = parser.parseJsonStringToDbArray(json, "ARRAY<BINARY>");
    assertNotNull(dbArray);

    try {
      Object[] elements = (Object[]) dbArray.getArray();
      assertEquals(2, elements.length);
      assertInstanceOf(byte[].class, elements[0]);
      assertArrayEquals("ABC".getBytes(), (byte[]) elements[0]);
      assertArrayEquals("XYZ".getBytes(), (byte[]) elements[1]);
    } catch (Exception e) {
      fail("Should not throw: " + e.getMessage());
    }
  }

  @Test
  void testNativeGeospatialValuesInStruct() throws Exception {
    String json =
        "{\"geom\":"
            + nativeGeoJson(3857, "POINT(1 2)")
            + ",\"geog\":"
            + nativeGeoJson(4326, "POINT(3 4)")
            + "}";

    DatabricksStruct struct =
        parser.parseJsonStringToDbStruct(json, "STRUCT<geom:GEOMETRY(3857),geog:GEOGRAPHY(4326)>");
    Object[] attributes = struct.getAttributes();

    DatabricksGeometry geometry = assertInstanceOf(DatabricksGeometry.class, attributes[0]);
    assertEquals(3857, geometry.getSRID());
    assertEquals("POINT(1 2)", geometry.getWKT());
    DatabricksGeography geography = assertInstanceOf(DatabricksGeography.class, attributes[1]);
    assertEquals(4326, geography.getSRID());
    assertEquals("POINT(3 4)", geography.getWKT());
  }

  @Test
  void testNativeGeospatialValuesInArrayAndMap() throws Exception {
    DatabricksArray array =
        parser.parseJsonStringToDbArray(
            "[" + nativeGeoJson(4326, "POINT(1 2)") + ",null]", "ARRAY<GEOMETRY(ANY)>");
    Object[] elements = (Object[]) array.getArray();
    DatabricksGeometry geometry = assertInstanceOf(DatabricksGeometry.class, elements[0]);
    assertEquals(4326, geometry.getSRID());
    assertNull(elements[1]);

    DatabricksMap<String, Object> map =
        parser.parseJsonStringToDbMap(
            "{\"place\":" + nativeGeoJson(4269, "POINT(3 4)") + "}", "MAP<STRING,GEOGRAPHY(ANY)>");
    DatabricksGeography geography = assertInstanceOf(DatabricksGeography.class, map.get("place"));
    assertEquals(4269, geography.getSRID());
    assertEquals("POINT(3 4)", geography.getWKT());
  }

  @Test
  void testNativeGeospatialMapValueWithParameterizedDecimalKey() throws Exception {
    DatabricksMap<String, Object> map =
        parser.parseJsonStringToDbMap(
            "{\"1.25\":" + nativeGeoJson(3857, "POINT(1 2)") + "}",
            "MAP<DECIMAL(10,2),GEOMETRY(ANY)>");

    DatabricksGeometry geometry = assertInstanceOf(DatabricksGeometry.class, map.get("1.25"));
    assertEquals(3857, geometry.getSRID());
    assertEquals("POINT(1 2)", geometry.getWKT());
  }

  @Test
  void testNestedGeospatialStringMode() throws Exception {
    ComplexDataTypeParser stringParser = new ComplexDataTypeParser(false);
    DatabricksStruct struct =
        stringParser.parseJsonStringToDbStruct(
            "{\"geom\":" + nativeGeoJson(3857, "POINT(1 2)") + "}", "STRUCT<geom:GEOMETRY(3857)>");

    assertEquals("SRID=3857;POINT(1 2)", struct.getAttributes()[0]);
    assertEquals("{\"geom\":\"SRID=3857;POINT(1 2)\"}", struct.toString());
  }

  @Test
  void testNestedZeroSridGeospatialStringModeOmitsSrid() throws Exception {
    ComplexDataTypeParser stringParser = new ComplexDataTypeParser(false);
    DatabricksStruct struct =
        stringParser.parseJsonStringToDbStruct(
            "{\"geom\":" + nativeGeoJson(0, "POINT(5 5)") + "}", "STRUCT<geom:GEOMETRY(ANY)>");

    assertEquals("POINT(5 5)", struct.getAttributes()[0]);
    assertEquals("{\"geom\":\"POINT(5 5)\"}", struct.toString());
  }

  @Test
  void testNestedGeospatialExistingEwktPath() throws Exception {
    DatabricksArray array =
        parser.parseJsonStringToDbArray("[\"SRID=4326;POINT(1 2)\"]", "ARRAY<GEOGRAPHY(4326)>");

    DatabricksGeography geography =
        assertInstanceOf(DatabricksGeography.class, ((Object[]) array.getArray())[0]);
    assertEquals(4326, geography.getSRID());
    assertEquals("POINT(1 2)", geography.getWKT());
  }

  @Test
  void testMalformedNestedGeospatialValueUsesInvalidState() {
    DatabricksParsingException exception =
        assertThrows(
            DatabricksParsingException.class,
            () ->
                parser.parseJsonStringToDbStruct(
                    "{\"geom\":{\"srid\":4326}}", "STRUCT<geom:GEOMETRY(4326)>"));

    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), exception.getSQLState());
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.getCode(), exception.getErrorCode());
  }

  private static String nativeGeoJson(int srid, String wkt) throws Exception {
    String encodedWkb = Base64.getEncoder().encodeToString(WKTConverter.toWKB(wkt));
    return String.format("{\"srid\":%d,\"wkb\":\"%s\"}", srid, encodedWkb);
  }

  @Test
  void testFormatGeospatialComplexTypeStringPreservesNestedValues() throws Exception {
    ComplexDataTypeParser stringParser = new ComplexDataTypeParser(false);
    String metadata =
        "STRUCT<items:ARRAY<STRUCT<geom:GEOMETRY(4326),blob:BINARY>>,"
            + "by_name:MAP<STRING,BINARY>,label:STRING>";
    String json =
        "{\"items\":[{\"geom\":"
            + nativeGeoJson(4326, "POINT(1 2)")
            + ",\"blob\":\"QUJD\"}],\"by_name\":{\"raw\":\"WFla\"},"
            + "\"label\":\"quote\\\" and slash\\\\\"}";

    assertEquals(
        "{\"items\":[{\"geom\":\"SRID=4326;POINT(1 2)\",\"blob\":\"QUJD\"}],"
            + "\"by_name\":{\"raw\":\"WFla\"},\"label\":\"quote\\\" and slash\\\\\"}",
        stringParser.formatGeospatialComplexTypeString(json, "STRUCT", metadata));
  }

  @Test
  void testFormatGeospatialComplexTypeStringPreservesNonStringMapKeyFormatting() throws Exception {
    ComplexDataTypeParser stringParser = new ComplexDataTypeParser(false);
    String metadata = "MAP<DECIMAL(10,2),GEOMETRY(ANY)>";
    String json = "[{\"key\":1.25,\"value\":" + nativeGeoJson(4326, "POINT(1 2)") + "}]";

    assertEquals(
        "{1.25:\"SRID=4326;POINT(1 2)\"}",
        stringParser.formatGeospatialComplexTypeString(json, "MAP", metadata));
  }

  @Test
  void testFormatGeospatialComplexTypeStringPreservesRawNestedMapsAndNulls() throws Exception {
    String json =
        "{\"items\":[{\"key\":\"g\",\"value\":"
            + nativeGeoJson(0, "POINT(1 2)")
            + "},{\"key\":\"empty\",\"value\":null}],\"plain\":[{\"key\":\"n\",\"value\":1.20}]}";
    assertEquals(
        "{\"items\":[{\"key\":\"g\",\"value\":\"POINT(1 2)\"},{\"key\":\"empty\",\"value\":null}],"
            + "\"plain\":[{\"key\":\"n\",\"value\":1.20}]}",
        parser.formatGeospatialComplexTypeString(
            json,
            "STRUCT",
            "STRUCT<items:MAP<STRING,GEOGRAPHY(ANY)>,plain:MAP<STRING,DECIMAL(10,2)>>"));
  }

  @Test
  void testFormatComplexTypeString_withMapType() throws Exception {
    String jsonString = "[{\"key\":1,\"value\":2},{\"key\":3,\"value\":4}]";
    String expected = "{1:2,3:4}";

    String result = parser.formatComplexTypeString(jsonString, "MAP", "MAP<INT,INT>");
    assertEquals(expected, result);
  }

  @Test
  void testComplexJsonRetainsSchemaDefinedNullFieldsWithoutCoercingSiblings() throws Exception {
    String metadata =
        "STRUCT<g:GEOMETRY(0),amount:DECIMAL(10,3),missing:STRING,"
            + "arr:ARRAY<STRUCT<n:INT>>,map:MAP<STRING,STRUCT<n:INT>>,"
            + "null_array:ARRAY<INT>,null_struct:STRUCT<n:INT>>";
    String json =
        "{\"g\":\"POINT(1 2)\",\"amount\":1.230,\"arr\":[{},null],"
            + "\"map\":[{\"key\":\"item\",\"value\":{}}]}";
    for (String formatted :
        List.of(
            parser.formatComplexTypeString(json, "STRUCT", metadata),
            parser.formatGeospatialComplexTypeString(json, "STRUCT", metadata))) {
      JsonNode node = new ObjectMapper().readTree(formatted);
      assertTrue(node.get("missing").isNull());
      assertTrue(node.get("null_array").isNull());
      assertTrue(node.get("null_struct").isNull());
      assertTrue(node.get("arr").get(0).get("n").isNull());
      assertTrue(node.get("arr").get(1).isNull());
      assertTrue(node.get("map").get(0).get("value").get("n").isNull());
      assertTrue(node.get("amount").isNumber());
      assertTrue(formatted.contains("1.230"));
      assertEquals("POINT(1 2)", node.get("g").asText());
    }
  }

  @Test
  void testFormatMapStringWithParameterizedDecimalKeyAndStringValue() {
    String result =
        parser.formatMapString("[{\"key\":1.25,\"value\":\"place\"}]", "MAP<DECIMAL(10,2),STRING>");

    assertEquals("{1.25:\"place\"}", result);
  }

  @Test
  void testFormatComplexTypeString_withNonMapType() throws Exception {
    String jsonString = "[1,2,3]";

    String result = parser.formatComplexTypeString(jsonString, "ARRAY", "ARRAY<INT>");
    assertEquals(jsonString, result);
  }

  @Test
  void testFormatMapString_withIntKeyAndValue() throws DatabricksParsingException {
    String jsonString = "[{\"key\":1,\"value\":2},{\"key\":3,\"value\":4}]";
    String expected = "{1:2,3:4}";

    String result = parser.formatMapString(jsonString, "MAP<INT,INT>");
    assertEquals(expected, result);
  }

  @Test
  void testFormatMapString_withStringKeyAndValue() throws DatabricksParsingException {
    String jsonString = "[{\"key\":\"a\",\"value\":\"b\"},{\"key\":\"c\",\"value\":\"d\"}]";
    String expected = "{\"a\":\"b\",\"c\":\"d\"}";

    String result = parser.formatMapString(jsonString, "MAP<STRING,STRING>");
    assertEquals(expected, result);
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"", "\\", "\t", "\n", "\r", "\b", "\f", "", "plain", "é/中文"})
  void testFormatMapString_escapesStringKeys(String characters) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    String key = "key" + characters;
    String jsonString =
        mapper
            .createArrayNode()
            .add(mapper.createObjectNode().put("key", key).put("value", "value"))
            .toString();

    String result = parser.formatComplexTypeString(jsonString, "MAP", "MAP<STRING,STRING>");

    assertEquals(mapper.createObjectNode().put(key, "value").toString(), result);
    assertEquals("value", mapper.readTree(result).get(key).asText());
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"", "\\", "\t", "\n", "\r", "\b", "\f", "", "plain", "é/中文"})
  void testFormatMapString_escapesStringValues(String characters) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    String value = "value" + characters;
    String jsonString =
        mapper
            .createArrayNode()
            .add(mapper.createObjectNode().put("key", "key").put("value", value))
            .toString();

    String result = parser.formatComplexTypeString(jsonString, "MAP", "MAP<STRING,STRING>");

    assertEquals(mapper.createObjectNode().put("key", value).toString(), result);
    assertEquals(value, mapper.readTree(result).get("key").asText());
  }

  @Test
  void testFormatMapString_matchesJacksonForEveryAsciiCharacter() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    List<Integer> codePoints = new ArrayList<>(Arrays.asList(0xE9, 0x2028, 0x1F600));
    for (int c = 0; c < 0x80; c++) {
      codePoints.add(c);
    }
    for (int codePoint : codePoints) {
      String text = "a" + new String(Character.toChars(codePoint)) + "b";
      String jsonString =
          mapper
              .createArrayNode()
              .add(mapper.createObjectNode().put("key", text).put("value", text))
              .toString();

      String result = parser.formatComplexTypeString(jsonString, "MAP", "MAP<STRING,STRING>");

      assertEquals(mapper.createObjectNode().put(text, text).toString(), result);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"[{\"key\":\"a\tb\",\"value\":\"v\"}]", "[{'key':'a\"b','value':'v'}]"})
  void testFormatMapString_nonStrictJsonInputIsReturnedUnchanged(String jsonString) {
    // The no-backslash fast path relies on strict parsing: no raw control characters and no
    // single-quoted strings that could hold an unescaped '"'.
    assertEquals(
        jsonString, parser.formatComplexTypeString(jsonString, "MAP", "MAP<STRING,STRING>"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "MAP<STRING COLLATE UTF8_LCASE,STRING COLLATE UTF8_LCASE>",
        "MAP<string collate utf8_lcase, string collate unicode_ci>",
        "MAP<STRING, STRING COLLATE UTF8_LCASE>"
      })
  void testFormatMapString_quotesAndEscapesCollatedStrings(String metadata) {
    String escaped = "[{\"key\":\"k\\\"1\",\"value\":\"v\\\\1\"}]";
    String plain = "[{\"key\":\"a\",\"value\":\"b\"}]";

    assertEquals(
        "{\"k\\\"1\":\"v\\\\1\"}", parser.formatComplexTypeString(escaped, "MAP", metadata));
    assertEquals("{\"a\":\"b\"}", parser.formatComplexTypeString(plain, "MAP", metadata));
  }

  @Test
  void testFormatMapString_escapesArrowMapVectorCell() throws Exception {
    // Builds the input the default path really receives: an Arrow MAP cell read as STRING.
    String[][] entries = {{"k\"1", "v\\1"}, {"a\tb", "c\nd"}, {"plain", "text"}};
    try (BufferAllocator allocator = new RootAllocator();
        MapVector vector = MapVector.empty("m", allocator, false)) {
      UnionMapWriter writer = vector.getWriter();
      writer.setPosition(0);
      writer.startMap();
      for (String[] entry : entries) {
        writer.startEntry();
        writeVarChar(allocator, writer.key().varChar(), entry[0]);
        writeVarChar(allocator, writer.value().varChar(), entry[1]);
        writer.endEntry();
      }
      writer.endMap();
      vector.setValueCount(1);

      String cell =
          (String)
              ArrowToJavaObjectConverter.convert(
                  vector, 0, ColumnInfoTypeName.STRING, "STRING", new ColumnInfo());
      String result = parser.formatComplexTypeString(cell, "MAP", "MAP<STRING,STRING>");

      JsonNode parsed = new ObjectMapper().readTree(result);
      assertEquals(entries.length, parsed.size());
      for (String[] entry : entries) {
        assertEquals(entry[1], parsed.get(entry[0]).asText());
      }
    }
  }

  // writeVarChar(String) needs Arrow 14+; the jdk-8 branch uses Arrow 13.
  private static void writeVarChar(BufferAllocator allocator, VarCharWriter writer, String text) {
    byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
    try (ArrowBuf buffer = allocator.buffer(bytes.length)) {
      buffer.setBytes(0, bytes);
      writer.writeVarChar(0, bytes.length, buffer);
    }
  }

  @Test
  void testFormatMapString_withMixedTypes() throws DatabricksParsingException {
    String jsonString = "[{\"key\":\"a\",\"value\":100},{\"key\":\"b\",\"value\":200}]";
    String expected = "{\"a\":100,\"b\":200}";

    String result = parser.formatMapString(jsonString, "MAP<STRING,INT>");
    assertEquals(expected, result);
  }

  /** Reproduces https://github.com/databricks/databricks-jdbc/issues/1505 */
  @Test
  void testFormatMapString_withArrayValue() throws DatabricksParsingException {
    // SELECT MAP(0, ARRAY(34277,0)) with EnableArrow=1
    String jsonString = "[{\"key\":0,\"value\":[34277,0]}]";
    String expected = "{0:[34277,0]}";

    String result = parser.formatMapString(jsonString, "MAP<INT,ARRAY<BIGINT>>");
    assertEquals(expected, result);
  }

  @Test
  void testFormatMapString_withStructValue() throws DatabricksParsingException {
    String jsonString = "[{\"key\":1,\"value\":{\"a\":10,\"b\":20}}]";
    String expected = "{1:{\"a\":10,\"b\":20}}";

    String result = parser.formatMapString(jsonString, "MAP<INT,STRUCT<a:INT,b:INT>>");
    assertEquals(expected, result);
  }

  @Test
  void testFormatMapString_withMapValue() throws DatabricksParsingException {
    String jsonString = "[{\"key\":1,\"value\":[{\"key\":2,\"value\":3}]}]";
    String expected = "{1:[{\"key\":2,\"value\":3}]}";

    String result = parser.formatMapString(jsonString, "MAP<INT,MAP<INT,INT>>");
    assertEquals(expected, result);
  }

  @Test
  void testFormatMapString_withStringArrayValue() throws DatabricksParsingException {
    String jsonString = "[{\"key\":\"a\",\"value\":[\"x\",\"y\"]}]";
    String expected = "{\"a\":[\"x\",\"y\"]}";

    String result = parser.formatMapString(jsonString, "MAP<STRING,ARRAY<STRING>>");
    assertEquals(expected, result);
  }

  // Arrow serializes nested DATE as epoch days: 1582-10-05 and -2015-01-01 (2016 BC).
  private static final String NESTED_DATES_JSON = "[-141437,-1455491,null]";

  @Test
  void testNestedDateArrayKeepsJavaSqlElementsByDefault() throws Exception {
    DatabricksArray array = parser.parseJsonStringToDbArray(NESTED_DATES_JSON, "ARRAY<DATE>");

    Object[] elements = (Object[]) array.getArray();
    assertInstanceOf(Date.class, elements[0]);
    assertEquals("1582-10-15", elements[0].toString()); // hybrid-calendar shift, unchanged
    // The BC date keeps its era, as getDate() does for a top-level DATE column.
    assertEquals(Date.valueOf(LocalDate.of(-2015, 1, 1)), elements[1]);
    assertNull(elements[2]);
    // Mappings that are not java.time classes keep the existing behavior.
    assertSame(elements, array.getArray(java.util.Map.of("DATE", String.class)));
  }

  @Test
  void testNestedDateArrayWithJavaTimeTypeMapIsExact() throws Exception {
    DatabricksArray array = parser.parseJsonStringToDbArray(NESTED_DATES_JSON, "ARRAY<DATE>");

    assertArrayEquals(
        new Object[] {LocalDate.of(1582, 10, 5), LocalDate.of(-2015, 1, 1), null},
        (Object[]) array.getArray(java.util.Map.of("date", LocalDate.class)));
    assertArrayEquals(
        new Object[] {LocalDate.of(-2015, 1, 1)},
        (Object[]) array.getArray(2, 1, java.util.Map.of("DATE", LocalDate.class)));
    assertArrayEquals(
        new Object[] {
          LocalDateTime.of(1582, 10, 5, 0, 0), LocalDateTime.of(-2015, 1, 1, 0, 0), null
        },
        (Object[]) array.getArray(java.util.Map.of("DATE", LocalDateTime.class)));
  }

  @Test
  void testNestedDateArrayResultSetIsExact() throws Exception {
    DatabricksArray array = parser.parseJsonStringToDbArray(NESTED_DATES_JSON, "ARRAY<DATE>");

    try (ResultSet resultSet = array.getResultSet()) {
      assertTrue(resultSet.next());
      assertEquals(LocalDate.of(1582, 10, 5), resultSet.getObject(2, LocalDate.class));
      assertEquals(-141437L, resultSet.getLong(2));
      assertEquals(-141437, resultSet.getInt(2));
      assertInstanceOf(Date.class, resultSet.getObject(2)); // legacy getters unchanged
      assertTrue(resultSet.next());
      assertEquals(LocalDate.of(-2015, 1, 1), resultSet.getObject(2, LocalDate.class));
      assertEquals(-1455491L, resultSet.getLong(2));
      assertTrue(resultSet.next());
      assertNull(resultSet.getObject(2, LocalDate.class));
      assertTrue(resultSet.wasNull());
      assertFalse(resultSet.next());
    }
  }

  @Test
  void testNestedTimestampArrayWithJavaTimeTypeMapIsExact() throws Exception {
    // TO_TIMESTAMP('2016 bc', 'yyyy G') and TIMESTAMP '1000-01-01 00:00:00 UTC' as epoch micros.
    DatabricksArray array =
        parser.parseJsonStringToDbArray(
            "[-125754422400000000,-30610224000000000]", "ARRAY<TIMESTAMP>");

    assertArrayEquals(
        new Object[] {
          Instant.parse("-2015-01-01T00:00:00Z"), Instant.parse("1000-01-01T00:00:00Z")
        },
        (Object[]) array.getArray(java.util.Map.of("TIMESTAMP", Instant.class)));
    assertInstanceOf(Timestamp.class, ((Object[]) array.getArray())[0]);
  }

  @Test
  void testNestedStructWithJavaTimeTypeMapIsExact() throws Exception {
    DatabricksStruct struct =
        parser.parseJsonStringToDbStruct(
            "{\"d\":-141437,\"ts\":-125754422400000000,\"ntz\":[1000,1,1,10,30,0],\"n\":5}",
            "STRUCT<d:DATE,ts:TIMESTAMP,ntz:TIMESTAMP_NTZ,n:INT>");

    Object[] legacy = struct.getAttributes();
    assertInstanceOf(Date.class, legacy[0]);
    assertInstanceOf(Timestamp.class, legacy[1]);
    assertInstanceOf(Timestamp.class, legacy[2]);
    assertSame(legacy, struct.getAttributes(java.util.Map.of("INT", Long.class)));

    Object[] exact =
        struct.getAttributes(
            java.util.Map.of(
                "DATE", LocalDate.class,
                "TIMESTAMP", Instant.class,
                "TIMESTAMP_NTZ", LocalDateTime.class));
    assertArrayEquals(
        new Object[] {
          LocalDate.of(1582, 10, 5),
          Instant.parse("-2015-01-01T00:00:00Z"),
          LocalDateTime.of(1000, 1, 1, 10, 30),
          5
        },
        exact);
    // The struct's own attributes are not modified.
    assertInstanceOf(Date.class, struct.getAttributes()[0]);
  }

  @Test
  void testDeeplyNestedTemporalValuesAreExact() throws Exception {
    DatabricksArray array =
        parser.parseJsonStringToDbArray("[{\"d\":-141437}]", "ARRAY<STRUCT<d:DATE>>");
    DatabricksStruct struct = (DatabricksStruct) ((Object[]) array.getArray())[0];
    assertEquals(
        LocalDate.of(1582, 10, 5),
        struct.getAttributes(java.util.Map.of("DATE", LocalDate.class))[0]);

    DatabricksMap<String, Object> map =
        parser.parseJsonStringToDbMap(
            "[{\"key\":\"k\",\"value\":[-1455491]}]", "MAP<STRING,ARRAY<DATE>>");
    DatabricksArray value = (DatabricksArray) map.get("k");
    assertArrayEquals(
        new Object[] {LocalDate.of(-2015, 1, 1)},
        (Object[]) value.getArray(java.util.Map.of("DATE", LocalDate.class)));
  }

  @Test
  void testNestedTemporalTextIsExact() throws Exception {
    DatabricksStruct struct =
        parser.parseJsonStringToDbStruct(
            "{\"d\":\"1582-10-05\",\"ts\":\"1000-01-01T00:00:00.000Z\"}",
            "STRUCT<d:DATE,ts:TIMESTAMP>");

    assertArrayEquals(
        new Object[] {LocalDate.of(1582, 10, 5), Instant.parse("1000-01-01T00:00:00Z")},
        struct.getAttributes(
            java.util.Map.of("DATE", LocalDate.class, "TIMESTAMP", Instant.class)));
  }

  @Test
  void testNestedTemporalTextOnlyJavaSqlReadsFallsBackToJavaSqlValue() throws Exception {
    // Timestamp.valueOf accepts non-padded fields, which the ISO parser rejects. With no exact
    // value, the java.sql value is used (exact after the 1582 cutover) and a warning is logged.
    DatabricksStruct struct =
        parser.parseJsonStringToDbStruct("{\"ts\":\"2023-1-5 10:20:30\"}", "STRUCT<ts:TIMESTAMP>");

    assertEquals(Timestamp.valueOf("2023-01-05 10:20:30"), struct.getAttributes()[0]);
    java.util.Map<String, Class<?>> typeMap = java.util.Map.of("TIMESTAMP", LocalDateTime.class);
    LocalDateTime expected = LocalDateTime.of(2023, 1, 5, 10, 20, 30);
    // The result is cached after the first read; later reads give the same value.
    assertEquals(expected, struct.getAttributes(typeMap)[0]);
    assertEquals(expected, struct.getAttributes(typeMap)[0]);

    DatabricksArray array =
        parser.parseJsonStringToDbArray(
            "[\"2023-1-5 10:20:30\",\"2023-01-06T10:20:30Z\"]", "ARRAY<TIMESTAMP>");
    Object[] first = (Object[]) array.getArray(java.util.Map.of("TIMESTAMP", Instant.class));
    assertArrayEquals(
        first, (Object[]) array.getArray(java.util.Map.of("TIMESTAMP", Instant.class)));
    assertEquals(Instant.parse("2023-01-06T10:20:30Z"), first[1]);
  }

  @Test
  void testNestedTimestampNtzWithZeroSecondsParses() throws Exception {
    // Arrow omits trailing zero components: 2023-10-05 15:20:00 arrives as five elements.
    DatabricksArray array =
        parser.parseJsonStringToDbArray(
            "[[2023,10,5,15,20],[2023,10,5,15,20,30],[2023,10,5,15,20,30,123000000]]",
            "ARRAY<TIMESTAMP_NTZ>");

    Object[] legacy = (Object[]) array.getArray();
    assertEquals(Timestamp.valueOf("2023-10-05 15:20:00"), legacy[0]);
    assertEquals(Timestamp.valueOf("2023-10-05 15:20:30"), legacy[1]);
    assertEquals(Timestamp.valueOf("2023-10-05 15:20:30.123"), legacy[2]);
    assertArrayEquals(
        new Object[] {
          LocalDateTime.of(2023, 10, 5, 15, 20),
          LocalDateTime.of(2023, 10, 5, 15, 20, 30),
          LocalDateTime.of(2023, 10, 5, 15, 20, 30, 123_000_000)
        },
        (Object[]) array.getArray(java.util.Map.of("TIMESTAMP_NTZ", LocalDateTime.class)));
  }

  @Test
  void testNestedTimestampTextWithZKeepsGetLong() throws Exception {
    java.util.TimeZone defaultTimeZone = java.util.TimeZone.getDefault();
    try {
      java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/Los_Angeles"));
      DatabricksArray array =
          parser.parseJsonStringToDbArray(
              "[\"2023-10-05T15:20:30.000Z\",\"1000-01-01T00:00:00.000Z\"]", "ARRAY<TIMESTAMP>");

      try (ResultSet resultSet = array.getResultSet()) {
        assertTrue(resultSet.next());
        // getLong keeps reading text ending in 'Z' as an instant, before and after the cutover.
        assertEquals(1696519230000L, resultSet.getLong(2));
        assertEquals(resultSet.getTimestamp(2).getTime(), resultSet.getLong(2));
        assertEquals(Instant.parse("2023-10-05T15:20:30Z"), resultSet.getObject(2, Instant.class));
        // java.time keeps the rendered fields, the same as a top-level TIMESTAMP column.
        LocalDateTime rendered = LocalDateTime.of(2023, 10, 5, 15, 20, 30);
        assertEquals(rendered, resultSet.getObject(2, LocalDateTime.class));
        assertEquals(
            JavaTimeConverter.convert(
                LocalDateTime.class, Types.TIMESTAMP, "TIMESTAMP", "2023-10-05T15:20:30.000Z"),
            resultSet.getObject(2, LocalDateTime.class));
        assertTrue(resultSet.next());
        assertEquals(-30610224000000L, resultSet.getLong(2));
        assertEquals(Instant.parse("1000-01-01T00:00:00Z"), resultSet.getObject(2, Instant.class));
      }
      DatabricksStruct struct =
          parser.parseJsonStringToDbStruct(
              "{\"ts\":\"2023-10-05T15:20:30.000Z\"}", "STRUCT<ts:TIMESTAMP>");
      assertEquals(
          LocalDateTime.of(2023, 10, 5, 15, 20, 30),
          struct.getAttributes(java.util.Map.of("TIMESTAMP", LocalDateTime.class))[0]);
    } finally {
      java.util.TimeZone.setDefault(defaultTimeZone);
    }
  }

  @Test
  void testNestedTimestampTextWithoutOffsetKeepsFieldsInDstGap() throws Exception {
    java.util.TimeZone defaultTimeZone = java.util.TimeZone.getDefault();
    try {
      // 02:30 does not exist on 2024-03-10 in the JVM time zone.
      java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/New_York"));
      String text = "2024-03-10 02:30:00";
      LocalDateTime fields = LocalDateTime.of(2024, 3, 10, 2, 30);
      Instant instant = Timestamp.valueOf(text).toInstant(); // as getTimestamp() reads it

      DatabricksStruct struct =
          parser.parseJsonStringToDbStruct("{\"ts\":\"" + text + "\"}", "STRUCT<ts:TIMESTAMP>");
      assertEquals(
          fields, struct.getAttributes(java.util.Map.of("TIMESTAMP", LocalDateTime.class))[0]);
      assertEquals(instant, struct.getAttributes(java.util.Map.of("TIMESTAMP", Instant.class))[0]);

      DatabricksArray array =
          parser.parseJsonStringToDbArray("[\"" + text + "\"]", "ARRAY<TIMESTAMP>");
      try (ResultSet resultSet = array.getResultSet()) {
        assertTrue(resultSet.next());
        assertEquals(fields, resultSet.getObject(2, LocalDateTime.class));
        assertEquals(instant, resultSet.getObject(2, Instant.class));
        assertEquals(resultSet.getTimestamp(2).getTime(), resultSet.getLong(2));
      }
    } finally {
      java.util.TimeZone.setDefault(defaultTimeZone);
    }
  }

  @Test
  void testNestedTimestampJavaTimeUsesTimestampZone() throws Exception {
    // 2023-01-01T03:00:00Z as epoch micros, which is 2022-12-31T19:00 in the session time zone.
    ComplexDataTypeParser arrowParser =
        new ComplexDataTypeParser(true, java.time.ZoneId.of("America/Los_Angeles"));
    DatabricksStruct struct =
        arrowParser.parseJsonStringToDbStruct(
            "{\"ts\":1672542000000000,\"ntz\":[2023,1,1,3,0,0]}",
            "STRUCT<ts:TIMESTAMP,ntz:TIMESTAMP_NTZ>");
    assertArrayEquals(
        new Object[] {LocalDateTime.of(2022, 12, 31, 19, 0), LocalDateTime.of(2023, 1, 1, 3, 0)},
        struct.getAttributes(
            java.util.Map.of(
                "TIMESTAMP", LocalDateTime.class, "TIMESTAMP_NTZ", LocalDateTime.class)));
    assertEquals(
        Instant.parse("2023-01-01T03:00:00Z"),
        struct.getAttributes(java.util.Map.of("TIMESTAMP", Instant.class))[0]);

    // Arrays nested in a struct or map get the zone too.
    DatabricksMap<String, Object> map =
        arrowParser.parseJsonStringToDbMap(
            "[{\"key\":\"k\",\"value\":[1672542000000000]}]", "MAP<STRING,ARRAY<TIMESTAMP>>");
    assertArrayEquals(
        new Object[] {LocalDate.of(2022, 12, 31)},
        (Object[])
            ((DatabricksArray) map.get("k"))
                .getArray(java.util.Map.of("TIMESTAMP", LocalDate.class)));

    // Without a zone the epoch micros are read at UTC, as before.
    assertEquals(
        LocalDateTime.of(2023, 1, 1, 3, 0),
        parser.parseJsonStringToDbStruct("{\"ts\":1672542000000000}", "STRUCT<ts:TIMESTAMP>")
            .getAttributes(java.util.Map.of("TIMESTAMP", LocalDateTime.class))[0]);
  }

  @Test
  void testNestedDateArrayResultSetWithJavaTimeTypeMapIsExact() throws Exception {
    DatabricksArray array = parser.parseJsonStringToDbArray(NESTED_DATES_JSON, "ARRAY<DATE>");

    try (ResultSet resultSet = array.getResultSet(java.util.Map.of("DATE", LocalDate.class))) {
      assertTrue(resultSet.next());
      assertEquals(LocalDate.of(1582, 10, 5), resultSet.getObject(2));
      assertEquals(1L, resultSet.getObject(1)); // other columns are unchanged
      assertInstanceOf(Date.class, resultSet.getDate(2));
    }
    try (ResultSet resultSet =
        array.getResultSet(2, 1, java.util.Map.of("DATE", LocalDate.class))) {
      assertTrue(resultSet.next());
      assertEquals(LocalDate.of(-2015, 1, 1), resultSet.getObject(2));
      assertFalse(resultSet.next());
    }
  }

  @Test
  void testNestedJavaTimeTypeMapUnsupportedConversionThrows() throws Exception {
    DatabricksArray array = parser.parseJsonStringToDbArray(NESTED_DATES_JSON, "ARRAY<DATE>");
    DatabricksStruct struct =
        parser.parseJsonStringToDbStruct("{\"ntz\":[1000,1,1,0,0,0]}", "STRUCT<ntz:TIMESTAMP_NTZ>");
    ResultSet mappedResultSet = array.getResultSet(java.util.Map.of("DATE", Instant.class));
    assertTrue(mappedResultSet.next());
    ResultSet resultSet = array.getResultSet();
    assertTrue(resultSet.next());

    // Every type-map path throws for an unsupported java.time mapping instead of returning null.
    for (SQLException exception :
        List.of(
            assertThrows(
                SQLException.class, () -> array.getArray(java.util.Map.of("DATE", Instant.class))),
            assertThrows(
                SQLException.class,
                () -> struct.getAttributes(java.util.Map.of("TIMESTAMP_NTZ", Instant.class))),
            assertThrows(SQLException.class, () -> mappedResultSet.getObject(2)),
            assertThrows(
                SQLException.class,
                () -> resultSet.getObject(2, java.util.Map.of("DATE", Instant.class))))) {
      assertEquals(DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.name(), exception.getSQLState());
      assertEquals(
          DatabricksDriverErrorCode.UNSUPPORTED_OPERATION.getCode(), exception.getErrorCode());
    }
  }

  @Test
  void emptyStructChildrenDoNotForceTimeParsing() throws Exception {
    assertEquals("[]", parser.parseJsonStringToDbArray("[]", "ARRAY<STRUCT<>>").toString());
    assertEquals("[null]", parser.parseJsonStringToDbArray("[null]", "ARRAY<STRUCT<>>").toString());
    assertEquals(
        "{\"a\":null}",
        parser.parseJsonStringToDbMap("{\"a\":null}", "MAP<STRING,STRUCT<>>").toString());
    assertEquals(
        "{\"a\":null}",
        parser.formatComplexTypeString(
            "[{\"key\":\"a\",\"value\":null}]", "MAP", "MAP<STRING,STRUCT<>>"));
    assertEquals(
        "{\"a\":1,\"e\":null}",
        parser
            .parseJsonStringToDbStruct("{\"a\":1,\"e\":null}", "STRUCT<a:INT,e:STRUCT<>>")
            .toString());
    assertEquals(
        "{\"clock\":\"01:02:03.123456\",\"e\":null}",
        parser
            .parseJsonStringToDbStruct(
                "{\"clock\":\"01:02:03.123456\",\"e\":null}", "STRUCT<clock:TIME(6),e:STRUCT<>>")
            .toString());
  }

  @Test
  void formatComplexTypeStringDeclaresNoCheckedException() {
    assertEquals("[1]", parser.formatComplexTypeString("[1]", "ARRAY", "ARRAY<INT>"));
  }

  @Test
  void quotedFieldNamesAndCommentsAreNotTimeLeaves() {
    assertEquals(
        "{\"a time, b\":1}",
        parser.formatComplexTypeString("{\"a time, b\":1}", "STRUCT", "STRUCT<`a time, b`:INT>"));
    assertEquals(
        "{\"a\":\"09:15:00.123456\"}",
        parser.formatComplexTypeString(
            "{\"a\":\"09:15:00.123456\"}", "STRUCT", "STRUCT<a:TIME(6) COMMENT 'x'>"));
  }
}
