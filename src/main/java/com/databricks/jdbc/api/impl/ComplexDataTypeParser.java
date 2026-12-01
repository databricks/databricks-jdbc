package com.databricks.jdbc.api.impl;

import com.databricks.jdbc.api.IDatabricksGeospatial;
import com.databricks.jdbc.api.impl.converters.GeospatialConverter;
import com.databricks.jdbc.api.impl.converters.JavaTimeConverter;
import com.databricks.jdbc.api.impl.converters.TimeConverter;
import com.databricks.jdbc.api.impl.converters.TimestampConverter;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.common.util.JsonUtil;
import com.databricks.jdbc.common.util.WildcardUtil;
import com.databricks.jdbc.exception.DatabricksDriverException;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.fasterxml.jackson.core.io.JsonStringEncoder;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.types.pojo.Field;

public class ComplexDataTypeParser {

  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(ComplexDataTypeParser.class);
  private static final TimestampConverter TIMESTAMP_CONVERTER = new TimestampConverter();
  private static final GeospatialConverter GEOSPATIAL_CONVERTER = new GeospatialConverter();
  private final boolean geoSpatialSupportEnabled;
  private final ZoneId timestampZone;
  private final Field arrowField;
  private volatile TimePlan timePlan;

  private static final class TimePlan {
    final String metadata;
    final MetadataParser.TimeType type;
    final MetadataParser.MapType mapType;

    TimePlan(String metadata, MetadataParser.TimeType type) {
      this(metadata, type, null);
    }

    TimePlan(String metadata, MetadataParser.TimeType type, MetadataParser.MapType mapType) {
      this.metadata = metadata;
      this.type = type;
      this.mapType = mapType;
    }
  }

  public ComplexDataTypeParser() {
    this(true);
  }

  public ComplexDataTypeParser(boolean geoSpatialSupportEnabled) {
    this(geoSpatialSupportEnabled, null);
  }

  /**
   * Creates a parser for values serialized from Arrow.
   *
   * @param geoSpatialSupportEnabled whether geospatial values are returned as geospatial objects
   * @param timestampZone the time zone of the nested Arrow TIMESTAMP fields, which is the session
   *     time zone, or null if unknown. The {@code java.time} values of nested TIMESTAMP values are
   *     reported in it (see {@link #inTimestampZone}); {@code java.sql} values are unchanged.
   */
  public ComplexDataTypeParser(boolean geoSpatialSupportEnabled, ZoneId timestampZone) {
    this(geoSpatialSupportEnabled, timestampZone, null);
  }

  ComplexDataTypeParser(boolean geoSpatialSupportEnabled, ZoneId timestampZone, Field arrowField) {
    this.geoSpatialSupportEnabled = geoSpatialSupportEnabled;
    this.timestampZone = timestampZone;
    this.arrowField = arrowField;
  }

  public static ComplexDataTypeParser forArrow(
      boolean geoSpatialSupportEnabled, ZoneId timestampZone, ValueVector vector) {
    return new ComplexDataTypeParser(geoSpatialSupportEnabled, timestampZone, vector.getField());
  }

  private TimePlan timePlanFor(String metadata) {
    TimePlan memo = timePlan;
    if (memo == null || !java.util.Objects.equals(memo.metadata, metadata)) {
      MetadataParser.TimeType type =
          MetadataParser.mayContainTime(metadata)
              ? new MetadataParser.TimeType(metadata, arrowField)
              : MetadataParser.TimeType.NO_TIME;
      memo = new TimePlan(metadata, type);
      timePlan = memo;
    }
    return memo;
  }

  private MetadataParser.TimeType timeType(String metadata) {
    return timePlanFor(metadata).type;
  }

  boolean hasTime(String metadata) {
    return timeType(metadata).containsTime;
  }

  private JsonNode readTimeLeaves(String json, String metadata)
      throws IOException, DatabricksParsingException {
    JsonNode node = JsonUtil.getMapper().readTree(json);
    MetadataParser.TimeType type =
        arrowField == null && !MetadataParser.mayContainTime(metadata)
            ? MetadataParser.TimeType.NO_TIME
            : timeType(metadata);
    return type.containsTime ? timeLeavesAsText(node, type) : node;
  }

  public DatabricksArray parseJsonStringToDbArray(String json, String arrayMetadata)
      throws DatabricksParsingException {
    try {
      JsonNode node = readTimeLeaves(json, arrayMetadata);
      return parseToArray(node, arrayMetadata);
    } catch (IOException e) {
      if (hasTime(arrayMetadata)) {
        throw invalidJson("array", e);
      }
      throw new DatabricksParsingException(
          "Failed to parse JSON array from: " + json, DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
  }

  public DatabricksMap<String, Object> parseJsonStringToDbMap(String json, String mapMetadata)
      throws DatabricksParsingException {
    try {
      JsonNode node = JsonUtil.getMapper().readTree(json);
      TimePlan plan = timePlanFor(mapMetadata);
      if (plan.type.containsTime) {
        node = timeLeavesAsText(node, plan.type);
      }
      return parseToMap(node, mapMetadata, plan);
    } catch (IOException e) {
      if (hasTime(mapMetadata)) {
        throw invalidJson("map", e);
      }
      throw new DatabricksParsingException(
          "Failed to parse JSON map from: " + json, DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
  }

  public DatabricksStruct parseJsonStringToDbStruct(String json, String structMetadata)
      throws DatabricksParsingException {
    try {
      JsonNode node = readTimeLeaves(json, structMetadata);
      return parseToStruct(node, structMetadata);
    } catch (IOException e) {
      if (hasTime(structMetadata)) {
        throw invalidJson("struct", e);
      }
      throw new DatabricksParsingException(
          "Failed to parse JSON struct from: " + json,
          DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
  }

  public DatabricksArray parseToArray(JsonNode node, String arrayMetadata)
      throws DatabricksParsingException {
    if (!node.isArray()) {
      throw new DatabricksParsingException(
          "Unexpected metadata format. Type is not a ARRAY: " + arrayMetadata,
          DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
    LOGGER.debug("Parsing array with metadata: {}", arrayMetadata);
    String elementType = MetadataParser.parseArrayMetadata(arrayMetadata);
    List<Object> list = new ArrayList<>();
    // Keep the JSON leaves of DATE/TIMESTAMP elements; their exact java.time values are built
    // only if requested (see toExactTemporal).
    List<Object> temporalList =
        JavaTimeConverter.isTemporalTypeName(elementType) ? new ArrayList<>() : null;
    for (JsonNode elementNode : node) {
      Object converted = convertValueNode(elementNode, elementType);
      list.add(converted);
      if (temporalList != null) {
        temporalList.add(elementNode);
      }
    }
    return new DatabricksArray(list, arrayMetadata, temporalList, timestampZone);
  }

  public DatabricksMap<String, Object> parseToMap(JsonNode node, String mapMetadata)
      throws DatabricksParsingException {
    return parseToMap(node, mapMetadata, null);
  }

  private DatabricksMap<String, Object> parseToMap(JsonNode node, String mapMetadata, TimePlan plan)
      throws DatabricksParsingException {
    if (!mapMetadata.startsWith(DatabricksTypeUtil.MAP)) {
      throw new DatabricksParsingException(
          "Unexpected metadata format. Type is not a MAP: " + mapMetadata,
          DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
    LOGGER.debug("Parsing map with metadata: {}", mapMetadata);
    MetadataParser.MapType mapType = plan == null ? null : plan.mapType;
    if (mapType == null) {
      mapType = new MetadataParser.MapType(mapMetadata);
      if (plan != null) {
        timePlan = new TimePlan(mapMetadata, plan.type, mapType);
      }
    }
    Map<String, Object> rawMap = convertJsonNodeToJavaMap(node, mapType);
    return new DatabricksMap<>(rawMap, mapMetadata, mapType);
  }

  public DatabricksStruct parseToStruct(JsonNode node, String structMetadata)
      throws DatabricksParsingException {
    if (!node.isObject()) {
      throw new DatabricksParsingException(
          "Unexpected metadata format. Type is not a STRUCT: " + structMetadata,
          DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
    LOGGER.debug("Parsing struct with metadata: {}", structMetadata);
    Map<String, String> fieldTypeMap = MetadataParser.parseStructMetadata(structMetadata);
    Map<String, Object> structMap = new LinkedHashMap<>();
    // JSON leaves of DATE/TIMESTAMP fields, created only for structs that have one.
    Map<String, Object> temporalMap = null;
    Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> entry = fields.next();
      String fieldName = entry.getKey();
      JsonNode fieldNode = entry.getValue();
      String fieldType = fieldTypeMap.getOrDefault(fieldName, DatabricksTypeUtil.STRING);
      Object convertedValue = convertValueNode(fieldNode, fieldType);
      structMap.put(fieldName, convertedValue);
      if (!fieldNode.isNull() && JavaTimeConverter.isTemporalTypeName(fieldType)) {
        if (temporalMap == null) {
          temporalMap = new HashMap<>();
        }
        temporalMap.put(fieldName, fieldNode);
      }
    }
    return new DatabricksStruct(structMap, structMetadata, temporalMap, timestampZone);
  }

  /**
   * Returns the exact {@code java.time} value of a nested DATE, TIMESTAMP or TIMESTAMP_NTZ leaf
   * kept by {@link #parseToArray} or {@link #parseToStruct}. A JSON leaf is converted now, so the
   * cost is paid only when a {@code java.time} value is requested; other values are returned as is.
   *
   * <p>A leaf in a form only the {@code java.sql} parser accepts (not ISO text, epoch days or
   * microseconds, or TIMESTAMP_NTZ components) has no exact value. The caller then uses the {@code
   * java.sql} value, which is exact after the 1582 Gregorian cutover, and logs {@link
   * #warnInexactNestedValue} once.
   *
   * @param source a JSON leaf, a {@code java.time} value, or null
   * @param expectedType the leaf's type name, e.g. {@code DATE}
   * @return the exact value, or null if there is none and the {@code java.sql} value should be used
   */
  static Object toExactTemporal(Object source, String expectedType) {
    return source instanceof JsonNode
        ? convertTemporalNode((JsonNode) source, expectedType)
        : source;
  }

  /**
   * Returns an exact TIMESTAMP value in {@code timestampZone}, so that its {@code LocalDate} and
   * {@code LocalDateTime} are the session-local ones, as for a top-level TIMESTAMP column. The
   * instant is unchanged. Other values, or a null zone, return {@code exact} as is.
   *
   * <p>Only Arrow results have a zone, and Arrow serializes nested TIMESTAMP values as epoch
   * microseconds, which {@link #toExactTemporal} reads at UTC; text keeps its rendered offset.
   */
  static Object inTimestampZone(Object exact, ZoneId timestampZone) {
    return timestampZone != null && exact instanceof OffsetDateTime
        ? ((OffsetDateTime) exact).atZoneSameInstant(timestampZone).toOffsetDateTime()
        : exact;
  }

  /** Returns true if {@code source} is a non-null leaf that {@link #toExactTemporal} parses. */
  static boolean isUnparsedLeaf(Object source) {
    return source instanceof JsonNode && !((JsonNode) source).isNull();
  }

  /** Logs that a nested value fell back to its {@code java.sql} value, without the value. */
  static void warnInexactNestedValue(String expectedType) {
    LOGGER.warn(
        "Could not read a nested {} value exactly; using its java.sql value, which is shifted for"
            + " dates before 1582-10-15",
        expectedType);
  }

  /**
   * Returns the exact {@code java.time} value of a nested DATE, TIMESTAMP or TIMESTAMP_NTZ leaf, or
   * null if it cannot be read exactly; callers then fall back to the {@code java.sql} value.
   *
   * <p>Arrow serializes these as epoch days, epoch microseconds, or TIMESTAMP_NTZ components, which
   * {@link #convertPrimitive} turns into {@code java.sql} values that cannot represent BC or
   * pre-1582 values. TIMESTAMP epoch microseconds are read at UTC, matching the {@code
   * java.sql.Timestamp} built from them; {@link #inTimestampZone} moves them to the session time
   * zone for {@code java.time} results. Text keeps its rendered fields and offset, as at the top
   * level.
   */
  private static Temporal convertTemporalNode(JsonNode node, String expectedType) {
    if (node == null || node.isNull()) {
      return null;
    }
    String baseType = expectedType.trim().toUpperCase(Locale.ROOT);
    boolean isTimestampNtz = baseType.equals(DatabricksTypeUtil.TIMESTAMP_NTZ);
    try {
      if (DatabricksTypeUtil.isTimeType(baseType)) {
        return TimeConverter.toLocalTime(node.asText());
      }
      if (node.isArray()) {
        return isTimestampNtz && node.size() >= 5 ? timestampNtzFromComponents(node) : null;
      }
      if (node.isIntegralNumber()) {
        return fromEpochNumber(node.longValue(), baseType);
      }
      String text = node.asText().trim();
      if (baseType.equals(DatabricksTypeUtil.DATE)) {
        LocalDate date = JavaTimeConverter.parseDateText(text);
        return date != null ? date : fromEpochNumber(Long.parseLong(text), baseType);
      }
      Temporal temporal = JavaTimeConverter.toTemporal(Types.TIMESTAMP, baseType, text);
      return temporal != null ? temporal : fromEpochNumber(Long.parseLong(text), baseType);
    } catch (NumberFormatException | DateTimeException e) {
      return null;
    }
  }

  /** Epoch days (DATE) or epoch microseconds (TIMESTAMP, TIMESTAMP_NTZ) as {@code java.time}. */
  private static Temporal fromEpochNumber(long number, String baseType) {
    if (baseType.equals(DatabricksTypeUtil.DATE)) {
      return LocalDate.ofEpochDay(number);
    }
    Instant instant =
        Instant.ofEpochSecond(
            Math.floorDiv(number, 1_000_000L), Math.floorMod(number, 1_000_000L) * 1_000);
    return baseType.equals(DatabricksTypeUtil.TIMESTAMP_NTZ)
        ? LocalDateTime.ofInstant(instant, ZoneOffset.UTC)
        : instant.atOffset(ZoneOffset.UTC);
  }

  /**
   * Reads a TIMESTAMP_NTZ that Arrow serializes as a JSON array of components [year, month, day,
   * hour, minute, second, nanosecond]. Trailing zero components are omitted, so a value with zero
   * seconds and nanoseconds has five elements.
   */
  private static LocalDateTime timestampNtzFromComponents(JsonNode arrayNode) {
    int second = arrayNode.size() > 5 ? arrayNode.get(5).asInt() : 0;
    int nano = arrayNode.size() > 6 && arrayNode.get(6) != null ? arrayNode.get(6).asInt(0) : 0;
    return LocalDateTime.of(
        arrayNode.get(0).asInt(),
        arrayNode.get(1).asInt(),
        arrayNode.get(2).asInt(),
        arrayNode.get(3).asInt(),
        arrayNode.get(4).asInt(),
        second,
        nano);
  }

  private Object convertValueNode(JsonNode node, String expectedType)
      throws DatabricksParsingException {
    return convertValueNode(node, expectedType, true);
  }

  private Object convertValueNode(JsonNode node, String expectedType, boolean checkTime)
      throws DatabricksParsingException {
    if (node == null || node.isNull()) {
      return null;
    }
    if (expectedType.startsWith(DatabricksTypeUtil.ARRAY)) {
      return parseToArray(node, expectedType);
    }
    if (expectedType.startsWith(DatabricksTypeUtil.STRUCT)) {
      return parseToStruct(node, expectedType);
    }
    if (expectedType.startsWith(DatabricksTypeUtil.MAP)) {
      return parseToMap(node, expectedType);
    }
    if (DatabricksTypeUtil.isGeospatialType(expectedType.toUpperCase(Locale.ROOT))) {
      return convertGeospatial(node, expectedType);
    }
    if (expectedType.equalsIgnoreCase(DatabricksTypeUtil.VARIANT)) {
      // For VARIANT, the node contains escaped JSON string, we need to unescape it
      // node.asText() gives us the content: "{\"nestedKey\":\"nestedValue\"}"
      // We want to return: {"nestedKey":"nestedValue"}
      String jsonText = node.asText();
      try {
        // Parse and re-serialize to unescape the JSON
        return JsonUtil.getMapper().readTree(jsonText);
      } catch (Exception e) {
        // If parsing fails, return the original text
        LOGGER.error(e, "Failed to parse VARIANT: {}", jsonText);
        return jsonText;
      }
    }
    // Arrow serializes TIMESTAMP_NTZ inside nested types as a JSON array of components:
    // [year, month, day, hour, minute, second] (and optionally nanoseconds as a 7th element).
    // Trailing zero seconds are omitted, so a value at :00 seconds has five elements.
    // e.g., [{"event_ts_ntz":[2023,10,5,15,20,30]}]
    // We must handle this before calling node.asText(), which returns "" for array nodes.
    if (node.isArray() && expectedType.equalsIgnoreCase(DatabricksTypeUtil.TIMESTAMP_NTZ)) {
      return convertTimestampNtzArray(node);
    }
    return convertPrimitive(node.asText(), expectedType, checkTime);
  }

  private Object convertGeospatial(JsonNode node, String expectedType)
      throws DatabricksParsingException {
    String normalizedType = expectedType.toUpperCase(Locale.ROOT);
    try {
      IDatabricksGeospatial value;
      if (node.isObject()) {
        JsonNode sridNode = node.get("srid");
        JsonNode wkbNode = node.get("wkb");
        if (sridNode == null
            || !sridNode.isIntegralNumber()
            || !sridNode.canConvertToInt()
            || wkbNode == null
            || !wkbNode.isTextual()) {
          throw new IllegalArgumentException(
              "expected an object with int32 srid and base64 wkb fields");
        }
        Map<String, Object> nativeValue = new LinkedHashMap<>();
        nativeValue.put("srid", sridNode.intValue());
        nativeValue.put("wkb", Base64.getDecoder().decode(wkbNode.textValue()));
        value =
            normalizedType.startsWith(DatabricksTypeUtil.GEOMETRY)
                ? GEOSPATIAL_CONVERTER.toDatabricksGeometry(nativeValue)
                : GEOSPATIAL_CONVERTER.toDatabricksGeography(nativeValue);
      } else if (node.isTextual()) {
        value =
            normalizedType.startsWith(DatabricksTypeUtil.GEOMETRY)
                ? GEOSPATIAL_CONVERTER.toDatabricksGeometry(node.textValue())
                : GEOSPATIAL_CONVERTER.toDatabricksGeography(node.textValue());
      } else {
        throw new IllegalArgumentException("expected a native Arrow object or an EWKT string");
      }
      return geoSpatialSupportEnabled ? value : GeospatialConverter.formatStringFallback(value);
    } catch (DatabricksSQLException | IllegalArgumentException e) {
      String message = String.format("Failed to parse nested %s value", expectedType);
      throw new DatabricksParsingException(
          message,
          e,
          DatabricksDriverErrorCode.INVALID_STATE.name(),
          DatabricksDriverErrorCode.INVALID_STATE.getCode());
    }
  }

  private Map<String, Object> convertJsonNodeToJavaMap(
      JsonNode node, MetadataParser.MapType mapType) throws DatabricksParsingException {
    String keyType = mapType.keyType;
    String valueType = mapType.valueType;
    Map<String, Object> result = new LinkedHashMap<>();
    if (node.isObject()) {
      Iterator<Map.Entry<String, JsonNode>> iter = node.fields();
      while (iter.hasNext()) {
        Map.Entry<String, JsonNode> entry = iter.next();
        String keyString = entry.getKey();
        JsonNode valNode = entry.getValue();
        Object typedKey =
            convertValueNode(
                JsonUtil.getMapper().valueToTree(keyString), keyType, mapType.timeKeys);
        String mapKey = (typedKey == null) ? "null" : typedKey.toString();
        Object typedVal = convertValueNode(valNode, valueType, mapType.timeValues);
        result.put(mapKey, typedVal);
      }
    } else if (node.isArray()) {
      for (JsonNode element : node) {
        if (!element.has("key")) {
          throw new DatabricksParsingException(
              "Expected array element with at least 'key' field. Found: " + element,
              DatabricksDriverErrorCode.JSON_PARSING_ERROR);
        }
        JsonNode keyNode = element.get("key");
        Object typedKey = convertValueNode(keyNode, keyType, mapType.timeKeys);
        String mapKey = (typedKey == null) ? "null" : typedKey.toString();
        JsonNode valueNode = element.get("value");
        Object typedVal = null;
        if (valueNode != null && !valueNode.isNull()) {
          typedVal = convertValueNode(valueNode, valueType, mapType.timeValues);
        }
        result.put(mapKey, typedVal);
      }
    } else {
      throw new DatabricksParsingException(
          "Expected JSON object or array for a MAP. Found: " + node,
          DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
    return result;
  }

  private Object convertPrimitive(String text, String type, boolean checkTime)
      throws DatabricksParsingException {
    if (text == null) {
      return null;
    }
    if (checkTime && DatabricksTypeUtil.isTimeType(type)) {
      try {
        return TimeConverter.toLocalTime(text);
      } catch (DateTimeException | IllegalArgumentException exception) {
        throw invalidTime(exception);
      }
    }
    switch (type.toUpperCase()) {
      case DatabricksTypeUtil.INT:
        return Integer.parseInt(text);
      case DatabricksTypeUtil.BIGINT:
        return Long.parseLong(text);
      case DatabricksTypeUtil.SMALLINT:
        return Short.parseShort(text);
      case DatabricksTypeUtil.FLOAT:
        return Float.parseFloat(text);
      case DatabricksTypeUtil.DOUBLE:
        return Double.parseDouble(text);
      case DatabricksTypeUtil.DECIMAL:
        return new BigDecimal(text);
      case DatabricksTypeUtil.BOOLEAN:
        return Boolean.parseBoolean(text);
      case DatabricksTypeUtil.DATE:
        try {
          return Date.valueOf(text);
        } catch (IllegalArgumentException e) {
          // Arrow serializes DATE fields in nested types as epoch day integers.
          // Fall back to parsing as epoch day count (days since 1970-01-01).
          try {
            return Date.valueOf(LocalDate.ofEpochDay(Long.parseLong(text)));
          } catch (NumberFormatException | DateTimeException nfe) {
            LOGGER.error(e, "Failed to parse DATE value '{}' as epoch day integer", text);
            throw e;
          }
        }
      case DatabricksTypeUtil.TIMESTAMP:
      case DatabricksTypeUtil.TIMESTAMP_NTZ:
        try {
          return parseTimestamp(text);
        } catch (IllegalArgumentException e) {
          // Arrow serializes TIMESTAMP/TIMESTAMP_NTZ inside nested types as epoch microseconds.
          // e.g., {"ts":1696519230000000} for 2023-10-05 15:20:30 UTC
          try {
            long micros = Long.parseLong(text);
            long seconds = Math.floorDiv(micros, 1_000_000L);
            long microsRemainder = Math.floorMod(micros, 1_000_000L);
            Instant instant = Instant.ofEpochSecond(seconds, microsRemainder * 1_000);
            // Build from the UTC wall-clock; Timestamp.from(instant) gets re-rendered in the JVM
            // default timezone, shifting nested TIMESTAMP fields (ES-1978662).
            return Timestamp.valueOf(LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
          } catch (NumberFormatException nfe) {
            LOGGER.error(e, "Failed to parse TIMESTAMP value '{}' as epoch microseconds", text);
            throw e;
          }
        }
      case DatabricksTypeUtil.BINARY:
        // Arrow serializes BINARY inside nested types as base64-encoded strings.
        // e.g., {"bin_data":"QUJD"} for CAST('ABC' AS BINARY)
        try {
          return Base64.getDecoder().decode(text);
        } catch (IllegalArgumentException e) {
          // Not base64 encoded, fall back to raw bytes
          return text.getBytes(StandardCharsets.UTF_8);
        }
      case DatabricksTypeUtil.STRING:
      default:
        return text;
    }
  }

  /**
   * Converts a TIMESTAMP_NTZ value serialized as a JSON array of components
   * [year,month,day,hour,minute(,second(,nanosecond))] into a {@link Timestamp}.
   */
  private Timestamp convertTimestampNtzArray(JsonNode arrayNode) throws DatabricksParsingException {
    if (arrayNode == null || !arrayNode.isArray() || arrayNode.size() < 5) {
      throw new DatabricksParsingException(
          "Invalid TIMESTAMP_NTZ array representation: expected at least 5 elements "
              + "[year,month,day,hour,minute], but got: "
              + arrayNode,
          DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
    return Timestamp.valueOf(timestampNtzFromComponents(arrayNode));
  }

  private Timestamp parseTimestamp(String text) {
    if (WildcardUtil.isNullOrEmpty(text)) {
      return null;
    }

    try {
      return TIMESTAMP_CONVERTER.toTimestamp(text);
    } catch (DatabricksSQLException e) {
      // Convert to IllegalArgumentException to maintain existing API contract
      throw new IllegalArgumentException("Invalid timestamp format: " + text, e);
    }
  }

  /**
   * Formats a complex type JSON string into a consistent string format. This is primarily used when
   * complex datatype support is disabled.
   *
   * @param jsonString The JSON string representation of the complex type
   * @param complexType The type of complex data (MAP, ARRAY, STRUCT)
   * @param typeMetadata The metadata for the type (e.g., {@code MAP<INT,INT>})
   * @return A consistently formatted string representation
   * @throws DatabricksDriverException if TIME data cannot be parsed
   */
  public String formatComplexTypeString(
      String jsonString, String complexType, String typeMetadata) {
    try {
      return formatComplexTypeStringForResult(jsonString, complexType, typeMetadata);
    } catch (DatabricksParsingException exception) {
      DatabricksDriverErrorCode errorCode =
          exception.getErrorCode() == DatabricksDriverErrorCode.JSON_PARSING_ERROR.getCode()
              ? DatabricksDriverErrorCode.JSON_PARSING_ERROR
              : DatabricksDriverErrorCode.RESULT_SET_ERROR;
      throw new DatabricksDriverException(exception.getMessage(), exception, errorCode);
    }
  }

  public String formatComplexTypeStringForResult(
      String jsonString, String complexType, String typeMetadata)
      throws DatabricksParsingException {
    if (jsonString == null || complexType == null) {
      return jsonString;
    }

    MetadataParser.TimeType type = timeType(typeMetadata);
    try {
      if (type.containsTime) {
        jsonString = timeLeavesAsText(readComplexJson(jsonString), type).toString();
      }
      if (typeMetadata != null && typeMetadata.contains(DatabricksTypeUtil.STRUCT + "<")) {
        // Arrow StructVector.getObject omits null children. Restore their field
        // presence from the schema without coercing any non-null scalar values.
        JsonNode node = readComplexJson(jsonString);
        restoreStructNullFields(node, typeMetadata);
        jsonString = node.toString();
      }
      if (complexType.equals(DatabricksTypeUtil.MAP)) {
        return formatMapString(
            jsonString, type.containsTime ? type.formattedMetadata : typeMetadata);
      }
    } catch (DatabricksParsingException e) {
      throw e;
    } catch (Exception e) {
      LOGGER.warn("Failed to format complex type representation for {}", complexType);
    }

    return jsonString;
  }

  private static JsonNode timeLeavesAsText(JsonNode node, MetadataParser.TimeType type)
      throws DatabricksParsingException {
    if (node == null || node.isNull() || !type.containsTime) {
      return node;
    }
    if (type.time) {
      try {
        Object value;
        if (node.isArray()) {
          if (node.size() < 5
              || node.get(0).asInt() != 1970
              || node.get(1).asInt() != 1
              || node.get(2).asInt() != 1) {
            throw new DateTimeException("Invalid TIME components");
          }
          value = timestampNtzFromComponents(node).toLocalTime();
        } else if (node.asText().indexOf(':') >= 0) {
          value = TimeConverter.toLocalTime(node.asText());
        } else {
          if (type.unit == null) {
            throw new DateTimeException("Unknown TIME unit");
          }
          long count = Long.parseLong(node.asText());
          switch (type.unit) {
            case SECOND:
              count = Math.multiplyExact(count, 1_000_000_000L);
              break;
            case MILLISECOND:
              count = Math.multiplyExact(count, 1_000_000L);
              break;
            case MICROSECOND:
              count = Math.multiplyExact(count, 1_000L);
              break;
            default:
              break;
          }
          value = java.time.LocalTime.ofNanoOfDay(count);
        }
        return JsonUtil.getMapper().valueToTree(TimeConverter.format(value));
      } catch (DateTimeException | NumberFormatException | ArithmeticException exception) {
        throw invalidTime(exception);
      }
    }
    if (type.metadata.startsWith(DatabricksTypeUtil.ARRAY) && node.isArray()) {
      for (int index = 0; index < node.size(); index++) {
        ((ArrayNode) node)
            .set(index, timeLeavesAsText(node.get(index), type.children.get("element")));
      }
    } else if (type.metadata.startsWith(DatabricksTypeUtil.STRUCT) && node.isObject()) {
      for (Map.Entry<String, MetadataParser.TimeType> field : type.children.entrySet()) {
        if (node.has(field.getKey())) {
          ((ObjectNode) node)
              .set(field.getKey(), timeLeavesAsText(node.get(field.getKey()), field.getValue()));
        }
      }
    } else if (type.metadata.startsWith(DatabricksTypeUtil.MAP)) {
      if (node.isArray()) {
        for (JsonNode entry : node) {
          if (!entry.isObject() || !entry.has("key")) {
            throw invalidJson("map", null);
          }
          ((ObjectNode) entry)
              .set("key", timeLeavesAsText(entry.get("key"), type.children.get("key")));
          ((ObjectNode) entry)
              .set("value", timeLeavesAsText(entry.get("value"), type.children.get("value")));
        }
      } else if (node.isObject()) {
        Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
        ObjectNode formatted = JsonUtil.getMapper().createObjectNode();
        while (fields.hasNext()) {
          Map.Entry<String, JsonNode> field = fields.next();
          String key =
              type.children.get("key").time
                  ? timeLeavesAsText(
                          JsonUtil.getMapper().valueToTree(field.getKey()),
                          type.children.get("key"))
                      .asText()
                  : field.getKey();
          formatted.set(key, timeLeavesAsText(field.getValue(), type.children.get("value")));
        }
        return formatted;
      }
    }
    return node;
  }

  private static DatabricksParsingException invalidTime(Throwable cause) {
    return new DatabricksParsingException(
        "Invalid TIME value",
        cause,
        DatabricksDriverErrorCode.RESULT_SET_ERROR.name(),
        DatabricksDriverErrorCode.RESULT_SET_ERROR.getCode());
  }

  private static DatabricksParsingException invalidJson(String type, IOException cause) {
    return new DatabricksParsingException(
        "Failed to parse JSON " + type,
        cause,
        DatabricksDriverErrorCode.JSON_PARSING_ERROR.name(),
        DatabricksDriverErrorCode.JSON_PARSING_ERROR.getCode());
  }

  private static JsonNode readComplexJson(String json) throws IOException {
    return JsonUtil.getMapper()
        .reader()
        .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .without(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
        .readTree(json);
  }

  private static void restoreStructNullFields(JsonNode node, String metadata) {
    if (node == null || node.isNull()) {
      return;
    }
    if (metadata.startsWith(DatabricksTypeUtil.STRUCT) && node.isObject()) {
      for (Map.Entry<String, String> field :
          MetadataParser.parseStructMetadata(metadata).entrySet()) {
        if (!node.has(field.getKey())) {
          ((ObjectNode) node).putNull(field.getKey());
        } else {
          restoreStructNullFields(node.get(field.getKey()), field.getValue());
        }
      }
    } else if (metadata.startsWith(DatabricksTypeUtil.ARRAY) && node.isArray()) {
      String elementType = MetadataParser.parseArrayMetadata(metadata);
      for (JsonNode element : node) {
        restoreStructNullFields(element, elementType);
      }
    } else if (metadata.startsWith(DatabricksTypeUtil.MAP)) {
      String[] types = MetadataParser.parseMapMetadataParts(metadata);
      if (node.isArray()) {
        for (JsonNode entry : node) {
          restoreStructNullFields(entry.get("key"), types[0].trim());
          restoreStructNullFields(entry.get("value"), types[1].trim());
        }
      } else if (node.isObject()) {
        for (JsonNode value : node) {
          restoreStructNullFields(value, types[1].trim());
        }
      }
    }
  }

  /** Replaces only geospatial leaves in raw Arrow JSON when complex support is disabled. */
  public String formatGeospatialComplexTypeString(String json, String complexType, String metadata)
      throws DatabricksParsingException {
    try {
      // Do not coerce other fields through JDBC scalar objects: dates/timestamps
      // must keep their wire representation and decimals must retain precision.
      JsonNode node = readComplexJson(json);
      JsonNode formatted = new ComplexDataTypeParser(false).geospatialLeavesAsText(node, metadata);
      return formatComplexTypeStringForResult(formatted.toString(), complexType, metadata);
    } catch (IOException e) {
      throw new DatabricksParsingException(
          "Failed to format nested geospatial values",
          e,
          DatabricksDriverErrorCode.JSON_PARSING_ERROR);
    }
  }

  private JsonNode geospatialLeavesAsText(JsonNode node, String metadata)
      throws DatabricksParsingException {
    if (node == null || node.isNull() || !MetadataParser.containsGeospatialType(metadata)) {
      return node;
    }
    if (DatabricksTypeUtil.isGeospatialType(metadata.toUpperCase(Locale.ROOT))) {
      return JsonUtil.getMapper().valueToTree(convertGeospatial(node, metadata));
    }
    if (metadata.startsWith(DatabricksTypeUtil.ARRAY) && node.isArray()) {
      String elementType = MetadataParser.parseArrayMetadata(metadata);
      for (int i = 0; i < node.size(); i++) {
        ((ArrayNode) node).set(i, geospatialLeavesAsText(node.get(i), elementType));
      }
    } else if (metadata.startsWith(DatabricksTypeUtil.STRUCT) && node.isObject()) {
      for (Map.Entry<String, String> field :
          MetadataParser.parseStructMetadata(metadata).entrySet()) {
        if (node.has(field.getKey())) {
          ((ObjectNode) node)
              .set(
                  field.getKey(),
                  geospatialLeavesAsText(node.get(field.getKey()), field.getValue()));
        }
      }
    } else if (metadata.startsWith(DatabricksTypeUtil.MAP)) {
      String[] types = MetadataParser.parseMapMetadataParts(metadata);
      if (node.isArray()) {
        for (JsonNode entry : node) {
          ((ObjectNode) entry)
              .set("key", geospatialLeavesAsText(entry.get("key"), types[0].trim()));
          ((ObjectNode) entry)
              .set("value", geospatialLeavesAsText(entry.get("value"), types[1].trim()));
        }
      } else if (node.isObject()) {
        Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
        while (fields.hasNext()) {
          Map.Entry<String, JsonNode> field = fields.next();
          field.setValue(geospatialLeavesAsText(field.getValue(), types[1].trim()));
        }
      }
    }
    return node;
  }

  /**
   * Formats a map JSON string into the standard {key:value} format.
   *
   * @param jsonString The JSON string representation of the map
   * @param mapMetadata The metadata for the map type (e.g., {@code MAP<INT,INT>})
   * @return A map string in the format {key:value,key:value}
   */
  public String formatMapString(String jsonString, String mapMetadata) {
    try {
      JsonNode node = JsonUtil.getMapper().readTree(jsonString);
      if (node.isArray() && node.size() > 0 && node.get(0).has("key")) {
        String[] kv = new String[] {"STRING", "STRING"};
        if (mapMetadata != null && mapMetadata.startsWith(DatabricksTypeUtil.MAP)) {
          kv = MetadataParser.parseMapMetadataParts(mapMetadata);
        }

        String keyType = kv[0].trim();
        String valueType = kv[1].trim();
        // recoverStringType also accepts collated strings such as "STRING COLLATE UTF8_LCASE".
        boolean isStringKey =
            DatabricksTypeUtil.recoverStringType(keyType) != null
                || DatabricksTypeUtil.isGeospatialType(keyType.toUpperCase(Locale.ROOT));
        boolean isStringValue =
            DatabricksTypeUtil.recoverStringType(valueType) != null
                || DatabricksTypeUtil.isGeospatialType(valueType.toUpperCase(Locale.ROOT));

        StringBuilder result = new StringBuilder("{");
        // Strict JSON carries '"', '\' and control characters in strings only as backslash
        // escapes, so without a backslash in the input no string needs escaping.
        boolean escapeStrings = jsonString.indexOf('\\') >= 0;

        for (int i = 0; i < node.size(); i++) {
          JsonNode entry = node.get(i);
          JsonNode keyNode = entry.get("key");
          JsonNode valueNode = entry.get("value");

          // Throw error if keyNode is null
          if (keyNode == null || keyNode.isNull()) {
            throw new DatabricksParsingException(
                "Map entry found with null key in JSON: " + entry.toString(),
                DatabricksDriverErrorCode.JSON_PARSING_ERROR);
          }

          if (i > 0) {
            result.append(",");
          }

          if (isStringKey) {
            appendJsonString(result, keyNode.asText(), escapeStrings);
          } else {
            result.append(keyNode.asText());
          }

          result.append(":");

          // Handle null valueNode
          if (valueNode == null || valueNode.isNull()) {
            result.append("null");
          } else if (valueNode.isContainerNode()) {
            // Nested complex value (ARRAY/STRUCT/MAP): asText() returns "" for
            // container nodes, so emit the JSON directly (e.g. {0:[34277,0]}).
            result.append(valueNode.toString());
          } else if (isStringValue) {
            appendJsonString(result, valueNode.asText(), escapeStrings);
          } else {
            result.append(valueNode.asText());
          }
        }

        result.append("}");
        return result.toString();
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to format map representation: {}", e.getMessage());
    }

    return jsonString;
  }

  private static void appendJsonString(StringBuilder out, String text, boolean escape) {
    out.append('"');
    if (escape) {
      JsonStringEncoder.getInstance().quoteAsString(text, out);
    } else {
      out.append(text);
    }
    out.append('"');
  }
}
