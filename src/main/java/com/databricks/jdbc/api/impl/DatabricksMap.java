package com.databricks.jdbc.api.impl;

import com.databricks.jdbc.api.impl.converters.TimeConverter;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.common.util.JsonUtil;
import com.databricks.jdbc.exception.DatabricksDriverException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Timestamp;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Class for representation of Map complex object. */
public class DatabricksMap<K, V> implements Map<K, V> {
  private final Map<K, V> map;
  private final String keyType;
  private final String valueType;
  private final boolean timeKeys;
  private final boolean timeValuesEnabled;
  private final Map<V, java.time.LocalTime> timeValues;
  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(DatabricksMap.class);

  /**
   * Constructs a DatabricksMap with the specified map and metadata.
   *
   * @param map the original map to be converted
   * @param metadata the metadata for type conversion
   */
  public DatabricksMap(Map<K, V> map, String metadata) {
    this(map, metadata, null);
  }

  DatabricksMap(Map<K, V> map, String metadata, MetadataParser.MapType mapType) {
    LOGGER.debug("Initializing DatabricksMap with metadata: {}", metadata);
    try {
      if (mapType == null) {
        String[] mapMetadata = MetadataParser.parseMapMetadataParts(metadata);
        this.keyType = mapMetadata[0].trim();
        this.valueType = mapMetadata[1].trim();
        this.timeKeys = DatabricksTypeUtil.isTimeType(keyType);
        this.timeValuesEnabled = DatabricksTypeUtil.isTimeType(valueType);
      } else {
        this.keyType = mapType.keyType;
        this.valueType = mapType.valueType;
        this.timeKeys = mapType.timeKeys;
        this.timeValuesEnabled = mapType.timeValues;
      }
      this.timeValues = timeValuesEnabled ? new IdentityHashMap<>() : Collections.emptyMap();
      this.map = convertMap(map);
    } catch (Exception e) {
      LOGGER.error(e, "Error during map conversion: {}", e.getMessage());
      throw new DatabricksDriverException(
          "Invalid metadata or map structure",
          e,
          DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR);
    }
  }

  /**
   * Converts the provided map according to specified metadata.
   *
   * @param originalMap the original map to be converted
   * @return a converted map
   */
  private Map<K, V> convertMap(Map<K, V> originalMap) {
    Map<K, V> convertedMap = new LinkedHashMap<>();
    LOGGER.debug("Parsed metadata - Key Type: {}, Value Type: {}", keyType, valueType);
    for (Map.Entry<K, V> entry : originalMap.entrySet()) {
      K key = entry.getKey();
      if (timeKeys) {
        if (key != null && !"null".equals(key)) {
          key = (K) TimeConverter.format(key);
        }
      } else {
        key = convertSimpleValue(key, keyType);
      }
      V value = convertValue(entry.getValue(), valueType);
      convertedMap.put(key, value);
      if (value != null && timeValuesEnabled) {
        timeValues.put(value, TimeConverter.toLocalTime(entry.getValue()));
      }
      LOGGER.trace("Converted entry - Key: {}, Converted Value: {}", key, value);
    }
    return convertedMap;
  }

  /**
   * Converts the value according to the specified type.
   *
   * @param value the value to be converted
   * @param valueType the type to convert the value to
   * @return the converted value
   */
  private V convertValue(V value, String valueType) {
    try {
      LOGGER.debug("Converting value of type: {}", valueType);
      if (value == null) {
        return null;
      }
      if (valueType.startsWith(DatabricksTypeUtil.STRUCT)) {
        if (value instanceof Map) {
          LOGGER.trace("Converting value as STRUCT");
          return (V) new DatabricksStruct((Map<String, Object>) value, valueType);
        } else if (value instanceof DatabricksStruct) {
          return (V) value;
        } else {
          throw new DatabricksDriverException(
              "Expected a Map for STRUCT but found: " + value.getClass().getSimpleName(),
              DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR);
        }
      } else if (valueType.startsWith(DatabricksTypeUtil.ARRAY)) {
        if (value instanceof List) {
          LOGGER.trace("Converting value as ARRAY");
          return (V) new DatabricksArray((List<Object>) value, valueType);
        } else if (value instanceof DatabricksArray) {
          return (V) value;
        } else {
          throw new DatabricksDriverException(
              "Expected a List for ARRAY but found: " + value.getClass().getSimpleName(),
              DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR);
        }
      } else if (valueType.startsWith(DatabricksTypeUtil.MAP)) {
        if (value instanceof DatabricksMap) {
          return (V) value;
        } else if (value instanceof Map) {
          LOGGER.trace("Converting value as MAP");
          return (V) new DatabricksMap<>((Map<String, Object>) value, valueType);
        } else {
          throw new DatabricksDriverException(
              "Expected a Map for MAP but found: " + value.getClass().getSimpleName(),
              DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR);
        }
      } else {
        return convertSimpleValue(value, valueType);
      }
    } catch (Exception e) {
      String errorMessage =
          String.format("Error converting value of type %s: %s", valueType, e.getMessage());
      LOGGER.error(e, errorMessage);
      throw new DatabricksDriverException(
          errorMessage, e, DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR);
    }
  }

  /**
   * Converts a simple value to the specified type.
   *
   * @param value the value to be converted
   * @param valueType the type to convert the value to
   * @return the converted value
   */
  @SuppressWarnings("unchecked")
  private <T> T convertSimpleValue(Object value, String valueType) {
    if (value == null) {
      return null;
    }
    if (DatabricksTypeUtil.isGeospatialType(valueType.toUpperCase(Locale.ROOT))) {
      return (T) value;
    }

    try {
      if ((timeKeys || timeValuesEnabled) && DatabricksTypeUtil.isTimeType(valueType)) {
        return (T) TimeConverter.toSqlTime(value);
      }
      switch (valueType.toUpperCase()) {
        case DatabricksTypeUtil.INT:
          return (T) Integer.valueOf(value.toString());
        case DatabricksTypeUtil.BIGINT:
          return (T) Long.valueOf(value.toString());
        case DatabricksTypeUtil.SMALLINT:
          return (T) Short.valueOf(value.toString());
        case DatabricksTypeUtil.FLOAT:
          return (T) Float.valueOf(value.toString());
        case DatabricksTypeUtil.DOUBLE:
          return (T) Double.valueOf(value.toString());
        case DatabricksTypeUtil.DECIMAL:
          return (T) new BigDecimal(value.toString());
        case DatabricksTypeUtil.BOOLEAN:
          return (T) Boolean.valueOf(value.toString());
        case DatabricksTypeUtil.DATE:
          return (T) Date.valueOf(value.toString());
        case DatabricksTypeUtil.TIMESTAMP:
          return (T) Timestamp.valueOf(value.toString());
        case DatabricksTypeUtil.BINARY:
          return (T) (value instanceof byte[] ? value : value.toString().getBytes());
        case DatabricksTypeUtil.STRING:
        default:
          return (T) value.toString();
      }
    } catch (Exception e) {
      String errorMessage =
          String.format(
              "Error converting simple value %s of type %s: %s", value, valueType, e.getMessage());
      LOGGER.error(e, errorMessage);
      throw new DatabricksDriverException(
          errorMessage, e, DatabricksDriverErrorCode.COMPLEX_DATA_TYPE_MAP_CONVERSION_ERROR);
    }
  }

  @Override
  public int size() {
    return map.size();
  }

  @Override
  public boolean isEmpty() {
    return map.isEmpty();
  }

  @Override
  public boolean containsKey(Object key) {
    return map.containsKey(key);
  }

  @Override
  public boolean containsValue(Object value) {
    return map.containsValue(value);
  }

  @Override
  public V get(Object key) {
    return map.get(key);
  }

  @Override
  public V put(K key, V value) {
    return map.put(key, value);
  }

  @Override
  public V remove(Object key) {
    return map.remove(key);
  }

  @Override
  public void putAll(Map<? extends K, ? extends V> m) {
    map.putAll(m);
  }

  @Override
  public void clear() {
    map.clear();
  }

  @Override
  public java.util.Set<K> keySet() {
    return map.keySet();
  }

  @Override
  public java.util.Collection<V> values() {
    return map.values();
  }

  @Override
  public java.util.Set<Entry<K, V>> entrySet() {
    return map.entrySet();
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder("{");
    boolean first = true;
    for (Map.Entry<K, V> entry : map.entrySet()) {
      if (!first) {
        sb.append(",");
      } else {
        first = false;
      }
      Object value = entry.getValue();
      if (value != null && timeValuesEnabled) {
        java.time.LocalTime exact = timeValues.get(value);
        value =
            TimeConverter.formatOrString(
                exact != null && TimeConverter.toSqlTime(exact).equals(value) ? exact : value);
      }
      Object key = timeKeys ? TimeConverter.formatOrString(entry.getKey()) : entry.getKey();
      sb.append(JsonUtil.formatComplexValue(key))
          .append(":")
          .append(JsonUtil.formatComplexValue(value));
    }
    sb.append("}");
    return sb.toString();
  }
}
