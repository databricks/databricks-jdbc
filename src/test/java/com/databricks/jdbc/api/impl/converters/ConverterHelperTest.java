package com.databricks.jdbc.api.impl.converters;

import static com.databricks.jdbc.TestConstants.TEST_BYTES;
import static org.junit.jupiter.api.Assertions.*;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.exception.DatabricksSQLException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Date;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.Year;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.Locale;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ConverterHelperTest {
  @Mock IDatabricksConnectionContext connectionContext;

  private static Stream<Arguments> provideParametersForGetConvertedObject() {
    return Stream.of(
        Arguments.of(Types.TINYINT, 127, (byte) 127),
        Arguments.of(Types.SMALLINT, 32767, (short) 32767),
        Arguments.of(Types.INTEGER, 123456, 123456),
        Arguments.of(Types.BIGINT, 123456789012345L, 123456789012345L),
        Arguments.of(Types.FLOAT, 1.23f, 1.23f),
        Arguments.of(Types.DOUBLE, 1.234567, 1.234567),
        Arguments.of(Types.DECIMAL, new BigDecimal("123.45"), new BigDecimal("123.45")),
        Arguments.of(Types.BOOLEAN, true, true),
        Arguments.of(Types.DATE, Date.valueOf("2024-01-01"), Date.valueOf("2024-01-01")),
        Arguments.of(
            Types.TIMESTAMP,
            Timestamp.valueOf("2024-01-01 01:01:01"),
            Timestamp.valueOf("2024-01-01 01:01:01")),
        Arguments.of(Types.BINARY, TEST_BYTES, TEST_BYTES),
        Arguments.of(Types.VARCHAR, "test", "test"),
        Arguments.of(Types.CHAR, 'c', "c"));
  }

  @ParameterizedTest
  @MethodSource("provideParametersForGetConvertedObject")
  public void testGetConvertedObject(int columnType, Object input, Object expected)
      throws DatabricksSQLException {
    assertEquals(expected, ConverterHelper.convertSqlTypeToJavaType(columnType, input));
  }

  @Test
  void convertSqlTypeToJavaTypePassThroughIsEquivalent() throws DatabricksSQLException {
    // {sql type, class and sql type of the specific conversion it maps to, value}
    Object[][] identityPairs = {
      {Types.BIGINT, Long.class, Types.BIGINT, Long.MIN_VALUE},
      {Types.BIGINT, Long.class, Types.BIGINT, 7L},
      {Types.INTEGER, Integer.class, Types.INTEGER, Integer.MAX_VALUE},
      {Types.DECIMAL, BigDecimal.class, Types.DECIMAL, new BigDecimal("-12.340")},
      {Types.DATE, java.util.Date.class, Types.DATE, Date.valueOf("2024-02-29")},
      {Types.VARCHAR, String.class, Types.VARCHAR, "text"},
      {Types.CHAR, String.class, Types.VARCHAR, "c"},
      {Types.OTHER, String.class, Types.VARCHAR, "{\"k\":1}"}
    };
    for (Object[] pair : identityPairs) {
      Object value = pair[3];
      Object expected =
          ConverterHelper.convertSqlTypeToSpecificJavaType(
              (Class<?>) pair[1], (int) pair[2], value);
      Object actual = ConverterHelper.convertSqlTypeToJavaType((int) pair[0], value);
      assertSame(value, actual);
      assertEquals(expected, actual);
      assertEquals(expected.getClass(), actual.getClass());
    }

    Object[][] convertedPairs = {
      {Types.BIGINT, Long.class, Types.BIGINT, 7},
      {Types.BIGINT, Long.class, Types.BIGINT, "8"},
      {Types.INTEGER, Integer.class, Types.INTEGER, 7L},
      {Types.INTEGER, Integer.class, Types.INTEGER, "8"},
      {Types.DECIMAL, BigDecimal.class, Types.DECIMAL, "1.50"},
      {Types.DECIMAL, BigDecimal.class, Types.DECIMAL, 2.5d},
      {Types.DATE, java.util.Date.class, Types.DATE, "2024-02-29"},
      {Types.VARCHAR, String.class, Types.VARCHAR, 42},
      {Types.OTHER, String.class, Types.VARCHAR, 'c'}
    };
    for (Object[] pair : convertedPairs) {
      Object value = pair[3];
      Object expected =
          ConverterHelper.convertSqlTypeToSpecificJavaType(
              (Class<?>) pair[1], (int) pair[2], value);
      Object actual = ConverterHelper.convertSqlTypeToJavaType((int) pair[0], value);
      assertEquals(expected, actual);
      assertEquals(expected.getClass(), actual.getClass());
    }

    // A java.util.Date that is not a java.sql.Date is still rejected by the DATE converter
    java.util.Date utilDate = new java.util.Date(0);
    DatabricksSQLException expected =
        assertThrows(
            DatabricksSQLException.class,
            () ->
                ConverterHelper.convertSqlTypeToSpecificJavaType(
                    java.util.Date.class, Types.DATE, utilDate));
    DatabricksSQLException actual =
        assertThrows(
            DatabricksSQLException.class,
            () -> ConverterHelper.convertSqlTypeToJavaType(Types.DATE, utilDate));
    assertEquals(expected.getMessage(), actual.getMessage());

    for (int sqlType :
        new int[] {Types.BIGINT, Types.INTEGER, Types.DECIMAL, Types.DATE, Types.VARCHAR}) {
      assertNull(ConverterHelper.convertSqlTypeToJavaType(sqlType, null));
    }
  }

  @Test
  void testConvertToString() throws DatabricksSQLException {
    assertEquals(
        "Test String",
        ConverterHelper.convertSqlTypeToSpecificJavaType(
            String.class, Types.VARCHAR, "Test String"));
  }

  @Test
  void testConvertToBigDecimal() throws DatabricksSQLException {
    BigDecimal expected = new BigDecimal("123.456");
    assertEquals(
        expected,
        ConverterHelper.convertSqlTypeToSpecificJavaType(
            BigDecimal.class, Types.DECIMAL, "123.456"));
  }

  @Test
  void testConvertToBoolean() throws DatabricksSQLException {
    assertEquals(
        true, ConverterHelper.convertSqlTypeToSpecificJavaType(Boolean.class, Types.BOOLEAN, true));
    assertEquals(
        true, ConverterHelper.convertSqlTypeToSpecificJavaType(boolean.class, Types.BOOLEAN, true));
  }

  @Test
  void testConvertToInt() throws DatabricksSQLException {
    assertEquals(
        123, ConverterHelper.convertSqlTypeToSpecificJavaType(Integer.class, Types.INTEGER, "123"));
    assertEquals(
        123, ConverterHelper.convertSqlTypeToSpecificJavaType(int.class, Types.INTEGER, "123"));
  }

  @Test
  void testConvertToLong() throws DatabricksSQLException {
    assertEquals(
        123L, ConverterHelper.convertSqlTypeToSpecificJavaType(Long.class, Types.BIGINT, "123"));
    assertEquals(
        123L, ConverterHelper.convertSqlTypeToSpecificJavaType(long.class, Types.BIGINT, "123"));
  }

  @Test
  void testConvertToFloat() throws DatabricksSQLException {
    assertEquals(
        1.23f, ConverterHelper.convertSqlTypeToSpecificJavaType(Float.class, Types.FLOAT, "1.23"));
    assertEquals(
        1.23f, ConverterHelper.convertSqlTypeToSpecificJavaType(float.class, Types.FLOAT, "1.23"));
  }

  @Test
  void testConvertToDouble() throws DatabricksSQLException {
    assertEquals(
        1.234,
        ConverterHelper.convertSqlTypeToSpecificJavaType(Double.class, Types.DOUBLE, "1.234"));
    assertEquals(
        1.234, ConverterHelper.convertSqlTypeToSpecificJavaType(double.class, Types.DOUBLE, 1.234));
  }

  @Test
  void testIsConvertSupported() {
    assertTrue(ConverterHelper.isConversionSupported(Types.TINYINT, Types.INTEGER));
    assertTrue(ConverterHelper.isConversionSupported(Types.INTEGER, Types.INTEGER));
    assertFalse(ConverterHelper.isConversionSupported(Types.BLOB, Types.CHAR));
    assertFalse(ConverterHelper.isConversionSupported(Types.INTEGER, Types.BLOB));
  }

  @Test
  void testConvertToDate() throws DatabricksSQLException {
    Date current = new Date(System.currentTimeMillis());
    assertEquals(
        current, ConverterHelper.convertSqlTypeToSpecificJavaType(Date.class, Types.DATE, current));
  }

  @Test
  void testConvertToLocalDate() throws DatabricksSQLException {
    LocalDate current = LocalDate.now();
    assertEquals(
        current.toString(),
        ConverterHelper.convertSqlTypeToSpecificJavaType(
                LocalDate.class, Types.DATE, current.toString())
            .toString());
  }

  @Test
  void testConvertToJavaTimeTypes() throws DatabricksSQLException {
    // These used to fall through to toString() and return a String.
    Timestamp timestamp = Timestamp.valueOf("2023-06-15 12:30:00.123456");
    assertEquals(
        timestamp.toInstant(),
        ConverterHelper.convertSqlTypeToSpecificJavaType(
            Instant.class, Types.TIMESTAMP, timestamp));
    assertEquals(
        timestamp.toLocalDateTime(),
        ConverterHelper.convertSqlTypeToSpecificJavaType(
            LocalDateTime.class, Types.TIMESTAMP, timestamp));
    assertEquals(
        timestamp.toInstant().atOffset(ZoneOffset.UTC),
        ConverterHelper.convertSqlTypeToSpecificJavaType(
            OffsetDateTime.class, Types.TIMESTAMP, timestamp));
    assertEquals(
        LocalDate.of(1582, 10, 5),
        ConverterHelper.convertSqlTypeToSpecificJavaType(
            LocalDate.class, Types.DATE, "1582-10-05"));
    assertThrows(
        DatabricksSQLException.class,
        () ->
            ConverterHelper.convertSqlTypeToSpecificJavaType(
                Instant.class, Types.DATE, "2024-01-01"));
  }

  @Test
  void testConvertToBigInteger() throws DatabricksSQLException {
    BigInteger expected = BigInteger.ONE;
    assertEquals(
        expected,
        ConverterHelper.convertSqlTypeToSpecificJavaType(BigInteger.class, Types.BIGINT, "1"));
  }

  @Test
  void testConvertToTimestamp() throws DatabricksSQLException {
    Timestamp current = new Timestamp(System.currentTimeMillis());
    assertEquals(
        current,
        ConverterHelper.convertSqlTypeToSpecificJavaType(
            Timestamp.class, Types.TIMESTAMP, current));
    assertEquals(
        current,
        ConverterHelper.convertSqlTypeToSpecificJavaType(Calendar.class, Types.TIMESTAMP, current));
  }

  @Test
  void testConvertToShort() throws DatabricksSQLException {
    assertEquals(
        (byte) 123,
        ConverterHelper.convertSqlTypeToSpecificJavaType(Byte.class, Types.TINYINT, "123"));
    assertEquals(
        (byte) 123,
        ConverterHelper.convertSqlTypeToSpecificJavaType(byte.class, Types.TINYINT, "123"));
  }

  @Test
  void testConvertToOther() throws DatabricksSQLException {
    assertEquals(
        "otherString",
        ConverterHelper.convertSqlTypeToSpecificJavaType(Year.class, Types.VARCHAR, "otherString"));
  }

  @Test
  void getObjectConverterForInt() {
    assertInstanceOf(IntConverter.class, ConverterHelper.getConverterForSqlType(Types.INTEGER));
  }

  @Test
  void getObjectConverterForString() {
    assertInstanceOf(StringConverter.class, ConverterHelper.getConverterForSqlType(Types.VARCHAR));
  }

  @Test
  void getObjectConverterForBigDecimal() {
    assertInstanceOf(
        BigDecimalConverter.class, ConverterHelper.getConverterForSqlType(Types.DECIMAL));
  }

  @Test
  void getObjectConverterForBoolean() {
    assertInstanceOf(BooleanConverter.class, ConverterHelper.getConverterForSqlType(Types.BOOLEAN));
  }

  @Test
  void getObjectConverterForDate() {
    assertInstanceOf(DateConverter.class, ConverterHelper.getConverterForSqlType(Types.DATE));
  }

  @Test
  void getObjectConverterForTimestamp() {
    assertInstanceOf(
        TimestampConverter.class, ConverterHelper.getConverterForSqlType(Types.TIMESTAMP));
  }

  @Test
  void whenColumnTypeIsFloat_thenGetFloatConverter() {
    ObjectConverter converter = ConverterHelper.getConverterForSqlType(Types.FLOAT);
    assertInstanceOf(FloatConverter.class, converter);
  }

  @Test
  void whenColumnTypeIsDouble_thenGetDoubleConverter() {
    ObjectConverter converter = ConverterHelper.getConverterForSqlType(Types.DOUBLE);
    assertInstanceOf(DoubleConverter.class, converter);
  }

  @Test
  void whenColumnTypeIsDecimal_thenGetBigDecimalConverter() {
    ObjectConverter converter = ConverterHelper.getConverterForSqlType(Types.DECIMAL);
    assertInstanceOf(BigDecimalConverter.class, converter);
  }

  @Test
  void whenColumnType_Other() {
    ObjectConverter converter = ConverterHelper.getConverterForSqlType(Types.DECIMAL);
    assertInstanceOf(BigDecimalConverter.class, converter);
  }

  @Test
  void testConvertSqlTypeToSpecificJavaType_NullObject_ReturnsNull() throws DatabricksSQLException {
    assertNull(ConverterHelper.convertSqlTypeToSpecificJavaType(Date.class, Types.DATE, null));
    assertNull(
        ConverterHelper.convertSqlTypeToSpecificJavaType(Timestamp.class, Types.TIMESTAMP, null));
    assertNull(ConverterHelper.convertSqlTypeToSpecificJavaType(LocalDate.class, Types.DATE, null));
    assertNull(ConverterHelper.convertSqlTypeToSpecificJavaType(String.class, Types.VARCHAR, null));
    assertNull(
        ConverterHelper.convertSqlTypeToSpecificJavaType(Integer.class, Types.INTEGER, null));
    assertNull(ConverterHelper.convertSqlTypeToSpecificJavaType(Long.class, Types.BIGINT, null));
    assertNull(ConverterHelper.convertSqlTypeToSpecificJavaType(Double.class, Types.DOUBLE, null));
    assertNull(
        ConverterHelper.convertSqlTypeToSpecificJavaType(BigDecimal.class, Types.DECIMAL, null));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "GEOMETRY",
        "GEOGRAPHY",
        "geometry",
        "Geography",
        "GEOMETRY(4326)",
        "GEOGRAPHY(4326)",
        "geometry (4326)",
        "  GEOMETRY  ",
        "\tGEOGRAPHY\n(4326)",
        "GEOMETRY(",
        "(GEOMETRY)",
        "GEOMETRYX",
        "GEOMETR",
        "XGEOMETRY",
        "GEO METRY",
        "GEOMETRY)",
        "STRING",
        "DECIMAL(10,2)",
        "ARRAY<GEOMETRY>",
        "",
        " ",
        "(",
        "GEOMETRYK",
        "ıNT",
        "GEOGRAPHŸ"
      })
  void isGeospatialBaseTypeNameMatchesLegacyParsing(String typeName) {
    String legacyBaseTypeName = typeName.split("\\(", 2)[0].trim().toUpperCase(Locale.ROOT);
    boolean expected =
        legacyBaseTypeName.equals("GEOMETRY") || legacyBaseTypeName.equals("GEOGRAPHY");
    assertEquals(expected, ConverterHelper.isGeospatialBaseTypeName(typeName), typeName);
  }

  @Test
  void getConverterForColumnTypeUsesTypeNameForGeospatialColumns() {
    assertInstanceOf(
        GeospatialConverter.class,
        ConverterHelper.getConverterForColumnType(Types.OTHER, "GEOMETRY(4326)"));
    assertInstanceOf(
        GeospatialConverter.class,
        ConverterHelper.getConverterForColumnType(Types.VARCHAR, " geography "));
    assertInstanceOf(
        BooleanConverter.class,
        ConverterHelper.getConverterForColumnType(Types.BOOLEAN, "BOOLEAN"));
    assertInstanceOf(
        DoubleConverter.class, ConverterHelper.getConverterForColumnType(Types.DOUBLE, null));
    assertInstanceOf(
        BigDecimalConverter.class,
        ConverterHelper.getConverterForColumnType(Types.DECIMAL, "DECIMAL(10,2)"));
  }
}
