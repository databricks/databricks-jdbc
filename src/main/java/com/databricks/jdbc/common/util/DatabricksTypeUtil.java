package com.databricks.jdbc.common.util;

import static com.databricks.jdbc.common.DatabricksJdbcConstants.ARROW_METADATA_KEY;

import com.databricks.jdbc.api.impl.converters.TimeConverter;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.Nullable;
import com.databricks.jdbc.exception.DatabricksSQLFeatureNotSupportedException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.client.thrift.generated.TPrimitiveTypeEntry;
import com.databricks.jdbc.model.client.thrift.generated.TTypeDesc;
import com.databricks.jdbc.model.client.thrift.generated.TTypeEntry;
import com.databricks.jdbc.model.client.thrift.generated.TTypeId;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.Year;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAccumulator;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;

/**
 * Utility class for handling various type conversions and mappings between <a
 * href="https://docs.databricks.com/en/sql/language-manual/sql-ref-datatypes.html">Databricks-specific</a>
 * data types, SQL types, and Arrow types.
 */
public class DatabricksTypeUtil {

  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(DatabricksTypeUtil.class);
  private static final long MIN_SAFE_AD_MILLIS =
      Instant.parse("0001-02-01T00:00:00Z").toEpochMilli();
  private static final long MAX_SAFE_AD_MILLIS =
      Instant.parse("9999-12-01T00:00:00Z").toEpochMilli();
  private static final DateTimeFormatter ISO_YEAR =
      new DateTimeFormatterBuilder()
          .appendValue(ChronoField.YEAR, 4, 10, SignStyle.NORMAL)
          .toFormatter(Locale.ROOT);
  public static final String BIGINT = "BIGINT";
  public static final String LONG = "LONG";
  public static final String BINARY = "BINARY";
  public static final String BOOLEAN = "BOOLEAN";
  public static final String DATE = "DATE";
  public static final String DECIMAL = "DECIMAL";
  public static final String DOUBLE = "DOUBLE";
  public static final String FLOAT = "FLOAT";
  public static final String INT = "INT";
  public static final String BYTE = "BYTE";
  public static final String VOID = "VOID";
  public static final String SHORT = "SHORT";
  public static final String SMALLINT = "SMALLINT";
  public static final String NULL = "NULL";
  public static final String STRING = "STRING";
  public static final String TINYINT = "TINYINT";
  public static final String TIMESTAMP = "TIMESTAMP";
  public static final String TIME = "TIME";
  public static final String TIMESTAMP_NTZ = "TIMESTAMP_NTZ";
  public static final String MAP = "MAP";
  public static final String ARRAY = "ARRAY";
  public static final String STRUCT = "STRUCT";
  public static final String VARIANT = "VARIANT";
  public static final String CHAR = "CHAR";
  public static final String GEOMETRY = "GEOMETRY";
  public static final String GEOGRAPHY = "GEOGRAPHY";
  public static final String INTERVAL = "INTERVAL";
  public static final String VARCHAR = "VARCHAR";
  public static final String NVARCHAR = "NVARCHAR";
  public static final String NCHAR = "NCHAR";
  public static final String INTEGER = "INTEGER";
  public static final String NUMERIC = "NUMERIC";
  public static final String DEC = "DEC";
  public static final String REAL = "REAL";
  public static final String GEOMETRY_CLASS_NAME = "com.databricks.jdbc.api.IGeometry";
  public static final String GEOGRAPHY_CLASS_NAME = "com.databricks.jdbc.api.IGeography";
  public static final String MEASURE = "measure";
  private static final ArrayList<ColumnInfoTypeName> SIGNED_TYPES =
      new ArrayList<>(
          Arrays.asList(
              ColumnInfoTypeName.DECIMAL,
              ColumnInfoTypeName.DOUBLE,
              ColumnInfoTypeName.FLOAT,
              ColumnInfoTypeName.INT,
              ColumnInfoTypeName.LONG,
              ColumnInfoTypeName.SHORT,
              ColumnInfoTypeName.SMALLINT,
              ColumnInfoTypeName.TINYINT,
              ColumnInfoTypeName.BYTE,
              ColumnInfoTypeName.BIGINT));

  /**
   * Recovers {@link ColumnInfoTypeName#STRING} from a server type name/text when the enum type
   * could not be resolved (i.e. {@code getTypeName()} is null). A collated string column is
   * reported as {@code "STRING COLLATE UTF8_LCASE"}, which does not map to any {@link
   * ColumnInfoTypeName}; without this the value read NPEs and the metadata reports {@code OTHER}.
   *
   * <p>Matches on a word boundary so {@code "STRING"} and {@code "STRING COLLATE ..."} are
   * recovered but hypothetical future types such as {@code "STRINGVIEW"} are not. Case-insensitive
   * via {@link Locale#ROOT} so both sites (value and metadata paths) agree regardless of the case
   * the server emits.
   *
   * @param typeText the server type text (e.g. arrow metadata or {@code ColumnInfo.getTypeText()})
   * @return {@link ColumnInfoTypeName#STRING} if the text denotes a (possibly collated) string,
   *     otherwise {@code null}
   */
  public static ColumnInfoTypeName recoverStringType(String typeText) {
    if (typeText == null) {
      return null;
    }
    String upper = typeText.toUpperCase(Locale.ROOT);
    if (upper.equals(STRING) || upper.startsWith(STRING + " ") || upper.startsWith(STRING + "(")) {
      return ColumnInfoTypeName.STRING;
    }
    return null;
  }

  /**
   * Maps a SQL type name (as returned by DESCRIBE QUERY or schema metadata) to the corresponding
   * {@link ColumnInfoTypeName}. Handles canonical names, Databricks aliases, and standard SQL
   * aliases (VARCHAR, INTEGER, NUMERIC, DEC, REAL, NVARCHAR, NCHAR). Returns {@link
   * ColumnInfoTypeName#USER_DEFINED_TYPE} for unrecognized types.
   */
  public static ColumnInfoTypeName getColumnInfoType(String typeName) {
    if (isTimeType(typeName)) {
      return ColumnInfoTypeName.TIME;
    }
    switch (typeName) {
      case DatabricksTypeUtil.CHAR:
      case DatabricksTypeUtil.NCHAR:
      case DatabricksTypeUtil.STRING:
      case DatabricksTypeUtil.VARCHAR:
      case DatabricksTypeUtil.NVARCHAR:
        return ColumnInfoTypeName.STRING;
      case DatabricksTypeUtil.DATE:
        return ColumnInfoTypeName.DATE;
      case DatabricksTypeUtil.TIMESTAMP:
      case DatabricksTypeUtil.TIMESTAMP_NTZ:
        return ColumnInfoTypeName.TIMESTAMP;
      case DatabricksTypeUtil.SMALLINT:
      case DatabricksTypeUtil.SHORT:
        return ColumnInfoTypeName.SHORT;
      case DatabricksTypeUtil.TINYINT:
        return ColumnInfoTypeName.TINYINT;
      case DatabricksTypeUtil.BYTE:
        return ColumnInfoTypeName.BYTE;
      case DatabricksTypeUtil.INT:
      case DatabricksTypeUtil.INTEGER:
        return ColumnInfoTypeName.INT;
      case DatabricksTypeUtil.BIGINT:
      case DatabricksTypeUtil.LONG:
        return ColumnInfoTypeName.LONG;
      case DatabricksTypeUtil.FLOAT:
      case DatabricksTypeUtil.REAL:
        return ColumnInfoTypeName.FLOAT;
      case DatabricksTypeUtil.DOUBLE:
        return ColumnInfoTypeName.DOUBLE;
      case DatabricksTypeUtil.BINARY:
        return ColumnInfoTypeName.BINARY;
      case DatabricksTypeUtil.BOOLEAN:
        return ColumnInfoTypeName.BOOLEAN;
      case DatabricksTypeUtil.DECIMAL:
      case DatabricksTypeUtil.NUMERIC:
      case DatabricksTypeUtil.DEC:
        return ColumnInfoTypeName.DECIMAL;
      case DatabricksTypeUtil.STRUCT:
        return ColumnInfoTypeName.STRUCT;
      case DatabricksTypeUtil.ARRAY:
        return ColumnInfoTypeName.ARRAY;
      case DatabricksTypeUtil.VOID:
      case DatabricksTypeUtil.NULL:
        return ColumnInfoTypeName.NULL;
      case DatabricksTypeUtil.MAP:
        return ColumnInfoTypeName.MAP;
      case DatabricksTypeUtil.INTERVAL:
        return ColumnInfoTypeName.INTERVAL;
      case DatabricksTypeUtil.VARIANT:
        return ColumnInfoTypeName.VARIANT;
      case DatabricksTypeUtil.GEOMETRY:
        return ColumnInfoTypeName.GEOMETRY;
      case DatabricksTypeUtil.GEOGRAPHY:
        return ColumnInfoTypeName.GEOGRAPHY;
    }
    // Handle INTERVAL sub-types like "INTERVAL DAY TO SECOND"
    if (typeName.startsWith(DatabricksTypeUtil.INTERVAL)) {
      return ColumnInfoTypeName.INTERVAL;
    }
    return ColumnInfoTypeName.USER_DEFINED_TYPE;
  }

  public static int getColumnType(ColumnInfoTypeName typeName) {
    if (typeName == null) {
      return Types.OTHER;
    }
    switch (typeName) {
      case TINYINT:
      case BYTE:
        return Types.TINYINT;
      case SMALLINT:
      case SHORT:
        return Types.SMALLINT;
      case INT:
        return Types.INTEGER;
      case LONG:
      case BIGINT:
        return Types.BIGINT;
      case VOID:
        return Types.OTHER;
      case FLOAT:
        return Types.FLOAT;
      case DOUBLE:
        return Types.DOUBLE;
      case DECIMAL:
        return Types.DECIMAL;
      case BINARY:
        return Types.BINARY;
      case BOOLEAN:
        return Types.BOOLEAN;
      case CHAR:
        return Types.CHAR;
      case STRING:
      case MAP:
      case INTERVAL:
      case NULL:
        return Types.VARCHAR;
      case TIMESTAMP:
        return Types.TIMESTAMP;
      case TIME:
        return Types.TIME;
      case DATE:
        return Types.DATE;
      case STRUCT:
        return Types.STRUCT;
      case ARRAY:
        return Types.ARRAY;
      case VARIANT:
      case GEOMETRY:
      case GEOGRAPHY:
      case USER_DEFINED_TYPE:
        return Types.OTHER;
      default:
        String errorMsg = "Unknown column type: " + typeName;
        LOGGER.error(errorMsg);
        throw new IllegalStateException(errorMsg);
    }
  }

  public static String getColumnTypeClassName(ColumnInfoTypeName typeName) {
    if (typeName == null) {
      return "null";
    }
    switch (typeName) {
      case BYTE:
      case SHORT:
      case SMALLINT:
        return "java.lang.Short";
      case INT:
        return "java.lang.Integer";
      case TINYINT:
        return "java.lang.Byte";
      case BIGINT:
      case LONG:
        return "java.lang.Long";
      case FLOAT:
        return "java.lang.Float";
      case DOUBLE:
        return "java.lang.Double";
      case DECIMAL:
        return "java.math.BigDecimal";
      case BINARY:
        return "[B";
      case BOOLEAN:
        return "java.lang.Boolean";
      case CHAR:
      case STRING:
      case INTERVAL:
      case VARIANT:
      case USER_DEFINED_TYPE:
        return "java.lang.String";
      case TIMESTAMP:
        return "java.sql.Timestamp";
      case TIME:
        return TimeConverter.DEFAULT_OBJECT_CLASS.getName();
      case DATE:
        return "java.sql.Date";
      case STRUCT:
        return "java.sql.Struct";
      case ARRAY:
        return "java.sql.Array";
      case GEOMETRY:
        return GEOMETRY_CLASS_NAME;
      case GEOGRAPHY:
        return GEOGRAPHY_CLASS_NAME;
      case NULL:
      case VOID:
        return "null";
      case MAP:
        return "java.util.Map";
      default:
        String errorMsg = "Unknown column type class name: " + typeName;
        LOGGER.error(errorMsg);
        throw new IllegalStateException(errorMsg);
    }
  }

  /*
   * Returns default precision and scale based on column type. For string columns, returns the default string col length in precision.
   */
  public static int[] getBasePrecisionAndScale(int columnType, IDatabricksConnectionContext ctx) {
    if (columnType == Types.VARCHAR || columnType == Types.CHAR) {
      return new int[] {ctx.getDefaultStringColumnLength(), 0};
    }
    return new int[] {
      DatabricksTypeUtil.getPrecision(columnType), DatabricksTypeUtil.getScale(columnType)
    };
  }

  private static int calculateDisplaySize(int scale, int precision) {
    // scale = precision => only fractional digits. +3 for decimal point, sign and leading zero
    // scale = 0 => only integral part. +1 for sign
    // scale > 0 => both integral and fractional part. +2 for sign and decimal point
    return scale == precision ? precision + 3 : scale == 0 ? precision + 1 : precision + 2;
  }

  public static int getDisplaySize(ColumnInfoTypeName typeName, int precision, int scale) {
    if (typeName == null) {
      return 255;
    }
    switch (typeName) {
      case BYTE:
        return 4;
      case SHORT:
      case INT:
      case LONG:
      case BINARY:
        return precision + 1; // including negative sign
      case CHAR:
      case STRING:
        return precision;
      case FLOAT:
        return 14;
      case DOUBLE:
        return 24;
      case DECIMAL:
        return calculateDisplaySize(scale, precision);
      case BOOLEAN:
        return 1; // 0 or 1
      case TIMESTAMP:
        return 29; // as per
        // https://docs.oracle.com/en/java/javase/21/docs/api/java.sql/java/sql/Timestamp.html#toString()
      case DATE:
        return 10;
      case TIME:
        return 8 + (scale > 0 ? scale + 1 : 0);
      case NULL:
        return 4; // Length of `NULL`
      case ARRAY:
      case STRUCT:
      case GEOMETRY:
      case GEOGRAPHY:
      default:
        return 255;
    }
  }

  /**
   * Returns the display size for a given SQL type and precision. This method is used only in
   * pre-defined result set metadata flow.
   *
   * @param sqlType the SQL type as defined in {@link java.sql.Types}
   * @param precision the precision of the column
   * @return the display size for the given SQL type and precision
   */
  public static int getDisplaySize(int sqlType, int precision) {
    switch (sqlType) {
      case Types.TIME:
        return precision;
      case Types.SMALLINT:
      case Types.INTEGER:
        return precision + 1;
      case Types.CHAR:
        return precision;
      case Types.BOOLEAN:
        return 5;
      case Types.BIT:
        return 1;
      case Types.VARCHAR:
        return 128;
      default:
        return 255; // Default size for unhandled types
    }
  }

  public static int getMetadataColPrecision(Integer columnType) {
    switch (columnType) {
      case Types.SMALLINT:
        return 5;
      case Types.INTEGER:
        return 10;
      case Types.CHAR:
      case Types.BOOLEAN:
      case Types.BIT:
        return 1;
      case Types.VARCHAR:
        return 128;
      default:
        return 255;
    }
  }

  public static int getPrecision(Integer columnType) {
    if (columnType == null) {
      return 0;
    }
    switch (columnType) {
      case Types.TINYINT:
        return 3;
      case Types.SMALLINT:
        return 5;
      case Types.INTEGER:
      case Types.DATE:
      case Types.DECIMAL:
        return 10;
      case Types.BIGINT:
        return 19;
      case Types.CHAR:
      case Types.BOOLEAN:
      case Types.BINARY:
        return 1;
      case Types.FLOAT:
        return 7;
      case Types.DOUBLE:
        return 15;
      case Types.TIMESTAMP:
        return 29;
      case Types.ARRAY:
      case Types.LONGNVARCHAR:
      case Types.STRUCT:
      default:
        return 255;
    }
  }

  public static int getScale(Integer columnType) {
    if (columnType == null) {
      return 0;
    }
    return columnType == Types.TIMESTAMP ? 9 : 0;
  }

  public static boolean isSigned(ColumnInfoTypeName typeName) {
    return SIGNED_TYPES.contains(typeName);
  }

  public static Nullable getNullableFromValue(Integer isNullable) {
    if (isNullable == null) {
      return Nullable.UNKNOWN;
    } else if (isNullable == 0) {
      return Nullable.NO_NULLS;
    } else if (isNullable == 1) {
      return Nullable.NULLABLE;
    } else {
      return Nullable.UNKNOWN;
    }
  }

  /**
   * Converts SQL type into Databricks type as defined <a
   * href="https://docs.databricks.com/en/sql/language-manual/sql-ref-datatypes.html">here</a>
   *
   * @param sqlType SQL type input
   * @return databricks type
   */
  public static String getDatabricksTypeFromSQLType(int sqlType) {
    switch (sqlType) {
      case Types.CHAR:
        return DatabricksTypeUtil.CHAR;
      case Types.ARRAY:
        return ARRAY;
      case Types.BIGINT:
        return LONG;
      case Types.BINARY:
      case Types.VARBINARY:
      case Types.LONGVARBINARY:
        return BINARY;
      case Types.DATE:
        return DATE;
      case Types.DECIMAL:
      case Types.NUMERIC:
        return DECIMAL; // Databricks treats NUMERIC as DECIMAL
      case Types.BIT:
      case Types.BOOLEAN:
        return BOOLEAN;
      case Types.DOUBLE:
        return DOUBLE;
      case Types.FLOAT:
      case Types.REAL: // REAL is float(24)
        return FLOAT;
      case Types.INTEGER:
        return INT;
      case Types.VARCHAR:
      case Types.LONGVARCHAR:
      case Types.NVARCHAR:
      case Types.LONGNVARCHAR:
        return STRING;
      case Types.TIMESTAMP:
        return TIMESTAMP_NTZ;
      case Types.TIMESTAMP_WITH_TIMEZONE:
        return TIMESTAMP;
      case Types.STRUCT:
        return STRUCT;
      case Types.TINYINT:
        return TINYINT;
      case Types.SMALLINT:
        return SMALLINT;
      default:
        // TODO: Handle more SQL types
        return NULL;
    }
  }

  /**
   * Infers Databricks type from class of given object as defined in <a
   * href="https://docs.databricks.com/en/sql/language-manual/sql-ref-datatypes.html">here</a>
   *
   * @param obj input object
   * @return inferred Databricks type
   */
  public static String inferDatabricksType(Object obj) {
    String type = null;
    if (obj == null) {
      type = VOID;
    } else if (obj instanceof Long) {
      type = BIGINT;
    } else if (obj instanceof Short) {
      type = SMALLINT;
    } else if (obj instanceof Byte) {
      type = TINYINT;
    } else if (obj instanceof Float) {
      type = FLOAT;
    } else if (obj instanceof String) {
      type = STRING;
    } else if (obj instanceof Integer) {
      type = INT;
    } else if (isTimestamp(obj)) {
      type = TIMESTAMP;
    } else if (isDate(obj)) {
      type = DATE;
    } else if (obj instanceof Double) {
      type = DOUBLE;
    }
    // TODO: Handle more object types
    return type;
  }

  public static boolean isTimestamp(Object obj) {
    return obj instanceof java.sql.Timestamp
        || obj instanceof java.time.LocalDateTime
        || obj instanceof java.time.Instant
        || obj instanceof java.time.OffsetDateTime
        || obj instanceof java.time.ZonedDateTime;
  }

  public static String getParameterValueString(ColumnInfoTypeName type, Object value) {
    if (value == null) {
      return null;
    }
    if (value.getClass() == java.sql.Timestamp.class || value.getClass() == java.sql.Date.class) {
      long millis = ((java.util.Date) value).getTime();
      if (millis >= MIN_SAFE_AD_MILLIS && millis <= MAX_SAFE_AD_MILLIS) {
        return value.toString();
      }
      Calendar calendar = new GregorianCalendar();
      calendar.setTime((java.util.Date) value);
      int year = calendar.get(Calendar.YEAR);
      if (calendar.get(Calendar.ERA) == GregorianCalendar.BC) {
        year = 1 - year;
      }
      String text = value.toString();
      return year > 0 && year <= 9999
          ? text
          : ISO_YEAR.format(Year.of(year)) + text.substring(text.indexOf('-'));
    }
    if (type == ColumnInfoTypeName.TIMESTAMP) {
      OffsetDateTime timestamp =
          value instanceof ZonedDateTime
              ? ((ZonedDateTime) value).toOffsetDateTime()
              : value instanceof OffsetDateTime ? (OffsetDateTime) value : null;
      if (timestamp != null) {
        return timestamp.getSecond() == 0 && timestamp.getNano() == 0
            ? timestamp.toLocalDateTime() + ":00" + timestamp.getOffset()
            : timestamp.toString();
      }
    }
    return value.toString();
  }

  public static boolean isDate(Object obj) {
    return obj instanceof java.sql.Date || obj instanceof java.time.LocalDate;
  }

  public static boolean isTemporalType(Object obj) {
    return isTimestamp(obj) || isDate(obj);
  }

  public static boolean isTimeType(String typeName) {
    if (typeName == null) {
      return false;
    }
    String normalized = typeName.trim();
    return normalized.equalsIgnoreCase(TIME) || normalized.regionMatches(true, 0, "TIME(", 0, 5);
  }

  public static int[] getTimePrecisionAndScale(String typeText) {
    int open = typeText == null ? -1 : typeText.indexOf('(');
    int close = open < 0 ? -1 : typeText.indexOf(')', open);
    int scale = 6;
    if (close > open && open >= 0) {
      try {
        int parsed = Integer.parseInt(typeText.substring(open + 1, close).trim());
        if (parsed >= 0 && parsed <= 9) {
          scale = parsed;
        }
      } catch (NumberFormatException ignored) {
      }
    }
    return new int[] {8 + (scale > 0 ? scale + 1 : 0), scale};
  }

  public static String getArrowTypeText(Field field) {
    String typeText = field.getMetadata().get(ARROW_METADATA_KEY);
    String precision = field.getMetadata().get("SPARK::time::precision");
    if ((typeText == null || TIME.equalsIgnoreCase(typeText)) && precision != null) {
      return "TIME(" + precision + ")";
    }
    if (typeText == null && field.getType() instanceof ArrowType.Time) {
      return "TIME(" + getTimeScale(((ArrowType.Time) field.getType()).getUnit()) + ")";
    }
    return typeText;
  }

  private static int getTimeScale(TimeUnit unit) {
    switch (unit) {
      case SECOND:
        return 0;
      case MILLISECOND:
        return 3;
      case MICROSECOND:
        return 6;
      case NANOSECOND:
        return 9;
      default:
        throw new IllegalArgumentException("Unsupported TIME unit: " + unit);
    }
  }

  public static TPrimitiveTypeEntry getTPrimitiveTypeOrDefault(TTypeDesc typeDesc) {
    TPrimitiveTypeEntry defaultPrimitiveTypeEntry = new TPrimitiveTypeEntry(TTypeId.STRING_TYPE);
    return Optional.ofNullable(typeDesc)
        .map(TTypeDesc::getTypes)
        .map(t -> t.get(0))
        .map(TTypeEntry::getPrimitiveEntry)
        .orElse(defaultPrimitiveTypeEntry);
  }

  public static ArrowType mapThriftToArrowType(TTypeId typeId) throws SQLException {
    switch (typeId) {
      case BOOLEAN_TYPE:
        return ArrowType.Bool.INSTANCE;
      case TINYINT_TYPE:
        return new ArrowType.Int(8, true);
      case SMALLINT_TYPE:
        return new ArrowType.Int(16, true);
      case INT_TYPE:
        return new ArrowType.Int(32, true);
      case BIGINT_TYPE:
        return new ArrowType.Int(64, true);
      case FLOAT_TYPE:
        return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
      case DOUBLE_TYPE:
        return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
      case INTERVAL_DAY_TIME_TYPE:
      case INTERVAL_YEAR_MONTH_TYPE:
      case STRING_TYPE:
      case ARRAY_TYPE:
      case MAP_TYPE:
      case STRUCT_TYPE:
      case USER_DEFINED_TYPE:
      case DECIMAL_TYPE:
      case UNION_TYPE:
      case VARCHAR_TYPE:
      case CHAR_TYPE:
        return ArrowType.Utf8.INSTANCE;
      case TIMESTAMP_TYPE:
        return new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
      case BINARY_TYPE:
        return ArrowType.Binary.INSTANCE;
      case DATE_TYPE:
        return new ArrowType.Date(DateUnit.DAY);
      case NULL_TYPE:
        return ArrowType.Null.INSTANCE;
      default:
        throw new DatabricksSQLFeatureNotSupportedException(
            "Unsupported mapping of Thrift to ArrowType: " + typeId);
    }
  }

  /**
   * Custom Numbers with non-decimal text fall back to {@code doubleValue()}, which can lose
   * precision beyond about 15-17 significant digits.
   */
  public static BigDecimal toBigDecimal(Object value) {
    if (value instanceof BigDecimal) {
      return (BigDecimal) value;
    }
    if (value instanceof BigInteger) {
      return new BigDecimal((BigInteger) value);
    }
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long
        || value instanceof AtomicInteger
        || value instanceof AtomicLong
        || value instanceof LongAccumulator
        || value instanceof LongAdder) {
      return BigDecimal.valueOf(((Number) value).longValue());
    }
    if (value instanceof Float) {
      return new BigDecimal(Float.toString((Float) value));
    }
    if (value instanceof Double
        || value instanceof DoubleAdder
        || value instanceof DoubleAccumulator) {
      return new BigDecimal(Double.toString(((Number) value).doubleValue()));
    }
    if (value instanceof Number) {
      try {
        return new BigDecimal(value.toString().trim());
      } catch (NumberFormatException exception) {
        return BigDecimal.valueOf(((Number) value).doubleValue());
      }
    }
    return new BigDecimal(value.toString().trim());
  }

  public static boolean isDecimalWithinBounds(BigDecimal value) {
    long scale = value.scale();
    long normalizedScale = Math.max(0, scale);
    long normalizedPrecision = Math.max(value.precision() - Math.min(0, scale), normalizedScale);
    return normalizedPrecision <= 38 && normalizedScale <= 38;
  }

  public static BigDecimal normalizeDecimal(BigDecimal value, boolean validatePrecision) {
    if (!isDecimalWithinBounds(value)) {
      if (!validatePrecision) {
        return value;
      }
      if (value.signum() == 0) {
        return BigDecimal.ZERO;
      }
      long integerDigits = (long) value.precision() - value.scale();
      if (integerDigits > 38) {
        throw new ArithmeticException("DECIMAL precision and scale must not exceed 38");
      }
      int targetScale = (int) Math.max(0, Math.min(value.scale(), 38 - Math.max(integerDigits, 0)));
      if ((long) value.scale() - targetScale >= value.precision()) {
        throw new ArithmeticException("DECIMAL precision and scale must not exceed 38");
      }
      value = value.setScale(targetScale, RoundingMode.UNNECESSARY);
    }
    return value.scale() < 0 ? value.setScale(0) : value;
  }

  /*
   * Returns the Databricks type string for a given BigDecimal object.
   * Format: DECIMAL(p,s) where p is the precision and s is the scale.
   * Note: precision cannot be less than scale.
   */
  public static String getDecimalTypeString(BigDecimal bd) {
    int precision = bd.precision();
    int scale = bd.scale();
    if (precision < scale) {
      // In type(p,q) -> p should not be less than q. case BigDecimal("0.00")
      precision = scale;
    }
    return DECIMAL + "(" + precision + "," + scale + ")";
  }

  /**
   * Checks if the given type name represents a complex type (ARRAY, MAP, STRUCT).
   *
   * @param typeName The type name to check
   * @return true if the type name starts with ARRAY, MAP, or STRUCT
   */
  public static boolean isComplexType(String typeName) {
    return typeName.startsWith(ARRAY) || typeName.startsWith(MAP) || typeName.startsWith(STRUCT);
  }

  /**
   * Checks if the given type name represents a geospatial type (GEOMETRY, GEOGRAPHY).
   *
   * @param typeName The type name to check
   * @return true if the type name starts with GEOMETRY or GEOGRAPHY
   */
  public static boolean isGeospatialType(String typeName) {
    return typeName.startsWith(GEOMETRY) || typeName.startsWith(GEOGRAPHY);
  }

  /**
   * Returns the type keyword that the given type name starts with: ARRAY, MAP, STRUCT, VARIANT,
   * TIMESTAMP (which also covers TIMESTAMP_NTZ), GEOMETRY or GEOGRAPHY. The match is
   * case-sensitive, as {@link String#startsWith} is. The first character selects the only keywords
   * that can match, so at most two prefix comparisons are made.
   *
   * @param typeName the type name or Arrow type text, not null
   * @return the matching keyword, or null if the type name starts with none of them
   */
  public static ColumnInfoTypeName typeKeywordPrefix(String typeName) {
    if (typeName.isEmpty()) {
      return null;
    }
    switch (typeName.charAt(0)) {
      case 'A':
        return typeName.startsWith(ARRAY) ? ColumnInfoTypeName.ARRAY : null;
      case 'G':
        if (typeName.startsWith(GEOMETRY)) {
          return ColumnInfoTypeName.GEOMETRY;
        }
        return typeName.startsWith(GEOGRAPHY) ? ColumnInfoTypeName.GEOGRAPHY : null;
      case 'M':
        return typeName.startsWith(MAP) ? ColumnInfoTypeName.MAP : null;
      case 'S':
        return typeName.startsWith(STRUCT) ? ColumnInfoTypeName.STRUCT : null;
      case 'T':
        return typeName.startsWith(TIMESTAMP) ? ColumnInfoTypeName.TIMESTAMP : null;
      case 'V':
        return typeName.startsWith(VARIANT) ? ColumnInfoTypeName.VARIANT : null;
      default:
        return null;
    }
  }
}
