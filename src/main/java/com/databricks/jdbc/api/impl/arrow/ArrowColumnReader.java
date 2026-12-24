package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.common.util.DatabricksTypeUtil.ARRAY;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.GEOGRAPHY;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.GEOMETRY;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.MAP;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.STRUCT;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.TIMESTAMP;
import static com.databricks.jdbc.common.util.DatabricksTypeUtil.VARIANT;

import com.databricks.jdbc.api.impl.converters.ArrowToJavaObjectConverter;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.time.LocalDate;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseLargeVariableWidthVector;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VarCharVector;

/**
 * Reads the JDBC value of one column straight from the Arrow vector of one record batch.
 *
 * <p>A reader exists only for column type and vector class pairs where it returns a value equal to,
 * and of the same class as, the value from {@link
 * ArrowToJavaObjectConverter#convertWithResolvedType}. Every other column is read with the
 * converter.
 */
abstract class ArrowColumnReader {
  /** Marks a column that has no reader in the current record batch. */
  static final ArrowColumnReader NONE =
      new ArrowColumnReader() {
        @Override
        Object read(int row) {
          throw new UnsupportedOperationException();
        }
      };

  private static final boolean LITTLE_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN;

  /** Returns the value in the given row of the vector, or null for SQL NULL. */
  abstract Object read(int row);

  /**
   * Returns the reader for a column, or {@link #NONE} if the column must be read with the
   * converter.
   *
   * @param vector the column vector of the current record batch
   * @param type the column type from the result manifest
   * @param arrowMetadata the column type text the converter would receive
   * @param manifestScale the DECIMAL scale from the result manifest, or null
   */
  static ArrowColumnReader forColumn(
      ValueVector vector, ColumnInfoTypeName type, String arrowMetadata, Long manifestScale) {
    if (type == null || overridesColumnType(arrowMetadata)) {
      return NONE;
    }
    Class<?> vectorClass = vector.getClass();
    switch (type) {
      case STRING:
        if (vectorClass == VarCharVector.class) {
          return new VarCharReader((VarCharVector) vector);
        }
        return vectorClass == LargeVarCharVector.class
            ? new LargeVarCharReader((LargeVarCharVector) vector)
            : NONE;
      case DECIMAL:
        return vectorClass == DecimalVector.class
            ? new DecimalReader((DecimalVector) vector, manifestScale)
            : NONE;
      case DATE:
        return vectorClass == DateDayVector.class ? new DateReader((DateDayVector) vector) : NONE;
      case BYTE:
        return vectorClass == TinyIntVector.class ? new ByteReader((TinyIntVector) vector) : NONE;
      case SHORT:
        return vectorClass == SmallIntVector.class
            ? new ShortReader((SmallIntVector) vector)
            : NONE;
      case INT:
        return vectorClass == IntVector.class ? new IntReader((IntVector) vector) : NONE;
      case LONG:
        return vectorClass == BigIntVector.class ? new LongReader((BigIntVector) vector) : NONE;
      case FLOAT:
        return vectorClass == Float4Vector.class ? new FloatReader((Float4Vector) vector) : NONE;
      case DOUBLE:
        return vectorClass == Float8Vector.class ? new DoubleReader((Float8Vector) vector) : NONE;
      case BOOLEAN:
        return vectorClass == BitVector.class ? new BooleanReader((BitVector) vector) : NONE;
      default:
        return NONE;
    }
  }

  /** Returns true if the converter replaces the column type based on this type text. */
  private static boolean overridesColumnType(String arrowMetadata) {
    return arrowMetadata != null
        && (arrowMetadata.startsWith(ARRAY)
            || arrowMetadata.startsWith(STRUCT)
            || arrowMetadata.startsWith(MAP)
            || arrowMetadata.startsWith(VARIANT)
            || arrowMetadata.startsWith(TIMESTAMP)
            || arrowMetadata.startsWith(GEOMETRY)
            || arrowMetadata.startsWith(GEOGRAPHY));
  }

  /** Decodes UTF-8 strings through a scratch array reused for every row of the batch. */
  private abstract static class StringReader extends ArrowColumnReader {
    private byte[] scratch = new byte[0];

    String decode(ArrowBuf data, long start, int length) {
      if (scratch.length < length) {
        scratch = new byte[length];
      }
      data.getBytes(start, scratch, 0, length);
      // Replaces malformed input with U+FFFD, as Arrow's Text.toString() does.
      return new String(scratch, 0, length, StandardCharsets.UTF_8);
    }
  }

  private static final class VarCharReader extends StringReader {
    private final VarCharVector vector;

    VarCharReader(VarCharVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      if (vector.isNull(row)) {
        return null;
      }
      ArrowBuf offsets = vector.getOffsetBuffer();
      long index = (long) row * BaseVariableWidthVector.OFFSET_WIDTH;
      int start = offsets.getInt(index);
      int end = offsets.getInt(index + BaseVariableWidthVector.OFFSET_WIDTH);
      return decode(vector.getDataBuffer(), start, end - start);
    }
  }

  private static final class LargeVarCharReader extends StringReader {
    private final LargeVarCharVector vector;

    LargeVarCharReader(LargeVarCharVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      if (vector.isNull(row)) {
        return null;
      }
      ArrowBuf offsets = vector.getOffsetBuffer();
      long index = (long) row * BaseLargeVariableWidthVector.OFFSET_WIDTH;
      long start = offsets.getLong(index);
      long end = offsets.getLong(index + BaseLargeVariableWidthVector.OFFSET_WIDTH);
      return decode(vector.getDataBuffer(), start, (int) (end - start));
    }
  }

  /**
   * Builds the BigDecimal from the unscaled value, then applies the manifest scale with HALF_UP
   * rounding as the converter does.
   */
  private static final class DecimalReader extends ArrowColumnReader {
    private final DecimalVector vector;
    private final int vectorScale;
    private final Integer manifestScale;

    DecimalReader(DecimalVector vector, Long manifestScale) {
      this.vector = vector;
      this.vectorScale = vector.getScale();
      this.manifestScale = manifestScale == null ? null : manifestScale.intValue();
    }

    @Override
    Object read(int row) {
      if (vector.isNull(row)) {
        return null;
      }
      BigDecimal value = null;
      if (LITTLE_ENDIAN) {
        ArrowBuf values = vector.getDataBuffer();
        long index = (long) row * DecimalVector.TYPE_WIDTH;
        long low = values.getLong(index);
        // The 128-bit value fits in a long when the high word only repeats the sign of the low.
        if (values.getLong(index + Long.BYTES) == (low >> 63)) {
          value = BigDecimal.valueOf(low, vectorScale);
        }
      }
      if (value == null) {
        value = vector.getObject(row); // BigInteger-based read for wider values
      }
      return manifestScale == null ? value : value.setScale(manifestScale, RoundingMode.HALF_UP);
    }
  }

  /** Returns a new java.sql.Date per call, built in the default time zone at call time. */
  private static final class DateReader extends ArrowColumnReader {
    private final DateDayVector vector;

    DateReader(DateDayVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Date.valueOf(LocalDate.ofEpochDay(vector.get(row)));
    }
  }

  private static final class ByteReader extends ArrowColumnReader {
    private final TinyIntVector vector;

    ByteReader(TinyIntVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Byte.valueOf(vector.get(row));
    }
  }

  private static final class ShortReader extends ArrowColumnReader {
    private final SmallIntVector vector;

    ShortReader(SmallIntVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Short.valueOf(vector.get(row));
    }
  }

  private static final class IntReader extends ArrowColumnReader {
    private final IntVector vector;

    IntReader(IntVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Integer.valueOf(vector.get(row));
    }
  }

  private static final class LongReader extends ArrowColumnReader {
    private final BigIntVector vector;

    LongReader(BigIntVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Long.valueOf(vector.get(row));
    }
  }

  private static final class FloatReader extends ArrowColumnReader {
    private final Float4Vector vector;

    FloatReader(Float4Vector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Float.valueOf(vector.get(row));
    }
  }

  private static final class DoubleReader extends ArrowColumnReader {
    private final Float8Vector vector;

    DoubleReader(Float8Vector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Double.valueOf(vector.get(row));
    }
  }

  private static final class BooleanReader extends ArrowColumnReader {
    private final BitVector vector;

    BooleanReader(BitVector vector) {
      this.vector = vector;
    }

    @Override
    Object read(int row) {
      return vector.isNull(row) ? null : Boolean.valueOf(vector.get(row) != 0);
    }
  }
}
