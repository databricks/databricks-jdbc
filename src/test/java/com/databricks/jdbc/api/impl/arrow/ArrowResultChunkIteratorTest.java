package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.TestConstants.TEST_STATEMENT_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.databricks.jdbc.api.impl.converters.ArrowToJavaObjectConverter;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.service.sql.BaseChunkInfo;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.TimeZone;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.DatabricksBufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.NullVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Compares {@link ArrowResultChunkIterator} step by step with the per-row algorithm it replaced,
 * over batch layouts with empty batches and chunk row counts below, equal to and above the rows in
 * the batches, and its typed column readers with the converter they bypass.
 */
class ArrowResultChunkIteratorTest {
  private static final ColumnInfo INT_COLUMN = new ColumnInfo();
  private static final byte[][] STRING_VALUES = {
    "plain ascii".getBytes(StandardCharsets.UTF_8),
    "héllo wörld".getBytes(StandardCharsets.UTF_8),
    "日本語のテキスト".getBytes(StandardCharsets.UTF_8),
    "emoji 😀 and 𝄞".getBytes(StandardCharsets.UTF_8),
    "x".repeat(10_000).getBytes(StandardCharsets.UTF_8),
    // shorter than the previous value, so stale scratch bytes would show
    "short".getBytes(StandardCharsets.UTF_8),
    new byte[0],
    null,
    // malformed UTF-8: lone lead byte, invalid byte, encoded surrogate, truncated sequences,
    // overlong encoding, stray continuation byte and a code point above U+10FFFF
    {(byte) 0xC3},
    {(byte) 0xFF, 'a'},
    {(byte) 0xED, (byte) 0xA0, (byte) 0x80},
    {(byte) 0xF0, (byte) 0x9F, (byte) 0x98},
    {'a', (byte) 0xE2, (byte) 0x82},
    {(byte) 0xC0, (byte) 0xAF},
    {'a', (byte) 0x80, 'b'},
    {(byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80},
  };
  private final BufferAllocator allocator = new RootAllocator();
  private final List<ValueVector> vectors = new ArrayList<>();
  private BufferAllocator parameterAllocator;

  /** The allocators chunks are parsed into: off-heap Arrow memory and the driver's heap memory. */
  enum AllocatorKind {
    ROOT,
    HEAP;

    BufferAllocator create() {
      return this == ROOT ? new RootAllocator() : new DatabricksBufferAllocator();
    }
  }

  @AfterEach
  void tearDown() {
    vectors.forEach(ValueVector::close);
    if (parameterAllocator != null) {
      parameterAllocator.close();
    }
    allocator.close();
  }

  @Test
  void matchesPreviousAlgorithmOnEdgeLayouts() throws Exception {
    int[][] layouts = {
      {},
      {0},
      {0, 0},
      {1},
      {3},
      {3, 2},
      {0, 3},
      {3, 0},
      {0, 2, 0, 2, 0},
      {2, 0, 0, 1},
      {1, 1, 1, 1},
      {4096, 4096, 17},
    };
    for (int[] layout : layouts) {
      long total = Arrays.stream(layout).sum();
      for (long numRows : new long[] {0, 1, total - 1, total, total + 1, total + 5}) {
        if (numRows >= 0) {
          assertSameSteps(layout, numRows, false);
          assertSameSteps(layout, numRows, true);
        }
      }
    }
  }

  @Test
  void matchesPreviousAlgorithmOnRandomLayouts() throws Exception {
    Random random = new Random(1785);
    for (int i = 0; i < 300; i++) {
      int[] layout = new int[random.nextInt(6)];
      for (int b = 0; b < layout.length; b++) {
        layout[b] = random.nextInt(4) == 0 ? 0 : random.nextInt(6);
      }
      long total = Arrays.stream(layout).sum();
      long numRows = random.nextInt((int) total + 4);
      assertSameSteps(layout, numRows, random.nextBoolean());
    }
  }

  @Test
  void stopsAtChunkRowCountInsideBatch() throws Exception {
    ArrowResultChunkIterator iterator = chunk(new int[] {5, 5}, 7).getChunkIterator();
    for (int expected : new int[] {0, 1, 2, 3, 4, 1000, 1001}) {
      assertEquals(true, iterator.nextRow());
      assertEquals(expected, valueAt(iterator));
    }
    assertFalse(iterator.hasNextRow());
    assertFalse(iterator.nextRow());
    assertEquals(1001, valueAt(iterator));
  }

  @ParameterizedTest
  @EnumSource(AllocatorKind.class)
  void stringReadersMatchConverter(AllocatorKind kind) throws Exception {
    BufferAllocator allocator = useAllocator(kind);
    VarCharVector varChars = track(new VarCharVector("s", allocator));
    LargeVarCharVector largeVarChars = track(new LargeVarCharVector("s", allocator));
    for (int i = 0; i < STRING_VALUES.length; i++) {
      if (STRING_VALUES[i] != null) {
        varChars.setSafe(i, STRING_VALUES[i]);
        largeVarChars.setSafe(i, STRING_VALUES[i]);
      }
    }
    varChars.setValueCount(STRING_VALUES.length);
    largeVarChars.setValueCount(STRING_VALUES.length);

    assertReaderMatchesConverter(varChars, column(ColumnInfoTypeName.STRING, "STRING"), "STRING");
    assertReaderMatchesConverter(
        largeVarChars, column(ColumnInfoTypeName.STRING, "STRING"), "STRING");
  }

  @ParameterizedTest
  @EnumSource(AllocatorKind.class)
  void decimalReaderMatchesConverter(AllocatorKind kind) throws Exception {
    BigInteger longMax = BigInteger.valueOf(Long.MAX_VALUE);
    BigInteger longMin = BigInteger.valueOf(Long.MIN_VALUE);
    BigInteger[] unscaledValues = {
      // 1.2250 rounds to 1.23 with HALF_UP but to 1.22 with HALF_EVEN
      BigInteger.valueOf(12_250),
      BigInteger.valueOf(-12_250),
      BigInteger.valueOf(12_345),
      BigInteger.ZERO,
      // the widest values that fit in 64 bits, and the first ones past them
      longMax,
      longMin,
      longMax.add(BigInteger.ONE),
      longMin.subtract(BigInteger.ONE),
      BigInteger.TEN.pow(30),
      BigInteger.TEN.pow(30).negate(),
      BigInteger.TEN.pow(38).subtract(BigInteger.ONE),
      null,
    };
    DecimalVector decimals = track(new DecimalVector("d", useAllocator(kind), 38, 4));
    decimals.allocateNew(unscaledValues.length);
    for (int i = 0; i < unscaledValues.length; i++) {
      if (unscaledValues[i] != null) {
        decimals.setSafe(i, new BigDecimal(unscaledValues[i], 4));
      }
    }
    decimals.setValueCount(unscaledValues.length);

    for (Long manifestScale : new Long[] {4L, 2L, null}) {
      ColumnInfo info =
          column(ColumnInfoTypeName.DECIMAL, "DECIMAL(38,4)")
              .setTypePrecision(38L)
              .setTypeScale(manifestScale);
      assertReaderMatchesConverter(decimals, info, "DECIMAL(38,4)");
    }
  }

  @ParameterizedTest
  @EnumSource(AllocatorKind.class)
  void dateReaderMatchesConverterInTheDefaultTimeZoneAtCallTime(AllocatorKind kind)
      throws Exception {
    LocalDate[] dates = {
      LocalDate.of(1970, 1, 1),
      LocalDate.of(2024, 2, 29),
      // midnight does not exist in America/Sao_Paulo on this day
      LocalDate.of(2018, 11, 4),
      // skipped by the Julian-Gregorian cutover, and older hybrid-calendar dates
      LocalDate.of(1582, 10, 10),
      LocalDate.of(1500, 3, 1),
      LocalDate.of(1, 1, 1),
      LocalDate.of(-44, 3, 15),
      null,
    };
    DateDayVector days = track(new DateDayVector("d", useAllocator(kind)));
    days.allocateNew(dates.length);
    for (int i = 0; i < dates.length; i++) {
      if (dates[i] != null) {
        days.setSafe(i, (int) dates[i].toEpochDay());
      }
    }
    days.setValueCount(dates.length);
    ColumnInfo info = column(ColumnInfoTypeName.DATE, "DATE");

    TimeZone original = TimeZone.getDefault();
    try {
      for (String zone : new String[] {"UTC", "America/Sao_Paulo", "Asia/Kolkata"}) {
        TimeZone.setDefault(TimeZone.getTimeZone(zone));
        assertReaderMatchesConverter(days, info, "DATE");
      }

      ArrowResultChunkIterator iterator =
          chunkOf(List.of("DATE"), List.of(List.of(days))).getChunkIterator();
      iterator.nextRow();
      ArrowColumnReader reader = iterator.getColumnReader(0, info);
      int row = iterator.getRowInRecordBatch();
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      Date utc = (Date) reader.read(row);
      assertNotSame(utc, reader.read(row));
      TimeZone.setDefault(TimeZone.getTimeZone("America/Sao_Paulo"));
      Date saoPaulo = (Date) reader.read(row);
      assertSameValue(
          ArrowToJavaObjectConverter.convertWithResolvedType(
              days, row, ColumnInfoTypeName.DATE, "DATE", info, true, null),
          saoPaulo,
          "after a default time zone change");
      assertNotEquals(utc.getTime(), saoPaulo.getTime());
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @ParameterizedTest
  @EnumSource(AllocatorKind.class)
  void primitiveReadersMatchConverter(AllocatorKind kind) throws Exception {
    BufferAllocator allocator = useAllocator(kind);
    // The last row of every vector is null.
    TinyIntVector tinyInts = track(new TinyIntVector("v", allocator));
    tinyInts.allocateNew(4);
    tinyInts.set(0, Byte.MIN_VALUE);
    tinyInts.set(1, Byte.MAX_VALUE);
    tinyInts.set(2, 0);
    tinyInts.setValueCount(4);
    SmallIntVector smallInts = track(new SmallIntVector("v", allocator));
    smallInts.allocateNew(4);
    smallInts.set(0, Short.MIN_VALUE);
    smallInts.set(1, Short.MAX_VALUE);
    smallInts.set(2, 0);
    smallInts.setValueCount(4);
    IntVector ints = track(new IntVector("v", allocator));
    ints.allocateNew(4);
    ints.set(0, Integer.MIN_VALUE);
    ints.set(1, Integer.MAX_VALUE);
    ints.set(2, 0);
    ints.setValueCount(4);
    BigIntVector bigInts = track(new BigIntVector("v", allocator));
    bigInts.allocateNew(4);
    bigInts.set(0, Long.MIN_VALUE);
    bigInts.set(1, Long.MAX_VALUE);
    bigInts.set(2, 0L);
    bigInts.setValueCount(4);
    float[] floatValues = {
      Float.MIN_VALUE, Float.MAX_VALUE, -Float.MAX_VALUE, Float.NaN, -0.0f, Float.NEGATIVE_INFINITY
    };
    Float4Vector floats = track(new Float4Vector("v", allocator));
    floats.allocateNew(floatValues.length + 1);
    double[] doubleValues = {
      Double.MIN_VALUE,
      Double.MAX_VALUE,
      -Double.MAX_VALUE,
      Double.NaN,
      -0.0,
      Double.NEGATIVE_INFINITY
    };
    Float8Vector doubles = track(new Float8Vector("v", allocator));
    doubles.allocateNew(doubleValues.length + 1);
    for (int i = 0; i < floatValues.length; i++) {
      floats.set(i, floatValues[i]);
      doubles.set(i, doubleValues[i]);
    }
    floats.setValueCount(floatValues.length + 1);
    doubles.setValueCount(doubleValues.length + 1);
    BitVector booleans = track(new BitVector("v", allocator));
    booleans.allocateNew(3);
    booleans.set(0, 1);
    booleans.set(1, 0);
    booleans.setValueCount(3);

    assertReaderMatchesConverter(tinyInts, column(ColumnInfoTypeName.BYTE, "TINYINT"), "TINYINT");
    assertReaderMatchesConverter(
        smallInts, column(ColumnInfoTypeName.SHORT, "SMALLINT"), "SMALLINT");
    assertReaderMatchesConverter(ints, column(ColumnInfoTypeName.INT, "INT"), "INT");
    assertReaderMatchesConverter(bigInts, column(ColumnInfoTypeName.LONG, "BIGINT"), "BIGINT");
    assertReaderMatchesConverter(floats, column(ColumnInfoTypeName.FLOAT, "FLOAT"), "FLOAT");
    assertReaderMatchesConverter(doubles, column(ColumnInfoTypeName.DOUBLE, "DOUBLE"), "DOUBLE");
    assertReaderMatchesConverter(
        booleans, column(ColumnInfoTypeName.BOOLEAN, "BOOLEAN"), "BOOLEAN");
  }

  @Test
  void readersAreReboundForEachRecordBatch() throws Exception {
    ColumnInfo info = column(ColumnInfoTypeName.STRING, "STRING");
    ArrowResultChunkIterator iterator =
        chunkOf(
                List.of("STRING"),
                List.of(
                    List.of(varChars("a0", "a1")),
                    List.of(varChars()),
                    List.of(varChars("b0", "b1"))))
            .getChunkIterator();
    List<Object> values = new ArrayList<>();
    List<ArrowColumnReader> readers = new ArrayList<>();
    while (iterator.nextRow()) {
      ArrowColumnReader reader = iterator.getColumnReader(0, info);
      readers.add(reader);
      values.add(reader.read(iterator.getRowInRecordBatch()));
    }
    assertEquals(List.of("a0", "a1", "b0", "b1"), values);
    assertSame(readers.get(0), readers.get(1));
    assertNotSame(readers.get(1), readers.get(2));
  }

  @Test
  void closesEachRecordBatchOfAnIncrementalChunkOnceTheCursorIsPastIt() throws Exception {
    ColumnInfo info = column(ColumnInfoTypeName.STRING, "STRING");
    VarCharVector first = varChars("a0", "a1");
    VarCharVector empty = varChars();
    VarCharVector last = varChars("b0");
    ArrowResultChunkIterator iterator =
        incrementalChunkOf(3, 0, List.of(first), List.of(empty), List.of(last)).getChunkIterator();
    List<Object> values = new ArrayList<>();
    for (int row = 0; row < 2; row++) {
      assertTrue(iterator.nextRow());
      values.add(iterator.getColumnReader(0, info).read(iterator.getRowInRecordBatch()));
    }
    long allocatedInFirstBatch = allocator.getAllocatedMemory();

    assertTrue(iterator.nextRow());
    values.add(iterator.getColumnReader(0, info).read(iterator.getRowInRecordBatch()));
    assertEquals(List.of("a0", "a1", "b0"), values);
    assertTrue(allocator.getAllocatedMemory() < allocatedInFirstBatch);
    assertEquals(0, first.getValueCapacity());
    assertNotEquals(0, last.getValueCapacity());
  }

  @Test
  void waitingForAnUnpublishedRecordBatchHonorsTheReadyTimeoutAndInterrupts() throws Exception {
    ColumnInfo info = column(ColumnInfoTypeName.STRING, "STRING");
    // One batch of a two-row chunk is published; the rest of the stream is still being read.
    ArrowResultChunkIterator iterator =
        incrementalChunkOf(2, 1, List.of(varChars("a0"))).getChunkIterator();
    assertTrue(iterator.nextRow());
    assertTrue(iterator.hasNextRow());

    DatabricksSQLException timeout = assertThrows(DatabricksSQLException.class, iterator::nextRow);
    assertEquals("Timeout waiting for chunk 0 (timeout: 1s)", timeout.getMessage());
    assertEquals(DatabricksDriverErrorCode.CHUNK_READY_ERROR.name(), timeout.getSQLState());
    // A failed wait keeps the cursor on the last row read.
    assertEquals(
        "a0", iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.STRING, "STRING", info));

    Thread.currentThread().interrupt();
    try {
      DatabricksSQLException interrupted =
          assertThrows(DatabricksSQLException.class, iterator::nextRow);
      assertEquals(
          DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR.name(), interrupted.getSQLState());
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void columnsWithoutAnExactReaderUseTheConverter() throws Exception {
    VarCharVector strings = varChars("12:34:56");
    // TIME columns are reported as STRING columns with TIME Arrow metadata.
    assertNoReader(strings, column(ColumnInfoTypeName.STRING, "STRING"), "TIME");
    for (String metadata :
        new String[] {
          "VARIANT",
          "ARRAY<STRING>",
          "MAP<STRING,STRING>",
          "STRUCT<a:STRING>",
          "TIMESTAMP",
          "GEOMETRY(4326)",
          "GEOGRAPHY(4326)"
        }) {
      assertNoReader(strings, column(ColumnInfoTypeName.STRING, "STRING"), metadata);
    }
    // Without Arrow metadata the manifest type text is used.
    assertNoReader(strings, column(ColumnInfoTypeName.STRING, "VARIANT"), null);
    // Collated strings have no manifest type name.
    assertNoReader(strings, column(null, "STRING COLLATE UTF8_LCASE"), "STRING");
    assertNoReader(strings, column(ColumnInfoTypeName.INT, "INT"), "INT");

    NullVector nulls = track(new NullVector("n"));
    nulls.setValueCount(1);
    assertNoReader(nulls, column(ColumnInfoTypeName.STRING, "STRING"), "STRING");
    BigIntVector bigInts = track(new BigIntVector("v", allocator));
    bigInts.allocateNew(1);
    bigInts.set(0, 1L);
    bigInts.setValueCount(1);
    assertNoReader(bigInts, column(ColumnInfoTypeName.INT, "INT"), "INT");
    assertNoReader(bigInts, column(ColumnInfoTypeName.BIGINT, "BIGINT"), "BIGINT");
    TimeStampMicroTZVector timestamps =
        track(new TimeStampMicroTZVector("t", allocator, "Etc/UTC"));
    timestamps.allocateNew(1);
    timestamps.set(0, 1L);
    timestamps.setValueCount(1);
    assertNoReader(timestamps, column(ColumnInfoTypeName.TIMESTAMP, "TIMESTAMP"), "TIMESTAMP");
    VarBinaryVector binaries = track(new VarBinaryVector("b", allocator));
    binaries.setSafe(0, new byte[] {1});
    binaries.setValueCount(1);
    assertNoReader(binaries, column(ColumnInfoTypeName.BINARY, "BINARY"), "BINARY");
  }

  private BufferAllocator useAllocator(AllocatorKind kind) {
    parameterAllocator = kind.create();
    return parameterAllocator;
  }

  private <T extends ValueVector> T track(T vector) {
    vectors.add(vector);
    return vector;
  }

  private VarCharVector varChars(String... values) {
    VarCharVector vector = track(new VarCharVector("s", allocator));
    for (int i = 0; i < values.length; i++) {
      vector.setSafe(i, values[i].getBytes(StandardCharsets.UTF_8));
    }
    vector.setValueCount(values.length);
    return vector;
  }

  private static ColumnInfo column(ColumnInfoTypeName typeName, String typeText) {
    return new ColumnInfo().setTypeName(typeName).setTypeText(typeText);
  }

  /** A chunk of the given record batches in which every row is readable. */
  private static ArrowResultChunk chunkOf(
      List<String> arrowMetadata, List<List<ValueVector>> batches) throws Exception {
    long numRows = batches.stream().mapToLong(batch -> batch.get(0).getValueCount()).sum();
    ArrowResultChunk chunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(
                new BaseChunkInfo().setChunkIndex(0L).setRowOffset(0L).setRowCount(numRows))
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    chunk.recordBatchList = batches;
    chunk.arrowMetadata = arrowMetadata;
    return chunk;
  }

  /**
   * A STRING chunk of {@code numRows} rows whose stream is still being read, with the given batches
   * published so far.
   */
  @SafeVarargs
  private static ArrowResultChunk incrementalChunkOf(
      long numRows, int readyTimeoutSeconds, List<ValueVector>... publishedBatches)
      throws Exception {
    ArrowResultChunk chunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkMetadata(0L, numRows, 0L)
            .withChunkReadyTimeoutSeconds(readyTimeoutSeconds)
            .withIncrementalBatches()
            .build();
    chunk.recordBatchList = new ArrayList<>(Arrays.asList(publishedBatches));
    chunk.arrowMetadata = List.of("STRING");
    return chunk;
  }

  /**
   * Reads every row of a one-column chunk with the column's reader and with the converter that
   * {@link ArrowResult#getObject} used before, and checks that both return equal values of the same
   * class.
   */
  private static void assertReaderMatchesConverter(
      ValueVector vector, ColumnInfo info, String arrowMetadata) throws Exception {
    ArrowResultChunkIterator iterator =
        chunkOf(Collections.singletonList(arrowMetadata), List.of(List.of(vector)))
            .getChunkIterator();
    int rows = 0;
    while (iterator.nextRow()) {
      String ctx =
          vector.getClass().getSimpleName() + " scale " + info.getTypeScale() + " row " + rows;
      ArrowColumnReader reader = iterator.getColumnReader(0, info);
      assertNotNull(reader, ctx);
      int row = iterator.getRowInRecordBatch();
      Object expected =
          ArrowToJavaObjectConverter.convertWithResolvedType(
              vector, row, info.getTypeName(), arrowMetadata, info, true, null);
      assertSameValue(expected, reader.read(row), ctx);
      rows++;
    }
    assertEquals(vector.getValueCount(), rows);
  }

  private static void assertSameValue(Object expected, Object actual, String ctx) {
    if (expected == null) {
      assertNull(actual, ctx);
      return;
    }
    assertNotNull(actual, ctx);
    assertEquals(expected.getClass(), actual.getClass(), ctx);
    assertEquals(expected, actual, ctx);
  }

  private static void assertNoReader(ValueVector vector, ColumnInfo info, String arrowMetadata)
      throws Exception {
    ArrowResultChunkIterator iterator =
        chunkOf(Collections.singletonList(arrowMetadata), List.of(List.of(vector)))
            .getChunkIterator();
    iterator.nextRow();
    assertNull(
        iterator.getColumnReader(0, info),
        vector.getClass().getSimpleName() + " " + info.getTypeName() + " " + arrowMetadata);
  }

  /**
   * Walks both iterators until they are exhausted, checking hasNextRow(), nextRow() and the current
   * row at every step. With {@code skipHasNext}, nextRow() is called without a preceding
   * hasNextRow(), as {@link ArrowResult#next()} does.
   */
  private void assertSameSteps(int[] layout, long numRows, boolean skipHasNext) throws Exception {
    String ctx = Arrays.toString(layout) + " numRows=" + numRows + " skipHasNext=" + skipHasNext;
    ArrowResultChunk chunk = chunk(layout, numRows);
    ArrowResultChunkIterator actual = chunk.getChunkIterator();
    PreviousIterator expected = new PreviousIterator(chunk);
    for (int step = 0; step < numRows + 3; step++) {
      if (!skipHasNext) {
        assertEquals(expected.hasNextRow(), actual.hasNextRow(), ctx + " step " + step);
      }
      boolean expectedNext;
      try {
        expectedNext = expected.nextRow();
      } catch (IndexOutOfBoundsException e) {
        // The previous algorithm runs past trailing empty batches when the chunk claims more rows.
        assertThrows(IndexOutOfBoundsException.class, actual::nextRow, ctx);
        return;
      }
      assertEquals(expectedNext, actual.nextRow(), ctx + " step " + step);
      if (expectedNext) {
        assertEquals(expected.currentValue(), valueAt(actual), ctx + " step " + step);
      }
      assertEquals(expected.hasNextRow(), actual.hasNextRow(), ctx + " step " + step);
    }
    assertFalse(actual.hasNextRow(), ctx);
    assertFalse(actual.nextRow(), ctx);
  }

  /** One INT column; row r of batch b holds {@code b * 1000 + r}. */
  private ArrowResultChunk chunk(int[] layout, long numRows) throws Exception {
    ArrowResultChunk chunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(
                new BaseChunkInfo().setChunkIndex(0L).setRowOffset(0L).setRowCount(numRows))
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    List<List<ValueVector>> batches = new ArrayList<>();
    for (int b = 0; b < layout.length; b++) {
      IntVector vector = new IntVector("c", allocator);
      vector.allocateNew(Math.max(1, layout[b]));
      for (int r = 0; r < layout[b]; r++) {
        vector.set(r, b * 1000 + r);
      }
      vector.setValueCount(layout[b]);
      vectors.add(vector);
      batches.add(List.of(vector));
    }
    chunk.recordBatchList = batches;
    return chunk;
  }

  private static Object valueAt(ArrowResultChunkIterator iterator) throws Exception {
    return iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", INT_COLUMN);
  }

  /** The iterator's per-row algorithm before it tracked the last readable row of each batch. */
  private static final class PreviousIterator {
    private final AbstractArrowResultChunk resultChunk;
    private final int recordBatchesInChunk;
    private int recordBatchCursorInChunk = -1;
    private int rowsInRecordBatch = -1;
    private int rowCursorInRecordBatch = -1;
    private int rowsReadByIterator = 0;

    PreviousIterator(AbstractArrowResultChunk resultChunk) {
      this.resultChunk = resultChunk;
      this.recordBatchesInChunk = resultChunk.getRecordBatchCountInChunk();
    }

    boolean nextRow() {
      if (!hasNextRow()) {
        return false;
      }
      if (rowsInRecordBatch < 0 || ++rowCursorInRecordBatch == rowsInRecordBatch) {
        rowCursorInRecordBatch = 0;
        recordBatchCursorInChunk++;
        while (recordBatchCursorInChunk < recordBatchesInChunk
            && resultChunk.recordBatchList.get(recordBatchCursorInChunk).get(0).getValueCount()
                == 0) {
          recordBatchCursorInChunk++;
        }
        rowsInRecordBatch =
            resultChunk.recordBatchList.get(recordBatchCursorInChunk).get(0).getValueCount();
      }
      rowsReadByIterator++;
      return true;
    }

    boolean hasNextRow() {
      if (rowsReadByIterator >= resultChunk.numRows) return false;
      return (rowCursorInRecordBatch < rowsInRecordBatch - 1)
          || (recordBatchCursorInChunk < recordBatchesInChunk - 1);
    }

    Object currentValue() {
      if (recordBatchCursorInChunk < 0) {
        fail("no current row");
      }
      return ((IntVector) resultChunk.recordBatchList.get(recordBatchCursorInChunk).get(0))
          .getObject(rowCursorInRecordBatch);
    }
  }
}
