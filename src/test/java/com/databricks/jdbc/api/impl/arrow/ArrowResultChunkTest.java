package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.TestConstants.*;
import static java.lang.Math.min;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.dbclient.IDatabricksHttpClient;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.client.thrift.generated.TSparkArrowResultLink;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.ExternalLink;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.service.sql.BaseChunkInfo;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.SocketException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.ArrowWriter;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.junit.jupiter.api.Test;

public class ArrowResultChunkTest {
  private final Random random = new Random();
  private final int rowsInRecordBatch = 20;
  private final long totalRows = 110;

  @Test
  public void testReleaseUnusedChunk() throws Exception {
    // Arrange
    BaseChunkInfo chunkInfo =
        new BaseChunkInfo()
            .setChunkIndex(0L)
            .setByteCount(200L)
            .setRowOffset(0L)
            .setRowCount(totalRows);
    ArrowResultChunk arrowResultChunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(chunkInfo)
            .build();

    // Assert
    assert (arrowResultChunk.getRecordBatchCountInChunk() == 0);
    arrowResultChunk.releaseChunk();
  }

  @Test
  public void testGetArrowDataFromInputStream() throws Exception {
    // Arrange
    BaseChunkInfo chunkInfo =
        new BaseChunkInfo()
            .setChunkIndex(0L)
            .setByteCount(200L)
            .setRowOffset(0L)
            .setRowCount(totalRows);
    ArrowResultChunk arrowResultChunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(chunkInfo)
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    Schema schema = createTestSchema();
    Object[][] testData = createTestData(schema, (int) totalRows);
    File arrowFile =
        createTestArrowFile("TestFile", schema, testData, new RootAllocator(Integer.MAX_VALUE));

    // Act
    arrowResultChunk.initializeData(new FileInputStream(arrowFile));

    // Assert
    int totalRecordBatches = (int) ((totalRows + rowsInRecordBatch) / rowsInRecordBatch);
    assertEquals(arrowResultChunk.getRecordBatchCountInChunk(), totalRecordBatches);
    arrowResultChunk.releaseChunk();
    arrowResultChunk.releaseChunk(); // calling it a second time also does not throw error.
  }

  @Test
  public void testGetArrowDataFromThriftInput() throws DatabricksParsingException {
    TSparkArrowResultLink chunkInfo =
        new TSparkArrowResultLink()
            .setRowCount(totalRows)
            .setFileLink(TEST_STRING)
            .setExpiryTime(1000)
            .setBytesNum(200L);
    ArrowResultChunk arrowResultChunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withThriftChunkInfo(0, chunkInfo)
            .build();
    assertNull(arrowResultChunk.errorMessage);
    assertEquals(arrowResultChunk.chunkLink.getExternalLink(), TEST_STRING);
    assertEquals(arrowResultChunk.getChunkIndex(), 0);
  }

  private File createTestArrowFile(
      String fileName, Schema schema, Object[][] testData, RootAllocator allocator)
      throws IOException {
    File file = new File(fileName);
    int cols = testData.length;
    int rows = testData[0].length;
    VectorSchemaRoot vectorSchemaRoot = VectorSchemaRoot.create(schema, allocator);
    ArrowWriter writer =
        new ArrowStreamWriter(
            vectorSchemaRoot,
            new DictionaryProvider.MapDictionaryProvider(),
            new FileOutputStream(file));
    writer.start();
    for (int j = 0; j < rows; j += rowsInRecordBatch) {
      int rowsToAddToRecordBatch = min(rowsInRecordBatch, rows - j);
      vectorSchemaRoot.setRowCount(rowsToAddToRecordBatch);
      for (int i = 0; i < cols; i++) {
        Types.MinorType type = Types.getMinorTypeForArrowType(schema.getFields().get(i).getType());
        FieldVector fieldVector = vectorSchemaRoot.getFieldVectors().get(i);
        if (type.equals(Types.MinorType.INT)) {
          IntVector intVector = (IntVector) fieldVector;
          intVector.setInitialCapacity(rowsToAddToRecordBatch);
          for (int k = 0; k < rowsToAddToRecordBatch; k++) {
            intVector.set(k, 1, (int) testData[i][j + k]);
          }
        } else if (type.equals(Types.MinorType.FLOAT8)) {
          Float8Vector float8Vector = (Float8Vector) fieldVector;
          float8Vector.setInitialCapacity(rowsToAddToRecordBatch);
          for (int k = 0; k < rowsToAddToRecordBatch; k++) {
            float8Vector.set(k, 1, (double) testData[i][j + k]);
          }
        }
        fieldVector.setValueCount(rowsToAddToRecordBatch);
      }
      writer.writeBatch();
    }
    return file;
  }

  private Schema createTestSchema() {
    List<Field> fieldList = new ArrayList<>();
    FieldType fieldType1 = new FieldType(false, Types.MinorType.INT.getType(), null);
    FieldType fieldType2 = new FieldType(false, Types.MinorType.FLOAT8.getType(), null);
    fieldList.add(new Field("Field1", fieldType1, null));
    fieldList.add(new Field("Field2", fieldType2, null));
    return new Schema(fieldList);
  }

  private Object[][] createTestData(Schema schema, int rows) {
    int cols = schema.getFields().size();
    Object[][] data = new Object[cols][rows];
    for (int i = 0; i < cols; i++) {
      Types.MinorType type = Types.getMinorTypeForArrowType(schema.getFields().get(i).getType());
      if (type.equals(Types.MinorType.INT)) {
        for (int j = 0; j < rows; j++) {
          data[i][j] = random.nextInt();
        }
      } else if (type.equals(Types.MinorType.FLOAT8)) {
        for (int j = 0; j < rows; j++) {
          data[i][j] = random.nextDouble();
        }
      }
    }
    return data;
  }

  @Test
  public void testHasNextRow() throws DatabricksSQLException {
    BaseChunkInfo emptyChunkInfo =
        new BaseChunkInfo().setChunkIndex(0L).setByteCount(200L).setRowOffset(0L).setRowCount(0L);
    ArrowResultChunk arrowResultChunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(emptyChunkInfo)
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    arrowResultChunk.recordBatchList = Collections.nCopies(3, new ArrayList<>());
    assertFalse(arrowResultChunk.getChunkIterator().hasNextRow());

    BaseChunkInfo chunkInfo =
        new BaseChunkInfo().setChunkIndex(18L).setByteCount(200L).setRowOffset(0L).setRowCount(4L);
    arrowResultChunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(chunkInfo)
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    int size = 2;
    IntVector dummyVector = new IntVector("dummy_vector", new RootAllocator());
    dummyVector.allocateNew(size);
    dummyVector.setValueCount(size);
    for (int i = 0; i < size; i++) {
      dummyVector.set(i, i * 10);
    }
    arrowResultChunk.recordBatchList =
        List.of(List.of(dummyVector), List.of(dummyVector), new ArrayList<>());
    ArrowResultChunkIterator iterator = arrowResultChunk.getChunkIterator();
    ColumnInfo intColumnInfo = new ColumnInfo();
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        0, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        10, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        0, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        10, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertFalse(iterator.hasNextRow());
  }

  @Test
  public void testEmptyRecordBatches() throws DatabricksSQLException {
    BaseChunkInfo chunkInfo =
        new BaseChunkInfo().setChunkIndex(18L).setByteCount(200L).setRowOffset(0L).setRowCount(4L);
    ArrowResultChunk arrowResultChunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(chunkInfo)
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    int size = 2;
    IntVector dummyVector = new IntVector("dummy_vector", new RootAllocator());
    dummyVector.allocateNew(size);
    dummyVector.setValueCount(size);
    for (int i = 0; i < size; i++) {
      dummyVector.set(i, i * 10);
    }
    IntVector emptyVector = new IntVector("empty_vector", new RootAllocator());
    emptyVector.allocateNew(0);
    emptyVector.setValueCount(0);
    arrowResultChunk.recordBatchList =
        List.of(List.of(dummyVector), List.of(emptyVector), List.of(dummyVector));
    ColumnInfo intColumnInfo = new ColumnInfo();
    ArrowResultChunkIterator iterator = arrowResultChunk.getChunkIterator();
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        0, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        10, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        0, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertTrue(iterator.hasNextRow());
    iterator.nextRow();
    assertEquals(
        10, iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", intColumnInfo));
    assertFalse(iterator.hasNextRow());
  }

  @Test
  public void testMetadataExtractionWithZeroRows() throws Exception {
    // Arrange - Create schema with Arrow metadata
    // This test verifies that VectorSchemaRoot metadata is available even when there are 0 rows
    Map<String, String> metadata1 = new HashMap<>();
    metadata1.put("Spark:DataType:SqlName", "ARRAY<INT>");
    FieldType fieldType1 = new FieldType(false, Types.MinorType.INT.getType(), null, metadata1);

    Map<String, String> metadata2 = new HashMap<>();
    metadata2.put("Spark:DataType:SqlName", "MAP<STRING,STRING>");
    FieldType fieldType2 = new FieldType(false, Types.MinorType.INT.getType(), null, metadata2);

    List<Field> fieldList = new ArrayList<>();
    fieldList.add(new Field("col1", fieldType1, null));
    fieldList.add(new Field("col2", fieldType2, null));
    Schema schema = new Schema(fieldList);

    // Create Arrow file with 0 rows
    Object[][] emptyData = new Object[2][0]; // 2 columns, 0 rows
    File arrowFile =
        createTestArrowFile(
            "TestZeroRowsMetadata", schema, emptyData, new RootAllocator(Integer.MAX_VALUE));

    // Create chunk info for 0 rows
    BaseChunkInfo chunkInfo =
        new BaseChunkInfo().setChunkIndex(0L).setByteCount(200L).setRowOffset(0L).setRowCount(0L);

    ArrowResultChunk arrowResultChunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(chunkInfo)
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();

    // Act
    arrowResultChunk.initializeData(new FileInputStream(arrowFile));

    // Assert - Metadata should be available even with 0 rows
    List<String> metadata = arrowResultChunk.getArrowMetadata();
    assertNotNull(metadata, "Metadata should not be null even with 0 rows");
    assertEquals(2, metadata.size(), "Should have metadata for 2 columns");
    assertEquals("ARRAY<INT>", metadata.get(0), "First column metadata should be ARRAY<INT>");
    assertEquals(
        "MAP<STRING,STRING>",
        metadata.get(1),
        "Second column metadata should be MAP<STRING,STRING>");

    // Cleanup
    arrowResultChunk.releaseChunk();
    arrowFile.delete();
  }

  @Test
  void incrementalChunkPublishesRecordBatchesBeforeTheEndOfTheStream() throws Exception {
    ArrowStream stream = intStream(3, 2, 4);
    CountDownLatch gate = new CountDownLatch(1);
    ArrowResultChunk chunk = incrementalChunk(stream.rows);
    Future<Void> download =
        startDownload(
            chunk, new StoppingInputStream(stream.bytes, stream.batchEnds[0], gate, false));

    chunk.getChunkReadyFuture().get(10, TimeUnit.SECONDS);
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    assertEquals(List.of(0, 1, 2), readRows(iterator, 3));
    assertFalse(download.isDone());
    assertNotEquals(ChunkStatus.PROCESSING_SUCCEEDED, chunk.getStatus());
    // The chunk row count says more rows follow; the check does not wait for them.
    assertTrue(iterator.hasNextRow());

    gate.countDown();
    assertEquals(List.of(3, 4, 5, 6, 7, 8), readRows(iterator, 6));
    assertFalse(iterator.nextRow());
    download.get(10, TimeUnit.SECONDS);
    assertEquals(ChunkStatus.PROCESSING_SUCCEEDED, chunk.getStatus());
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  void incrementalChunkHasNoNextRowAfterItsRowCountBeforeTheEndOfTheStream() throws Exception {
    ArrowStream stream = intStream(3, 2, 4);
    CountDownLatch gate = new CountDownLatch(1);
    ArrowResultChunk chunk = incrementalChunk(stream.rows);
    // Every record batch is served; the end of the stream is held back.
    Future<Void> download =
        startDownload(
            chunk, new StoppingInputStream(stream.bytes, stream.batchEnds[2], gate, false));

    chunk.getChunkReadyFuture().get(10, TimeUnit.SECONDS);
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8), readRows(iterator, 9));
    // The chunk row count is read, so the last row is reported as last (hasNext(), isLast())
    // while the chunk may still publish batches, and nextRow() agrees without waiting.
    assertFalse(iterator.hasNextRow());
    assertFalse(iterator.nextRow());
    assertEquals(8, intAt(iterator));
    assertFalse(download.isDone());
    assertNotEquals(ChunkStatus.PROCESSING_SUCCEEDED, chunk.getStatus());

    gate.countDown();
    download.get(10, TimeUnit.SECONDS);
    assertEquals(ChunkStatus.PROCESSING_SUCCEEDED, chunk.getStatus());
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  void incrementalChunkReportsADownloadFailureAfterTheFirstBatchOnTheNextRowRead()
      throws Exception {
    ArrowStream stream = intStream(3, 2, 4);
    ArrowResultChunk chunk = incrementalChunk(stream.rows);
    IDatabricksHttpClient http =
        http(new StoppingInputStream(stream.bytes, stream.batchEnds[0], null, true));
    assertThrows(
        DatabricksParsingException.class,
        () -> chunk.downloadData(http, CompressionCodec.NONE, 0.0));
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    assertEquals(List.of(0, 1, 2), readRows(iterator, 3));

    // What StreamingChunkDownloadTask reports once its retries are exhausted.
    DatabricksSQLException failure =
        new DatabricksSQLException(
            "Download failed for chunk 0",
            new SocketException("Connection reset"),
            DatabricksDriverErrorCode.CHUNK_DOWNLOAD_ERROR);
    chunk.failRecordBatches(failure);

    assertTrue(iterator.hasNextRow());
    DatabricksSQLException thrown = assertThrows(DatabricksSQLException.class, iterator::nextRow);
    // Reported as StreamingChunkProvider.getChunk() reports a chunk whose download failed.
    assertEquals("Failed to prepare chunk 0", thrown.getMessage());
    assertEquals(DatabricksDriverErrorCode.CHUNK_READY_ERROR.name(), thrown.getSQLState());
    assertSame(failure, thrown.getCause());
    assertEquals(2, intAt(iterator));
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  void incrementalChunkWithFewerRowsThanItsRowCountEndsAfterTheLastRow() throws Exception {
    ArrowStream stream = intStream(2, 0);
    ArrowResultChunk chunk = incrementalChunk(stream.rows + 3);
    chunk.downloadData(http(new ByteArrayInputStream(stream.bytes)), CompressionCodec.NONE, 0.0);

    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    assertEquals(List.of(0, 1), readRows(iterator, 2));
    assertFalse(iterator.nextRow());
    assertEquals(1, intAt(iterator));
    assertTrue(chunk.releaseChunk());
  }

  @Test
  void releasingAnIncrementalChunkDuringItsDownloadFreesEveryBatch() throws Exception {
    ArrowStream stream = intStream(3, 2, 4);
    CountDownLatch gate = new CountDownLatch(1);
    ArrowResultChunk chunk = incrementalChunk(stream.rows);
    Future<Void> download =
        startDownload(
            chunk, new StoppingInputStream(stream.bytes, stream.batchEnds[0], gate, false));
    chunk.getChunkReadyFuture().get(10, TimeUnit.SECONDS);
    assertEquals(List.of(0), readRows(chunk.getChunkIterator(), 1));

    assertTrue(chunk.releaseChunk());
    // The download parses the next batch while the chunk is already released.
    gate.countDown();
    ExecutionException cancelled =
        assertThrows(ExecutionException.class, () -> download.get(10, TimeUnit.SECONDS));
    assertInstanceOf(InterruptedIOException.class, cancelled.getCause());
    assertEquals(ChunkStatus.CHUNK_RELEASED, chunk.getStatus());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  /** An Arrow IPC stream of one INT column holding 0, 1, 2, ... across its record batches. */
  static final class ArrowStream {
    final byte[] bytes;
    // offset just past each record batch
    final int[] batchEnds;
    final long rows;

    private ArrowStream(byte[] bytes, int[] batchEnds, long rows) {
      this.bytes = bytes;
      this.batchEnds = batchEnds;
      this.rows = rows;
    }
  }

  static ArrowStream intStream(int... batchSizes) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int[] batchEnds = new int[batchSizes.length];
    int value = 0;
    try (BufferAllocator allocator = new RootAllocator();
        IntVector vector = new IntVector("i", allocator);
        VectorSchemaRoot root = VectorSchemaRoot.of(vector);
        ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
      writer.start();
      for (int batch = 0; batch < batchSizes.length; batch++) {
        vector.allocateNew(batchSizes[batch]);
        for (int row = 0; row < batchSizes[batch]; row++) {
          vector.set(row, value++);
        }
        root.setRowCount(batchSizes[batch]);
        writer.writeBatch();
        batchEnds[batch] = out.size();
      }
      writer.end();
    }
    return new ArrowStream(out.toByteArray(), batchEnds, value);
  }

  /**
   * Serves {@code bytes} up to {@code stopAt}, then waits for {@code gate} to open if there is one,
   * and either fails like a reset connection or serves the rest.
   */
  static final class StoppingInputStream extends InputStream {
    private final byte[] bytes;
    private final int stopAt;
    private final CountDownLatch gate;
    private final boolean failAtStop;
    private int position;

    StoppingInputStream(byte[] bytes, int stopAt, CountDownLatch gate, boolean failAtStop) {
      this.bytes = bytes;
      this.stopAt = stopAt;
      this.gate = gate;
      this.failAtStop = failAtStop;
    }

    @Override
    public int read() throws IOException {
      byte[] one = new byte[1];
      return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
      if (length == 0) {
        return 0;
      }
      if (position == stopAt) {
        try {
          if (gate != null && !gate.await(10, TimeUnit.SECONDS)) {
            throw new IOException("Gate was not opened");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException("Interrupted at the gate");
        }
        if (failAtStop) {
          throw new SocketException("Connection reset");
        }
      }
      int end = position < stopAt ? stopAt : bytes.length;
      if (position >= end) {
        return -1;
      }
      int count = Math.min(length, end - position);
      System.arraycopy(bytes, position, buffer, offset, count);
      position += count;
      return count;
    }
  }

  /** A successful download response with {@code body}. */
  static CloseableHttpResponse response(InputStream body) throws IOException {
    StatusLine statusLine = mock(StatusLine.class);
    when(statusLine.getStatusCode()).thenReturn(200);
    HttpEntity entity = mock(HttpEntity.class);
    when(entity.getContent()).thenReturn(body);
    CloseableHttpResponse response = mock(CloseableHttpResponse.class);
    when(response.getStatusLine()).thenReturn(statusLine);
    when(response.getEntity()).thenReturn(entity);
    return response;
  }

  private static IDatabricksHttpClient http(InputStream body) throws Exception {
    CloseableHttpResponse response = response(body);
    IDatabricksHttpClient http = mock(IDatabricksHttpClient.class);
    when(http.execute(any(HttpUriRequest.class), eq(true))).thenReturn(response);
    return http;
  }

  static ArrowResultChunk incrementalChunk(long rows) throws DatabricksParsingException {
    ArrowResultChunk chunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkMetadata(0L, rows, 0L)
            .withIncrementalBatches()
            .build();
    chunk.setChunkLink(
        new ExternalLink()
            .setExternalLink("https://example.com/chunk-0")
            .setExpiration(Instant.now().plusSeconds(600).toString()));
    return chunk;
  }

  private static Future<Void> startDownload(ArrowResultChunk chunk, InputStream body)
      throws Exception {
    IDatabricksHttpClient http = http(body);
    FutureTask<Void> download =
        new FutureTask<>(
            () -> {
              chunk.downloadData(http, CompressionCodec.NONE, 0.0);
              return null;
            });
    new Thread(download, "chunk-download").start();
    return download;
  }

  static List<Integer> readRows(ArrowResultChunkIterator iterator, int rows) throws Exception {
    List<Integer> values = new ArrayList<>();
    for (int row = 0; row < rows; row++) {
      assertTrue(iterator.nextRow());
      values.add(intAt(iterator));
    }
    return values;
  }

  private static int intAt(ArrowResultChunkIterator iterator) throws Exception {
    return (int)
        iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.INT, "INT", new ColumnInfo());
  }
}
