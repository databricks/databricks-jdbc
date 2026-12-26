package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.TestConstants.*;
import static java.lang.Math.min;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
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
import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.ArrowWriter;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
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
  public void firstBatchReadableBeforeStreamEnds() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 3, 4, 2);
    CountDownLatch gate = new CountDownLatch(1);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 30);
    IDatabricksHttpClient httpClient = httpClientServing(stream.gatedAfterFirstBatch(gate));
    ExecutorService producer = Executors.newSingleThreadExecutor();
    try {
      Future<Void> download =
          producer.submit(new ChunkDownloadTask(chunk, httpClient, uncompressed(), null));

      chunk.waitForChunkReady();
      assertFalse(chunk.getChunkReadyFuture().isDone());
      ArrowResultChunkIterator iterator = chunk.getChunkIterator();
      List<List<Object>> rows = readRows(iterator, false);
      assertEquals(stream.rows(0, 3), rows);
      assertFalse(chunk.getChunkReadyFuture().isDone(), "rows must be read before the stream ends");

      gate.countDown();
      rows.addAll(readRows(iterator, true));
      assertEquals(stream.rows(0, 9), rows);
      download.get();
    } finally {
      gate.countDown();
      producer.shutdownNow();
    }
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  public void retryAfterEarlyBatchDoesNotDuplicateRows() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 3, 4, 2);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 30);
    IDatabricksHttpClient httpClient =
        httpClientServing(stream.failingAfterFirstBatch(), stream.full());

    // Attempt 1 publishes the first batch, then the connection drops.
    assertThrows(DatabricksParsingException.class, () -> download(chunk, httpClient));
    chunk.waitForChunkReady();
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    List<List<Object>> rows = readRows(iterator, false);
    List<ValueVector> batchRead = chunk.getRecordBatchList().get(0);

    // Attempt 2, retried as ChunkDownloadTask does, reads the whole stream again.
    chunk.setStatus(ChunkStatus.DOWNLOAD_RETRY);
    download(chunk, httpClient);
    chunk.getChunkReadyFuture().complete(null);

    rows.addAll(readRows(iterator, true));
    assertEquals(stream.rows(0, 9), rows);
    assertEquals(3, chunk.getRecordBatchCountInChunk());
    assertSame(batchRead, chunk.getRecordBatchList().get(0));
    // Closing the allocator fails if the re-read first batch leaked.
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  public void retryWithDifferentFirstBatchFailsChunk() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 3, 4, 2);
    TestArrowStream regrouped = TestArrowStream.of(0, 4, 3, 2);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 30);
    IDatabricksHttpClient httpClient =
        httpClientServing(stream.failingAfterFirstBatch(), regrouped.full());

    assertThrows(DatabricksParsingException.class, () -> download(chunk, httpClient));
    chunk.waitForChunkReady();
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    List<List<Object>> rows = readRows(iterator, false);

    chunk.setStatus(ChunkStatus.DOWNLOAD_RETRY);
    DatabricksParsingException retryFailure =
        assertThrows(DatabricksParsingException.class, () -> download(chunk, httpClient));
    assertInstanceOf(IOException.class, retryFailure.getCause());
    assertEquals(ChunkStatus.DOWNLOAD_FAILED, chunk.getStatus());
    // As ChunkDownloadTask does once its retries are exhausted.
    chunk.getChunkReadyFuture().completeExceptionally(retryFailure);

    DatabricksSQLException error =
        assertThrows(DatabricksSQLException.class, iterator::nextRowAwaitingChunk);
    assertEquals(DatabricksDriverErrorCode.CHUNK_READY_ERROR.name(), error.getSQLState());
    assertSame(retryFailure, error.getCause());
    assertEquals(stream.rows(0, 3), rows);
    assertFalse(iterator.nextRow());
    assertEquals(1, chunk.getRecordBatchCountInChunk());
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  public void failureAfterEarlyBatchSurfacesOnNextAndFreesBatch() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 3, 4, 2);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 30);
    IDatabricksHttpClient httpClient =
        httpClientServing(stream.failingAfterFirstBatch(), stream.failingAfterFirstBatch());

    assertThrows(DatabricksParsingException.class, () -> download(chunk, httpClient));
    chunk.waitForChunkReady();
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    List<List<Object>> rows = readRows(iterator, false);
    // The retry re-reads the first batch, drops it, and fails at the same point.
    chunk.setStatus(ChunkStatus.DOWNLOAD_RETRY);
    DatabricksParsingException lastFailure =
        assertThrows(DatabricksParsingException.class, () -> download(chunk, httpClient));
    chunk.getChunkReadyFuture().completeExceptionally(lastFailure);

    assertTrue(iterator.hasNextRow(), "the chunk must not end silently after its first batch");
    DatabricksSQLException error =
        assertThrows(DatabricksSQLException.class, iterator::nextRowAwaitingChunk);
    assertEquals(DatabricksDriverErrorCode.CHUNK_READY_ERROR.name(), error.getSQLState());
    assertEquals(stream.rows(0, 3), rows);
    // A later wait reports the failure although the first rows were published.
    assertThrows(ExecutionException.class, chunk::waitForChunkReady);
    assertTrue(chunk.rootAllocator.getAllocatedMemory() > 0);
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  public void emptyFirstBatchKeepsFullChunkWait() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 0, 3, 2);
    CountDownLatch gate = new CountDownLatch(1);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 1);
    GatedInputStream body = stream.gatedAfterFirstBatch(gate);
    IDatabricksHttpClient httpClient = httpClientServing(body);
    ExecutorService producer = Executors.newSingleThreadExecutor();
    try {
      Future<Void> download =
          producer.submit(new ChunkDownloadTask(chunk, httpClient, uncompressed(), null));

      body.awaitGateReached(); // the empty first batch has been parsed
      assertFalse(chunk.isPartial());
      assertEquals(0, chunk.getRecordBatchCountInChunk());
      // Times out after the 1 s chunk-ready timeout: the whole chunk is still awaited.
      assertThrows(TimeoutException.class, chunk::waitForChunkReady);

      gate.countDown();
      download.get();
      chunk.waitForChunkReady();
      // Read without awaiting: the iterator sees the whole chunk.
      assertEquals(stream.rows(0, 5), readRows(chunk.getChunkIterator(), false));
      assertEquals(3, chunk.getRecordBatchCountInChunk());
    } finally {
      gate.countDown();
      producer.shutdownNow();
    }
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  public void waitsForPartialChunkShareOneTimeout() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 3, 4, 2);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 1);
    AbstractArrowResultChunk.ArrowData parsed = chunk.readArrowData(stream.full());
    // The first batch is published and the rest of the chunk never arrives.
    assertTrue(chunk.offerFirstBatch(parsed.getValueVectors().remove(0), parsed.getMetadata()));
    chunk.purgeArrowData(parsed.getValueVectors());
    chunk.waitForChunkReady(); // starts the 1 s chunk-ready timeout
    ArrowResultChunkIterator iterator = chunk.getChunkIterator();
    assertEquals(stream.rows(0, 3), readRows(iterator, false));
    assertTrue(iterator.hasNextRow()); // waits out the timeout without reporting it

    // Completes the chunk once anyone blocks on it: only a fresh timeout would let the wait block.
    CompletableFuture<Void> rest = chunk.getChunkReadyFuture();
    int dependents = rest.getNumberOfDependents();
    AtomicBoolean stop = new AtomicBoolean();
    Thread completer =
        new Thread(
            () -> {
              while (!stop.get()) {
                if (rest.getNumberOfDependents() > dependents) {
                  rest.complete(null);
                  return;
                }
                Thread.onSpinWait();
              }
            });
    completer.start();
    DatabricksSQLException error;
    try {
      error = assertThrows(DatabricksSQLException.class, iterator::nextRowAwaitingChunk);
    } finally {
      stop.set(true);
      completer.join();
    }
    assertEquals(DatabricksDriverErrorCode.CHUNK_READY_ERROR.name(), error.getSQLState());
    assertEquals("Timeout waiting for chunk 0 (timeout: 1s)", error.getMessage());
    assertInstanceOf(TimeoutException.class, error.getCause());
    assertFalse(rest.isDone(), "the timed-out wait must not block for a fresh timeout");
    assertTrue(chunk.releaseChunk());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  public void releaseBeforeFirstBatchFreesLatePublish() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 3, 4, 2);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 30);
    AbstractArrowResultChunk.ArrowData parsed = chunk.readArrowData(stream.full());
    List<ValueVector> firstBatch = parsed.getValueVectors().remove(0);

    // The result set is closed before the producer, still parsing, publishes its first batch.
    assertTrue(chunk.releaseChunk());
    assertTrue(chunk.offerFirstBatch(firstBatch, parsed.getMetadata()));
    chunk.setArrowData(parsed);

    assertFalse(chunk.isPartial());
    assertEquals(0, chunk.getRecordBatchCountInChunk());
    assertEquals(ChunkStatus.CHUNK_RELEASED, chunk.getStatus());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  @Test
  public void retryAfterReleaseDoesNotReadFreedBatch() throws Exception {
    TestArrowStream stream = TestArrowStream.of(0, 3, 4, 2);
    ArrowResultChunk chunk = cloudFetchChunk(stream.rowCount(), 30);
    AbstractArrowResultChunk.ArrowData attempt = chunk.readArrowData(stream.full());
    assertTrue(chunk.offerFirstBatch(attempt.getValueVectors().remove(0), attempt.getMetadata()));
    chunk.purgeArrowData(attempt.getValueVectors()); // as a failed attempt purges its own batches

    assertTrue(chunk.releaseChunk());
    assertFalse(chunk.isPartial());
    assertEquals(0, chunk.getRecordBatchCountInChunk());

    // A retry still running after the release re-reads a first batch of the same size.
    AbstractArrowResultChunk.ArrowData retry = chunk.readArrowData(stream.full());
    assertDoesNotThrow(
        () -> chunk.offerFirstBatch(retry.getValueVectors().remove(0), retry.getMetadata()));
    chunk.setArrowData(retry);
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
  }

  /** A CloudFetch chunk of {@code numRows} rows with a valid download link. */
  private static ArrowResultChunk cloudFetchChunk(long numRows, int chunkReadyTimeoutSeconds)
      throws DatabricksParsingException {
    ArrowResultChunk chunk =
        ArrowResultChunk.builder()
            .withStatementId(TEST_STATEMENT_ID)
            .withChunkInfo(
                new BaseChunkInfo().setChunkIndex(0L).setRowOffset(0L).setRowCount(numRows))
            .withChunkReadyTimeoutSeconds(chunkReadyTimeoutSeconds)
            .build();
    chunk.setChunkLink(
        new ExternalLink()
            .setExternalLink("https://storage.example/chunk-0")
            .setExpiration(Instant.now().plusSeconds(3600).toString()));
    return chunk;
  }

  private static void download(ArrowResultChunk chunk, IDatabricksHttpClient httpClient)
      throws Exception {
    chunk.downloadData(httpClient, CompressionCodec.NONE, 0.1);
  }

  private static ChunkDownloadManager uncompressed() {
    ChunkDownloadManager manager = mock(ChunkDownloadManager.class);
    when(manager.getCompressionCodec()).thenReturn(CompressionCodec.NONE);
    return manager;
  }

  /**
   * Reads the rows up to the end of the chunk. Without {@code awaitRestOfChunk}, reading a partial
   * chunk stops at the end of its first batch.
   */
  private static List<List<Object>> readRows(
      ArrowResultChunkIterator iterator, boolean awaitRestOfChunk) throws DatabricksSQLException {
    List<List<Object>> rows = new ArrayList<>();
    while (awaitRestOfChunk ? iterator.nextRowAwaitingChunk() : iterator.nextRow()) {
      rows.add(
          Arrays.asList(
              iterator.getColumnObjectAtCurrentRow(
                  0, ColumnInfoTypeName.INT, "INT", new ColumnInfo()),
              iterator.getColumnObjectAtCurrentRow(
                  1,
                  ColumnInfoTypeName.DECIMAL,
                  "DECIMAL(10,2)",
                  new ColumnInfo().setTypePrecision(10L).setTypeScale(2L)),
              iterator.getJavaTimeObjectAtCurrentRow(2)));
    }
    return rows;
  }

  /** An HTTP client whose successive requests are answered with the given bodies. */
  static IDatabricksHttpClient httpClientServing(InputStream... bodies) throws Exception {
    List<CloseableHttpResponse> responses = new ArrayList<>();
    for (InputStream body : bodies) {
      responses.add(response(body));
    }
    Iterator<CloseableHttpResponse> nextResponse = responses.iterator();
    IDatabricksHttpClient httpClient = mock(IDatabricksHttpClient.class);
    when(httpClient.execute(any(HttpGet.class), eq(true)))
        .thenAnswer(invocation -> nextResponse.next());
    return httpClient;
  }

  /** A 200 response with the given body. */
  static CloseableHttpResponse response(InputStream body) throws IOException {
    CloseableHttpResponse response = mock(CloseableHttpResponse.class);
    StatusLine statusLine = mock(StatusLine.class);
    HttpEntity entity = mock(HttpEntity.class);
    lenient().when(statusLine.getStatusCode()).thenReturn(200);
    lenient().when(response.getStatusLine()).thenReturn(statusLine);
    lenient().when(response.getEntity()).thenReturn(entity);
    lenient().when(entity.getContent()).thenReturn(body);
    return response;
  }

  /**
   * An Arrow IPC stream of INT, DECIMAL(10,2) and TIMESTAMP (UTC) columns in record batches of the
   * given sizes. Row r holds {@code base + r}, {@code r.25} and r seconds after the epoch, with
   * every 7th, 5th and 3rd value null respectively.
   */
  static final class TestArrowStream {
    private static final Schema SCHEMA =
        new Schema(
            List.of(
                Field.nullable("i", new ArrowType.Int(32, true)),
                Field.nullable("d", new ArrowType.Decimal(10, 2, 128)),
                Field.nullable(
                    "ts",
                    new ArrowType.Timestamp(
                        org.apache.arrow.vector.types.TimeUnit.MICROSECOND, "UTC"))));

    private final int base;
    private final int rowCount;
    private final byte[] bytes;
    private final int firstBatchEnd;

    private TestArrowStream(int base, int rowCount, byte[] bytes, int firstBatchEnd) {
      this.base = base;
      this.rowCount = rowCount;
      this.bytes = bytes;
      this.firstBatchEnd = firstBatchEnd;
    }

    static TestArrowStream of(int base, int... batchSizes) throws IOException {
      try (BufferAllocator allocator = new RootAllocator();
          VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
          ByteArrayOutputStream out = new ByteArrayOutputStream();
          ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
        writer.start();
        int row = 0;
        int firstBatchEnd = -1;
        for (int batchSize : batchSizes) {
          root.allocateNew();
          IntVector ints = (IntVector) root.getVector(0);
          DecimalVector decimals = (DecimalVector) root.getVector(1);
          TimeStampMicroTZVector timestamps = (TimeStampMicroTZVector) root.getVector(2);
          for (int index = 0; index < batchSize; index++, row++) {
            if (row % 7 == 6) {
              ints.setNull(index);
            } else {
              ints.setSafe(index, base + row);
            }
            if (row % 5 == 4) {
              decimals.setNull(index);
            } else {
              decimals.setSafe(index, decimalAt(row));
            }
            if (row % 3 == 2) {
              timestamps.setNull(index);
            } else {
              timestamps.setSafe(index, row * 1_000_000L);
            }
          }
          root.setRowCount(batchSize);
          writer.writeBatch();
          if (firstBatchEnd < 0) {
            firstBatchEnd = out.size();
          }
        }
        writer.end();
        return new TestArrowStream(base, row, out.toByteArray(), firstBatchEnd);
      }
    }

    private static BigDecimal decimalAt(int row) {
      return BigDecimal.valueOf(row * 100L + 25, 2);
    }

    long rowCount() {
      return rowCount;
    }

    InputStream full() {
      return new ByteArrayInputStream(bytes);
    }

    /** Serves the stream to the end of its first batch, and the rest once {@code gate} opens. */
    GatedInputStream gatedAfterFirstBatch(CountDownLatch gate) {
      return new GatedInputStream(bytes, firstBatchEnd, gate);
    }

    /** Serves the stream to the end of its first batch, then fails like a dropped connection. */
    GatedInputStream failingAfterFirstBatch() {
      return new GatedInputStream(bytes, firstBatchEnd, null);
    }

    /** Rows {@code from} (inclusive) to {@code to} (exclusive) as {@link #readRows} reads them. */
    List<List<Object>> rows(int from, int to) {
      List<List<Object>> rows = new ArrayList<>();
      for (int row = from; row < to; row++) {
        rows.add(
            Arrays.asList(
                row % 7 == 6 ? null : base + row,
                row % 5 == 4 ? null : decimalAt(row),
                row % 3 == 2 ? null : Instant.ofEpochSecond(row).atOffset(ZoneOffset.UTC)));
      }
      return rows;
    }
  }

  /**
   * Serves bytes up to an offset, then blocks there until a gate opens and serves the rest; without
   * a gate, every read at the offset fails like a dropped connection.
   */
  static final class GatedInputStream extends InputStream {
    private final byte[] bytes;
    private final int gateOffset;
    private final CountDownLatch gate;
    private final CountDownLatch gateReached = new CountDownLatch(1);
    private int position;
    private boolean passedGate;

    GatedInputStream(byte[] bytes, int gateOffset, CountDownLatch gate) {
      this.bytes = bytes;
      this.gateOffset = gateOffset;
      this.gate = gate;
    }

    @Override
    public int read() throws IOException {
      byte[] single = new byte[1];
      return read(single, 0, 1) < 0 ? -1 : single[0] & 0xff;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
      if (length == 0) {
        return 0;
      }
      if (position == gateOffset && !passedGate) {
        passGate();
      }
      int end = passedGate ? bytes.length : gateOffset;
      if (position >= end) {
        return -1;
      }
      int count = Math.min(length, end - position);
      System.arraycopy(bytes, position, buffer, offset, count);
      position += count;
      return count;
    }

    private void passGate() throws IOException {
      gateReached.countDown();
      if (gate == null) {
        throw new IOException("Connection reset");
      }
      try {
        gate.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("Interrupted at the gate");
      }
      passedGate = true;
    }

    /** Waits until a read reaches the gate, i.e. everything before it has been consumed. */
    void awaitGateReached() throws InterruptedException {
      assertTrue(gateReached.await(30, TimeUnit.SECONDS), "the stream was not read to the gate");
    }
  }
}
