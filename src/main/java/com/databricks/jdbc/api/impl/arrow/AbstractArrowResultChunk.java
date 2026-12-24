package com.databricks.jdbc.api.impl.arrow;

import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.common.util.DriverUtil;
import com.databricks.jdbc.dbclient.IDatabricksHttpClient;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.core.ExternalLink;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.util.TransferPair;
import org.apache.commons.lang3.exception.ExceptionUtils;

/**
 * An abstract class that represents a chunk of query result.
 *
 * <p>This class provides methods for downloading, processing, and releasing the data in the chunk.
 * It also manages the state of the chunk and provides access to the data as Arrow record batches.
 */
public abstract class AbstractArrowResultChunk {
  private static final JdbcLogger LOGGER =
      JdbcLoggerFactory.getLogger(AbstractArrowResultChunk.class);

  protected static final Integer SECONDS_BUFFER_FOR_EXPIRY = 60;
  protected final long numRows;
  protected final long rowOffset;
  protected final long chunkIndex;
  protected final StatementId statementId;
  protected final BufferAllocator rootAllocator;

  /**
   * Future to track when the chunk becomes ready for consumption. This includes both the download
   * and processing phases. The state of the Future is updated by the {@link ChunkDownloadTask} and
   * indicates when the chunk's data is fully processed and available for use. For a chunk with
   * {@link #incrementalBatches}, it completes once the first record batch is readable.
   */
  protected final CompletableFuture<Void> chunkReadyFuture;

  protected final ArrowResultChunkStateMachine stateMachine;

  /**
   * Record batches of the chunk. A chunk parsed in one step installs all of them at once and is
   * readable once {@link ChunkStatus#PROCESSING_SUCCEEDED}. A chunk with {@link
   * #incrementalBatches} publishes each batch as it is parsed; its list is then guarded by {@link
   * #recordBatchLock}.
   */
  protected List<List<ValueVector>> recordBatchList = new ArrayList<>();

  /**
   * Set when the chunk is downloaded by {@link StreamingChunkDownloadTask}: batches become readable
   * as they are parsed and {@link #chunkReadyFuture} completes with the first one.
   */
  boolean incrementalBatches;

  private final Object recordBatchLock = new Object();

  /** Publication state of {@link #recordBatchList}, guarded by {@link #recordBatchLock}. */
  private enum BatchListState {
    OPEN,
    COMPLETE,
    FAILED,
    RELEASED
  }

  private BatchListState batchListState = BatchListState.OPEN;
  private Throwable batchListFailure;

  protected ExternalLink chunkLink;
  protected Instant expiryTime;
  protected String errorMessage;
  protected List<String> arrowMetadata;
  protected int chunkReadyTimeoutSeconds;

  static final class ArrowData {
    private final List<List<ValueVector>> valueVectors;
    private final List<String> metadata;
    private final long rowCount;

    public ArrowData(List<List<ValueVector>> valueVectors, List<String> metadata, long rowCount) {
      this.valueVectors = valueVectors;
      this.metadata = metadata;
      this.rowCount = rowCount;
    }

    public List<List<ValueVector>> getValueVectors() {
      return valueVectors;
    }

    public List<String> getMetadata() {
      return metadata;
    }

    public long getRowCount() {
      return rowCount;
    }
  }

  protected AbstractArrowResultChunk(
      long numRows,
      long rowOffset,
      long chunkIndex,
      StatementId statementId,
      ChunkStatus initialStatus,
      ExternalLink chunkLink,
      Instant expiryTime,
      int chunkReadyTimeoutSeconds) {
    this.numRows = numRows;
    this.rowOffset = rowOffset;
    this.chunkIndex = chunkIndex;
    this.statementId = statementId;
    this.rootAllocator = ArrowBufferAllocator.getBufferAllocator();
    this.chunkReadyFuture = new CompletableFuture<>();
    this.chunkLink = chunkLink;
    this.expiryTime = expiryTime;
    this.stateMachine = new ArrowResultChunkStateMachine(initialStatus, chunkIndex, statementId);
    this.chunkReadyTimeoutSeconds = chunkReadyTimeoutSeconds;
  }

  /**
   * Returns the index of this chunk.
   *
   * @return chunk index
   */
  public Long getChunkIndex() {
    return chunkIndex;
  }

  /**
   * Returns the start row offset of this chunk in the overall result set.
   *
   * @return row offset
   */
  public long getStartRowOffset() {
    return rowOffset;
  }

  /**
   * Checks if the chunk link is invalid or expired.
   *
   * @return true if link is invalid, false otherwise
   */
  public boolean isChunkLinkInvalid() {
    return getStatus() == ChunkStatus.PENDING
        || (!DriverUtil.isRunningAgainstFake()
            && expiryTime.minusSeconds(SECONDS_BUFFER_FOR_EXPIRY).isBefore(Instant.now()));
  }

  /**
   * Releases all resources associated with this chunk.
   *
   * @return true if chunk was released, false if it was already released
   */
  public boolean releaseChunk() {
    synchronized (recordBatchLock) {
      if (getStatus() == ChunkStatus.CHUNK_RELEASED) {
        return false;
      }

      if (getStatus() == ChunkStatus.PROCESSING_SUCCEEDED) {
        logAllocatorStats("BeforeRelease");
        purgeArrowData(this.recordBatchList);
        rootAllocator.close();
      } else if (incrementalBatches) {
        // Still being parsed: free the published batches now. The download closes the allocator
        // once it sees the release (see publishArrowData).
        purgeArrowData(this.recordBatchList);
      }
      batchListState = BatchListState.RELEASED;
      recordBatchLock.notifyAll();
      setStatus(ChunkStatus.CHUNK_RELEASED);
    }

    return true;
  }

  public ExternalLink getChunkLink() {
    return chunkLink;
  }

  /**
   * Sets the external link details for this chunk.
   *
   * @param chunk the external link information
   */
  public void setChunkLink(ExternalLink chunk) {
    chunkLink = chunk;
    expiryTime = Instant.parse(chunk.getExpiration());
    setStatus(ChunkStatus.URL_FETCHED);
  }

  /**
   * Returns the current status of the chunk.
   *
   * @return current ChunkStatus
   */
  public ChunkStatus getStatus() {
    return stateMachine.getCurrentStatus();
  }

  /**
   * Downloads and initializes data for this chunk using the provided HTTP client and compression
   * codec.
   *
   * @param httpClient the HTTP client to use for downloading
   * @param compressionCodec the compression codec to use for decompression
   * @param speedThreshold the minimum expected download speed in MB/s for logging warnings
   * @throws DatabricksParsingException if there is an error parsing the data
   * @throws IOException if there is an error downloading or reading the data
   */
  protected abstract void downloadData(
      IDatabricksHttpClient httpClient, CompressionCodec compressionCodec, double speedThreshold)
      throws DatabricksParsingException, IOException;

  /** Handles a failure during the download or processing of this chunk. */
  protected abstract void handleFailure(Exception exception, ChunkStatus failedStatus)
      throws DatabricksParsingException;

  /**
   * Returns the number of record batches in the chunk.
   *
   * @return number of record batches
   */
  protected int getRecordBatchCountInChunk() {
    return getStatus() == ChunkStatus.PROCESSING_SUCCEEDED ? recordBatchList.size() : 0;
  }

  /**
   * Returns the list of record batches, where each record batch is a list of value vectors.
   *
   * @return List of record batches
   */
  protected List<List<ValueVector>> getRecordBatchList() {
    return recordBatchList;
  }

  /**
   * Returns the total number of rows in the chunk.
   *
   * @return number of rows
   */
  protected long getNumRows() {
    return numRows;
  }

  /**
   * Returns record batch {@code batchIndex}. While an incremental chunk is still being parsed,
   * waits for the batch as {@link StreamingChunkProvider#getChunk} waits for the chunk: for at most
   * the chunk ready timeout, failing if the download fails or the chunk is released first.
   *
   * @return the batch, or null if an incremental chunk ends without it
   * @throws IndexOutOfBoundsException if a chunk parsed in one step has no such batch
   */
  List<ValueVector> awaitRecordBatch(int batchIndex) throws DatabricksSQLException {
    if (!incrementalBatches) {
      return recordBatchList.get(batchIndex);
    }
    synchronized (recordBatchLock) {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(chunkReadyTimeoutSeconds);
      while (batchIndex >= recordBatchList.size() && batchListState == BatchListState.OPEN) {
        try {
          if (chunkReadyTimeoutSeconds <= 0) {
            recordBatchLock.wait();
          } else {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
              throw new DatabricksSQLException(
                  "Timeout waiting for chunk "
                      + chunkIndex
                      + " (timeout: "
                      + chunkReadyTimeoutSeconds
                      + "s)",
                  DatabricksDriverErrorCode.CHUNK_READY_ERROR);
            }
            TimeUnit.NANOSECONDS.timedWait(recordBatchLock, remaining);
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new DatabricksSQLException(
              "Interrupted waiting for chunk " + chunkIndex,
              e,
              DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR);
        }
      }
      if (batchIndex < recordBatchList.size()) {
        return recordBatchList.get(batchIndex);
      }
      if (batchListState == BatchListState.COMPLETE) {
        return null;
      }
      // failed, or released (e.g. closed by another thread) while waiting
      throw new DatabricksSQLException(
          "Failed to prepare chunk " + chunkIndex,
          batchListFailure,
          DatabricksDriverErrorCode.CHUNK_READY_ERROR);
    }
  }

  /**
   * Returns whether the chunk has a record batch after {@code batchIndex} or, while it is still
   * being parsed, may publish one. Never blocks.
   */
  boolean hasRecordBatchAfter(int batchIndex) {
    if (!incrementalBatches) {
      return batchIndex < getRecordBatchCountInChunk() - 1;
    }
    synchronized (recordBatchLock) {
      return batchListState != BatchListState.COMPLETE || batchIndex < recordBatchList.size() - 1;
    }
  }

  /** Closes record batch {@code batchIndex} of an incremental chunk once the cursor is past it. */
  void closeRecordBatch(int batchIndex) {
    if (!incrementalBatches) {
      return;
    }
    synchronized (recordBatchLock) {
      if (batchIndex < recordBatchList.size()) {
        recordBatchList.set(batchIndex, Collections.emptyList()).forEach(ValueVector::close);
      }
    }
  }

  /**
   * Makes the cursor of an incremental chunk report {@code failure} once it reaches the batches
   * that were not published, when the download fails after {@link #chunkReadyFuture} completed.
   */
  void failRecordBatches(Throwable failure) {
    synchronized (recordBatchLock) {
      if (batchListState == BatchListState.OPEN) {
        batchListState = BatchListState.FAILED;
        batchListFailure = failure;
        recordBatchLock.notifyAll();
      }
    }
  }

  /**
   * Updates the status of the chunk.
   *
   * @param targetStatus new status to set
   */
  protected void setStatus(ChunkStatus targetStatus) {
    if (getStatus() == ChunkStatus.CHUNK_RELEASED) {
      LOGGER.debug(
          "Skipping transition to {} — chunk [{}] already released", targetStatus, chunkIndex);
      return;
    }
    try {
      stateMachine.transition(targetStatus);
    } catch (DatabricksParsingException e) {
      LOGGER.warn(
          "Failed to transition to state [{}] from state [{}] for chunk [{}] and statement [{}]. Stack trace: {}",
          targetStatus,
          getStatus(),
          chunkIndex,
          StatementId.loggableStatementId(statementId),
          ExceptionUtils.getStackTrace(e));
    }
  }

  /**
   * Returns an iterator for traversing the rows in this chunk.
   *
   * @return ArrowResultChunkIterator for this chunk
   */
  protected ArrowResultChunkIterator getChunkIterator() {
    return new ArrowResultChunkIterator(this);
  }

  protected CompletableFuture<Void> getChunkReadyFuture() {
    return chunkReadyFuture;
  }

  /**
   * Waits for the chunk to be ready for consumption.
   *
   * @throws ExecutionException if the chunk download or processing throws an exception
   * @throws InterruptedException if the thread is interrupted while waiting
   * @throws TimeoutException if the chunk is not ready within the timeout
   */
  protected void waitForChunkReady()
      throws ExecutionException, InterruptedException, TimeoutException {
    try {
      if (chunkReadyTimeoutSeconds <= 0) {
        // Wait indefinitely when timeout is 0 or negative
        chunkReadyFuture.get();
      } else {
        chunkReadyFuture.get(chunkReadyTimeoutSeconds, TimeUnit.SECONDS);
      }

    } catch (InterruptedException e) {
      LOGGER.error(
          e,
          "Chunk download interrupted for chunk index {} and statement {}",
          chunkIndex,
          StatementId.loggableStatementId(statementId));
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  /**
   * Decompresses the given {@link InputStream} and initializes {@link #recordBatchList} from
   * decompressed stream.
   *
   * @param inputStream the input stream to decompress
   * @throws DatabricksSQLException if decompression fails
   * @throws IOException if reading from the stream fails
   */
  protected void initializeData(InputStream inputStream)
      throws DatabricksSQLException, IOException {
    setArrowData(readArrowData(inputStream));
  }

  /** Parses an Arrow IPC stream into record batches without changing the chunk status. */
  ArrowData readArrowData(InputStream inputStream) throws IOException {
    LOGGER.debug(
        "Parsing data for chunk index {} and statement {}",
        chunkIndex,
        StatementId.loggableStatementId(statementId));
    return getRecordBatchList(inputStream, rootAllocator, statementId, chunkIndex);
  }

  /**
   * Installs parsed record batches and marks the chunk {@link ChunkStatus#PROCESSING_SUCCEEDED}.
   */
  void setArrowData(ArrowData arrowData) {
    synchronized (recordBatchLock) {
      if (batchListState == BatchListState.RELEASED) {
        purgeArrowData(arrowData.getValueVectors()); // released while it was being parsed
        return;
      }
      recordBatchList = arrowData.getValueVectors();
      arrowMetadata = arrowData.getMetadata();
      batchListState = BatchListState.COMPLETE;
      LOGGER.debug(
          "Data parsed for chunk index {} and statement {}. Row count: {}",
          chunkIndex,
          StatementId.loggableStatementId(statementId),
          arrowData.getRowCount());
      setStatus(ChunkStatus.PROCESSING_SUCCEEDED);
    }
  }

  /**
   * Parses an Arrow IPC stream into an incremental chunk, publishing each record batch as soon as
   * it is read and completing {@link #chunkReadyFuture} with the first one. Batches published by an
   * earlier attempt are read again and dropped. At the end of the stream the chunk becomes {@link
   * ChunkStatus#PROCESSING_SUCCEEDED}.
   *
   * @throws InterruptedIOException if the chunk is released before the end of the stream
   */
  void publishArrowData(InputStream inputStream) throws IOException {
    int publishedBatches;
    synchronized (recordBatchLock) {
      publishedBatches = recordBatchList.size();
    }
    boolean parsed = false;
    try {
      try (ArrowStreamReader arrowStreamReader =
          new ArrowStreamReader(inputStream, rootAllocator)) {
        VectorSchemaRoot vectorSchemaRoot = arrowStreamReader.getVectorSchemaRoot();
        if (publishedBatches == 0) {
          // No cursor reads the metadata before the first batch is published.
          arrowMetadata = getMetadataInformationFromSchemaRoot(vectorSchemaRoot);
        }
        for (int batch = 0; arrowStreamReader.loadNextBatch(); batch++) {
          if (batch >= publishedBatches) {
            if (!publishRecordBatch(getVectorsFromSchemaRoot(vectorSchemaRoot, rootAllocator))) {
              throw new InterruptedIOException("Chunk released during download");
            }
            chunkReadyFuture.complete(null);
          }
          vectorSchemaRoot.clear();
        }
      }
      parsed = true;
    } finally {
      synchronized (recordBatchLock) {
        if (batchListState == BatchListState.RELEASED) {
          // releaseChunk() leaves the allocator open while the stream is being parsed.
          rootAllocator.close();
        } else if (parsed) {
          batchListState = BatchListState.COMPLETE;
          recordBatchLock.notifyAll();
          setStatus(ChunkStatus.DOWNLOAD_SUCCEEDED);
          setStatus(ChunkStatus.PROCESSING_SUCCEEDED);
        }
      }
    }
  }

  /** Publishes a record batch of an incremental chunk, or closes it if the chunk is released. */
  private boolean publishRecordBatch(List<ValueVector> batch) {
    synchronized (recordBatchLock) {
      if (batchListState == BatchListState.RELEASED) {
        batch.forEach(ValueVector::close);
        return false;
      }
      recordBatchList.add(batch);
      recordBatchLock.notifyAll();
      return true;
    }
  }

  protected List<String> getArrowMetadata() {
    return arrowMetadata;
  }

  /**
   * Reads Arrow format data from an input stream and converts it into a list of record batches.
   * Each record batch is represented as a list of {@link ValueVector}s.
   */
  private ArrowData getRecordBatchList(
      InputStream inputStream,
      BufferAllocator rootAllocator,
      StatementId statementId,
      long chunkIndex)
      throws IOException {
    List<List<ValueVector>> recordBatchList = new ArrayList<>();
    List<String> metadata = new ArrayList<>();
    long rowCount = 0L;
    try (ArrowStreamReader arrowStreamReader = new ArrowStreamReader(inputStream, rootAllocator)) {
      VectorSchemaRoot vectorSchemaRoot = arrowStreamReader.getVectorSchemaRoot();

      // Extract metadata from VectorSchemaRoot before loading any batches.
      // The Arrow IPC format sends the schema first (before any record batches),
      // so field metadata is available even when there are 0 rows.
      // VectorSchemaRoot will contain field vectors with metadata, but rowCount will be 0.
      if (vectorSchemaRoot != null && vectorSchemaRoot.getFieldVectors() != null) {
        metadata = getMetadataInformationFromSchemaRoot(vectorSchemaRoot);
        LOGGER.debug(
            "Extracted metadata from VectorSchemaRoot before loading batches. "
                + "Schema has {} fields. Statement: {}, Chunk: {}",
            vectorSchemaRoot.getFieldVectors().size(),
            StatementId.loggableStatementId(statementId),
            chunkIndex);
      }

      while (arrowStreamReader.loadNextBatch()) {
        rowCount += vectorSchemaRoot.getRowCount();
        recordBatchList.add(getVectorsFromSchemaRoot(vectorSchemaRoot, rootAllocator));
        vectorSchemaRoot.clear();
      }
    } catch (ClosedByInterruptException e) {
      // release resources if thread is interrupted when reading arrow data
      LOGGER.error(
          e,
          "Data parsing interrupted for chunk index [{}] and statement [{}]. Error [{}]",
          chunkIndex,
          StatementId.loggableStatementId(statementId),
          e.getMessage());
      purgeArrowData(recordBatchList);
    } catch (IOException | RuntimeException e) {
      LOGGER.error(
          "Error while reading arrow data, purging the local list and rethrowing the exception.");
      purgeArrowData(recordBatchList);
      throw e;
    }

    return new ArrowData(recordBatchList, metadata, rowCount);
  }

  private List<String> getMetadataInformationFromSchemaRoot(VectorSchemaRoot vectorSchemaRoot) {
    return vectorSchemaRoot.getFieldVectors().stream()
        .map(
            fieldVector ->
                com.databricks.jdbc.common.util.DatabricksTypeUtil.getArrowTypeText(
                    fieldVector.getField()))
        .collect(Collectors.toList());
  }

  /**
   * Transfers the data from the given {@link VectorSchemaRoot} to a list of {@link ValueVector}s.
   */
  private List<ValueVector> getVectorsFromSchemaRoot(
      VectorSchemaRoot vectorSchemaRoot, BufferAllocator rootAllocator) {
    return vectorSchemaRoot.getFieldVectors().stream()
        .map(
            fieldVector -> {
              TransferPair transferPair = fieldVector.getTransferPair(rootAllocator);
              transferPair.transfer();
              return transferPair.getTo();
            })
        .collect(Collectors.toList());
  }

  private void logAllocatorStats(String event) {
    long allocatedMemory = rootAllocator.getAllocatedMemory();
    long peakMemory = rootAllocator.getPeakMemoryAllocation();
    long headRoom = rootAllocator.getHeadroom();
    long initReservation = rootAllocator.getInitReservation();

    LOGGER.debug(
        "Chunk allocator stats Log - Event: {}, Chunk Index: {}, Allocated Memory: {}, Peak Memory: {}, Headroom: {}, Init Reservation: {}",
        event,
        chunkIndex,
        allocatedMemory,
        peakMemory,
        headRoom,
        initReservation);
  }

  /** Releases all Arrow-related resources and clears the record batch list. */
  void purgeArrowData(List<List<ValueVector>> recordBatchList) {
    recordBatchList.forEach(vectors -> vectors.forEach(ValueVector::close));
    recordBatchList.clear();
  }
}
