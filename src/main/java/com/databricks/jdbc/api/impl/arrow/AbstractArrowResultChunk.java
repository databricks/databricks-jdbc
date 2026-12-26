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
   * indicates when the chunk's data is fully processed and available for use.
   */
  protected final CompletableFuture<Void> chunkReadyFuture;

  /**
   * Completes when the chunk's first rows can be read: when {@link #chunkReadyFuture} completes
   * (with the same outcome), or earlier when {@link #offerFirstBatch} publishes the first record
   * batch of a chunk whose stream is still being parsed.
   */
  private final CompletableFuture<Void> firstRowsReadyFuture;

  /**
   * Guards the ownership of {@link #earlyBatch} between the producer publishing or installing
   * batches and the consumer releasing the chunk, so that every batch is freed exactly once.
   */
  private final Object earlyBatchLock = new Object();

  /** The first record batch published before the chunk completed. Owned by the chunk. */
  private volatile List<ValueVector> earlyBatch;

  /** Row count of the published first batch, or 0; guarded by {@link #earlyBatchLock}. */
  private int earlyBatchRows;

  /** Whether {@link #releaseChunk()} ran; guarded by {@link #earlyBatchLock}. */
  private boolean released;

  /** End of the timeout that all waits for this chunk share; see {@link #await}. */
  private long waitDeadlineNanos;

  /** Whether the first wait set {@link #waitDeadlineNanos}, which this write publishes. */
  private volatile boolean waitDeadlineSet;

  protected final ArrowResultChunkStateMachine stateMachine;
  protected volatile List<List<ValueVector>> recordBatchList;
  protected ExternalLink chunkLink;
  protected Instant expiryTime;
  protected String errorMessage;
  protected volatile List<String> arrowMetadata;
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
    CompletableFuture<Void> firstRowsReady = new CompletableFuture<>();
    chunkReadyFuture.whenComplete(
        (ignored, error) -> {
          if (error == null) {
            firstRowsReady.complete(null);
          } else {
            firstRowsReady.completeExceptionally(error);
          }
        });
    this.firstRowsReadyFuture = firstRowsReady;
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
    boolean succeeded;
    List<ValueVector> unfinishedBatch;
    synchronized (earlyBatchLock) {
      if (released) {
        return false;
      }
      // From here on, batches the producer publishes or installs are freed by the producer.
      released = true;
      succeeded = getStatus() == ChunkStatus.PROCESSING_SUCCEEDED;
      unfinishedBatch = earlyBatch;
      earlyBatch = null;
    }

    if (succeeded) {
      logAllocatorStats("BeforeRelease");
      purgeArrowData(this.recordBatchList);
      rootAllocator.close();
    } else if (unfinishedBatch != null) {
      // The chunk did not complete, so its published first batch is not in a completed list.
      unfinishedBatch.forEach(ValueVector::close);
    }
    setStatus(ChunkStatus.CHUNK_RELEASED);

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
    if (getStatus() == ChunkStatus.PROCESSING_SUCCEEDED) {
      return recordBatchList.size();
    }
    // While the chunk is partial only its published first batch can be read.
    return isPartial() ? 1 : 0;
  }

  /**
   * Returns whether only the chunk's first record batch can be read, because the rest of the chunk
   * has not been parsed successfully (yet). See {@link #awaitChunkComplete()}.
   */
  boolean isPartial() {
    return earlyBatch != null
        && (!chunkReadyFuture.isDone() || chunkReadyFuture.isCompletedExceptionally());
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
   * Returns the value vector for a specific record batch and column.
   *
   * @param recordBatchIndex index of the record batch
   * @param columnIndex index of the column
   * @return ValueVector for the specified position
   */
  protected ValueVector getColumnVector(int recordBatchIndex, int columnIndex) {
    return recordBatchList.get(recordBatchIndex).get(columnIndex);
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
   * Waits for the chunk's first rows to be ready for consumption. The rest of a {@link #isPartial()
   * partial} chunk is awaited with {@link #awaitChunkComplete()}.
   *
   * @throws ExecutionException if the chunk download or processing throws an exception
   * @throws InterruptedException if the thread is interrupted while waiting
   * @throws TimeoutException if the chunk is not ready within the timeout
   */
  protected void waitForChunkReady()
      throws ExecutionException, InterruptedException, TimeoutException {
    try {
      // A failure after the first batch was published still surfaces here.
      await(chunkReadyFuture.isCompletedExceptionally() ? chunkReadyFuture : firstRowsReadyFuture);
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
   * Waits until the whole chunk is parsed, with the timeout and error codes of {@link
   * AbstractRemoteChunkProvider#getChunk()}.
   *
   * @throws DatabricksSQLException if the chunk failed, timed out or the wait was interrupted
   */
  void awaitChunkComplete() throws DatabricksSQLException {
    try {
      await(chunkReadyFuture);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new DatabricksSQLException(
          "Operation interrupted while waiting for chunk ready",
          e,
          DatabricksDriverErrorCode.THREAD_INTERRUPTED_ERROR);
    } catch (ExecutionException e) {
      throw new DatabricksSQLException(
          "Failed to ready chunk", e.getCause(), DatabricksDriverErrorCode.CHUNK_READY_ERROR);
    } catch (TimeoutException e) {
      throw new DatabricksSQLException(
          "Timeout waiting for chunk "
              + chunkIndex
              + " (timeout: "
              + chunkReadyTimeoutSeconds
              + "s)",
          e,
          DatabricksDriverErrorCode.CHUNK_READY_ERROR);
    }
  }

  /**
   * Like {@link #awaitChunkComplete()}, but returns whether the chunk completed successfully
   * instead of creating (and so reporting) an exception.
   */
  boolean awaitChunkCompleteQuietly() {
    try {
      await(chunkReadyFuture);
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (ExecutionException | TimeoutException e) {
      return false;
    }
  }

  /**
   * Waits for {@code future} within what is left of the chunk's timeout, which starts with the
   * first wait for the chunk: a chunk whose rows are read in parts is then waited for no longer in
   * total than a chunk read whole.
   */
  private void await(CompletableFuture<Void> future)
      throws ExecutionException, InterruptedException, TimeoutException {
    if (chunkReadyTimeoutSeconds <= 0) {
      // Wait indefinitely when timeout is 0 or negative
      future.get();
    } else {
      long now = System.nanoTime();
      if (!waitDeadlineSet) {
        waitDeadlineNanos = now + TimeUnit.SECONDS.toNanos(chunkReadyTimeoutSeconds);
        waitDeadlineSet = true;
      }
      // Once the deadline has passed this times out at once, unless the future is done.
      future.get(waitDeadlineNanos - now, TimeUnit.NANOSECONDS);
    }
  }

  /**
   * Publishes the first record batch of a chunk whose stream is still being parsed, so that its
   * rows can be read before the rest of the chunk. Once published, the chunk owns the batch: a
   * failed parse does not free it, and a batch re-read by a retry, or offered after the chunk was
   * released, is closed instead.
   *
   * @return whether the chunk took ownership of {@code vectors}; false for an empty batch, which
   *     keeps the full wait
   * @throws IOException if a retry re-read a first batch with a different row count
   */
  boolean offerFirstBatch(List<ValueVector> vectors, List<String> metadata) throws IOException {
    int rows = vectors.isEmpty() ? 0 : vectors.get(0).getValueCount();
    synchronized (earlyBatchLock) {
      if (released) {
        vectors.forEach(ValueVector::close);
        return true;
      }
      if (earlyBatchRows > 0) {
        vectors.forEach(ValueVector::close);
        if (rows != earlyBatchRows) {
          throw new IOException(
              String.format(
                  "First record batch of chunk index [%d] has %d rows on retry, %d were read",
                  chunkIndex, rows, earlyBatchRows));
        }
        return true;
      }
      if (rows == 0) {
        return false;
      }
      arrowMetadata = metadata;
      recordBatchList = Collections.singletonList(vectors);
      earlyBatch = vectors;
      earlyBatchRows = rows;
    }
    firstRowsReadyFuture.complete(null);
    return true;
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
    return readArrowData(inputStream, false);
  }

  /**
   * Parses an Arrow IPC stream into record batches without changing the chunk status.
   *
   * @param publishFirstBatch whether the first record batch is offered to readers as soon as it is
   *     parsed; see {@link #offerFirstBatch}
   */
  ArrowData readArrowData(InputStream inputStream, boolean publishFirstBatch) throws IOException {
    LOGGER.debug(
        "Parsing data for chunk index {} and statement {}",
        chunkIndex,
        StatementId.loggableStatementId(statementId));
    return getRecordBatchList(
        inputStream, rootAllocator, statementId, chunkIndex, publishFirstBatch);
  }

  /**
   * Installs parsed record batches, after the published first batch if any, and marks the chunk
   * {@link ChunkStatus#PROCESSING_SUCCEEDED}. Frees them instead if the chunk was released.
   */
  void setArrowData(ArrowData arrowData) {
    List<List<ValueVector>> batches = arrowData.getValueVectors();
    synchronized (earlyBatchLock) {
      if (released) {
        purgeArrowData(batches);
        return;
      }
      List<ValueVector> published = earlyBatch;
      if (published != null) {
        List<List<ValueVector>> allBatches = new ArrayList<>(batches.size() + 1);
        allBatches.add(published);
        allBatches.addAll(batches);
        batches = allBatches;
      }
      arrowMetadata = arrowData.getMetadata();
      recordBatchList = batches;
      LOGGER.debug(
          "Data parsed for chunk index {} and statement {}. Row count: {}",
          chunkIndex,
          StatementId.loggableStatementId(statementId),
          arrowData.getRowCount());
      setStatus(ChunkStatus.PROCESSING_SUCCEEDED);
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
      long chunkIndex,
      boolean publishFirstBatch)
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

      boolean offerBatch = publishFirstBatch;
      while (arrowStreamReader.loadNextBatch()) {
        rowCount += vectorSchemaRoot.getRowCount();
        List<ValueVector> vectors = getVectorsFromSchemaRoot(vectorSchemaRoot, rootAllocator);
        // A published first batch is owned by the chunk, so the purges below never free it.
        if (!offerBatch || !offerFirstBatch(vectors, metadata)) {
          recordBatchList.add(vectors);
        }
        offerBatch = false;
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
