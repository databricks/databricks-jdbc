package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.common.util.ArrowUtil.getColumnInfoList;
import static com.databricks.jdbc.common.util.DatabricksThriftUtil.createExternalLink;

import com.databricks.jdbc.api.impl.ComplexDataTypeParser;
import com.databricks.jdbc.api.impl.IExecutionResult;
import com.databricks.jdbc.api.impl.MetadataParser;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.dbclient.IDatabricksHttpClient;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.http.DatabricksHttpClientFactory;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TSparkArrowResultLink;
import com.databricks.jdbc.model.core.ChunkLinkFetchResult;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.ExternalLink;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.google.common.annotations.VisibleForTesting;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/** Result container for Arrow-based query results. */
public class ArrowResult implements IExecutionResult {
  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(ArrowResult.class);
  private final ChunkProvider chunkProvider;
  private long currentRowIndex = -1;
  private boolean isClosed;
  private ArrowResultChunkIterator chunkIterator;
  private List<ColumnInfo> columnInfos;
  private final IDatabricksSession session;

  public ArrowResult(
      ResultManifest resultManifest,
      ResultData resultData,
      StatementId statementId,
      IDatabricksSession session)
      throws DatabricksSQLException {
    this(
        resultManifest,
        resultData,
        statementId,
        session,
        DatabricksHttpClientFactory.getInstance().getClient(session.getConnectionContext()));
  }

  @VisibleForTesting
  ArrowResult(
      ResultManifest resultManifest,
      ResultData resultData,
      StatementId statementId,
      IDatabricksSession session,
      IDatabricksHttpClient httpClient)
      throws DatabricksSQLException {
    this.session = session;

    Long totalChunkCount = resultManifest.getTotalChunkCount();
    // ARROW_BATCH (APC) results are totals-independent: the payload and next_chunk_index decide.
    if (resultManifest.getFormat() != Format.ARROW_BATCH
        && totalChunkCount != null
        && totalChunkCount == 0) {
      LOGGER.debug(
          "Empty result (total_chunk_count=0) for statementId: {}, skipping chunk fetching",
          statementId.toSQLExecStatementId());
      this.chunkProvider = new EmptyChunkProvider();
    } else {
      IDatabricksConnectionContext connectionContext = session.getConnectionContext();
      if (resultManifest.getFormat() == Format.ARROW_BATCH) {
        if (hasExternalLinks(resultData)
            && resultData.getArrowBatches() != null
            && !resultData.getArrowBatches().isEmpty()) {
          // Inline batches would be silently dropped by the remote provider. This is a malformed
          // inline ARROW_BATCH payload, so it shares INLINE_CHUNK_PARSING_ERROR with the other
          // ArrowBatchPageDecoder payload-shape rejections.
          throw new DatabricksParsingException(
              "ARROW_BATCH result contains both arrow_batches and external_links",
              null,
              DatabricksDriverErrorCode.INLINE_CHUNK_PARSING_ERROR.name(),
              DatabricksDriverErrorCode.INLINE_CHUNK_PARSING_ERROR.getCode());
        }
        if (hasExternalLinks(resultData)) {
          LOGGER.debug(
              "Creating ArrowResult with remote links for statementId: {}",
              statementId.toSQLExecStatementId());
          this.chunkProvider =
              createRemoteChunkProvider(
                  statementId, resultManifest, resultData, session, httpClient);
        } else {
          this.chunkProvider =
              isEmptyArrowBatchResult(resultData)
                  ? new EmptyChunkProvider()
                  : new PagedArrowChunkProvider(
                      resultData, statementId, session, new ArrowBatchPageDecoder(resultManifest));
        }
      } else if (resultData.getAttachment() != null
          && (connectionContext.isBoundedSeaApiEnabled()
              || connectionContext.isAllPurposeCluster())) {
        LOGGER.debug(
            "Creating ArrowResult with SEA inline Arrow for statementId: {}",
            statementId.toSQLExecStatementId());
        this.chunkProvider =
            new PagedArrowChunkProvider(resultData, resultManifest, statementId, session);
      } else if (resultData.getAttachment() != null) {
        LOGGER.debug(
            "Creating ArrowResult with inline attachment for statementId: {}",
            statementId.toSQLExecStatementId());
        this.chunkProvider = new InlineChunkProvider(resultData, resultManifest);
      } else {
        LOGGER.debug(
            "Creating ArrowResult with remote links for statementId: {}",
            statementId.toSQLExecStatementId());
        this.chunkProvider =
            createRemoteChunkProvider(statementId, resultManifest, resultData, session, httpClient);
      }
    }
    this.columnInfos =
        resultManifest.getSchema().getColumnCount() == 0
            ? new ArrayList<>()
            : new ArrayList<>(resultManifest.getSchema().getColumns());
  }

  private static boolean hasExternalLinks(ResultData resultData) {
    return resultData.getExternalLinks() != null && !resultData.getExternalLinks().isEmpty();
  }

  private static boolean isEmptyArrowBatchResult(ResultData resultData) {
    return resultData.getNextChunkIndex() == null
        && (resultData.getRowCount() == null || Long.valueOf(0L).equals(resultData.getRowCount()))
        && (resultData.getArrowBatches() == null || resultData.getArrowBatches().isEmpty());
  }

  /**
   * Creates the appropriate remote chunk provider based on configuration.
   *
   * @param statementId The statement ID
   * @param resultManifest The result manifest containing chunk metadata
   * @param resultData The result data containing initial external links
   * @param session The session for fetching additional chunks
   * @param httpClient The HTTP client for downloading chunk data
   * @return A ChunkProvider instance
   */
  private static ChunkProvider createRemoteChunkProvider(
      StatementId statementId,
      ResultManifest resultManifest,
      ResultData resultData,
      IDatabricksSession session,
      IDatabricksHttpClient httpClient)
      throws DatabricksSQLException {

    IDatabricksConnectionContext connectionContext = session.getConnectionContext();
    boolean usesBoundedResultContract =
        connectionContext.isBoundedSeaApiEnabled() || connectionContext.isAllPurposeCluster();

    // Bounded SEA and APC results may omit manifest totals, so both require the streaming provider.
    if (connectionContext.isStreamingChunkProviderEnabled() || usesBoundedResultContract) {
      LOGGER.info(
          "Using StreamingChunkProvider for statementId: {}", statementId.toSQLExecStatementId());

      ChunkLinkFetcher linkFetcher = new SeaChunkLinkFetcher(session, statementId);
      CompressionCodec compressionCodec = resultManifest.getResultCompression();
      int maxChunksInMemory = connectionContext.getCloudFetchThreadPoolSize();
      int linkPrefetchWindow = connectionContext.getLinkPrefetchWindow();
      int chunkReadyTimeoutSeconds = connectionContext.getChunkReadyTimeoutSeconds();
      double cloudFetchSpeedThreshold = connectionContext.getCloudFetchSpeedThreshold();

      // Convert ExternalLinks to ChunkLinkFetchResult for the provider.
      // Bounded SEA and APC: pass null for totalChunkCount — we must not depend on
      // manifest.{chunks, total_chunk_count, total_row_count} per the bounded API contract.
      Long totalChunkCount = usesBoundedResultContract ? null : resultManifest.getTotalChunkCount();
      ChunkLinkFetchResult initialLinks =
          convertToChunkLinkFetchResult(resultData.getExternalLinks(), totalChunkCount);

      return new StreamingChunkProvider(
          linkFetcher,
          httpClient,
          compressionCodec,
          statementId,
          maxChunksInMemory,
          linkPrefetchWindow,
          chunkReadyTimeoutSeconds,
          cloudFetchSpeedThreshold,
          connectionContext,
          initialLinks);
    } else {
      // Use the original RemoteChunkProvider
      return new RemoteChunkProvider(
          statementId,
          resultManifest,
          resultData,
          session,
          httpClient,
          connectionContext.getCloudFetchThreadPoolSize());
    }
  }

  public ArrowResult(
      TFetchResultsResp resultsResp,
      IDatabricksStatementInternal parentStatementId,
      IDatabricksSession session)
      throws SQLException {
    this(
        resultsResp,
        parentStatementId,
        session,
        DatabricksHttpClientFactory.getInstance().getClient(session.getConnectionContext()));
  }

  @VisibleForTesting
  ArrowResult(
      TFetchResultsResp resultsResp,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session,
      IDatabricksHttpClient httpClient)
      throws SQLException {
    this.session = session;
    this.columnInfos = getColumnInfoList(resultsResp.getResultSetMetadata());
    this.chunkProvider =
        createThriftRemoteChunkProvider(resultsResp, parentStatement, session, httpClient);
  }

  /**
   * Creates the appropriate remote chunk provider for Thrift based on configuration.
   *
   * @param resultsResp The Thrift fetch results response
   * @param parentStatement The parent statement for fetching additional chunks
   * @param session The session for fetching additional chunks
   * @param httpClient The HTTP client for downloading chunk data
   * @return A ChunkProvider instance
   */
  private static ChunkProvider createThriftRemoteChunkProvider(
      TFetchResultsResp resultsResp,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session,
      IDatabricksHttpClient httpClient)
      throws SQLException {

    IDatabricksConnectionContext connectionContext = session.getConnectionContext();
    CompressionCodec compressionCodec =
        CompressionCodec.getCompressionMapping(resultsResp.getResultSetMetadata());

    if (connectionContext.isStreamingChunkProviderEnabled()) {
      StatementId statementId = parentStatement.getStatementId();
      LOGGER.info(
          "Using StreamingChunkProvider for Thrift statementId: {}",
          StatementId.loggableStatementId(statementId));

      ChunkLinkFetcher linkFetcher = new ThriftChunkLinkFetcher(session, statementId);
      int maxChunksInMemory = connectionContext.getCloudFetchThreadPoolSize();
      int linkPrefetchWindow = connectionContext.getLinkPrefetchWindow();
      int chunkReadyTimeoutSeconds = connectionContext.getChunkReadyTimeoutSeconds();
      double cloudFetchSpeedThreshold = connectionContext.getCloudFetchSpeedThreshold();

      // Convert initial Thrift links to ChunkLinkFetchResult
      ChunkLinkFetchResult initialLinks = convertThriftLinksToChunkLinkFetchResult(resultsResp);

      return new StreamingChunkProvider(
          linkFetcher,
          httpClient,
          compressionCodec,
          statementId,
          maxChunksInMemory,
          linkPrefetchWindow,
          chunkReadyTimeoutSeconds,
          cloudFetchSpeedThreshold,
          connectionContext,
          initialLinks);
    } else {
      // Use the original RemoteChunkProvider
      return new RemoteChunkProvider(
          parentStatement,
          resultsResp,
          session,
          httpClient,
          connectionContext.getCloudFetchThreadPoolSize(),
          compressionCodec);
    }
  }

  public List<String> getArrowMetadata() throws DatabricksSQLException {
    if (chunkProvider == null || chunkProvider.getChunk() == null) {
      return null;
    }
    return chunkProvider.getChunk().getArrowMetadata();
  }

  /** {@inheritDoc} */
  @Override
  public Object getObject(int columnIndex) throws DatabricksSQLException {
    if (columnIndex < 0 || columnIndex >= columnInfos.size()) {
      throw new DatabricksSQLException(
          "Column index out of bounds: " + columnIndex, DatabricksDriverErrorCode.INVALID_STATE);
    }
    ColumnInfo columnInfo = columnInfos.get(columnIndex);
    ColumnInfoTypeName requiredType = columnInfo.getTypeName();
    String arrowMetadata = chunkIterator.getType(columnIndex);
    if (arrowMetadata == null) {
      arrowMetadata = columnInfo.getTypeText();
    }

    return getObjectWithComplexTypeHandling(
        session, chunkIterator, columnIndex, requiredType, arrowMetadata, columnInfo);
  }

  /** {@inheritDoc} */
  @Override
  public Object getTemporalObject(int columnIndex) throws DatabricksSQLException {
    if (columnIndex < 0 || columnIndex >= columnInfos.size()) {
      return getObject(columnIndex); // reports the invalid index
    }
    if (chunkIterator == null) {
      throw new DatabricksSQLException(
          "Cursor is before first row",
          DatabricksDriverErrorCode.INVALID_STATE.name(),
          DatabricksDriverErrorCode.INVALID_STATE);
    }
    if (chunkIterator.hasJavaTimeVector(columnIndex)) {
      return chunkIterator.getJavaTimeObjectAtCurrentRow(columnIndex);
    }
    return getObject(columnIndex);
  }

  @VisibleForTesting
  public static boolean isComplexType(ColumnInfoTypeName type) {
    return type == ColumnInfoTypeName.ARRAY
        || type == ColumnInfoTypeName.MAP
        || type == ColumnInfoTypeName.STRUCT;
  }

  @VisibleForTesting
  public static boolean isGeospatialType(ColumnInfoTypeName type) {
    return type == ColumnInfoTypeName.GEOMETRY || type == ColumnInfoTypeName.GEOGRAPHY;
  }

  /** {@inheritDoc} */
  @Override
  public long getCurrentRow() {
    return currentRowIndex;
  }

  /** {@inheritDoc} */
  @Override
  public boolean next() throws DatabricksSQLException {
    if (isClosed) {
      return false;
    }

    if (chunkIterator != null && chunkIterator.nextRow()) {
      currentRowIndex++;
      return true;
    }

    // The current chunk is exhausted (or none is open yet): move to the next one, skipping
    // zero-row chunks (e.g. an empty page that still carries next_chunk_index).
    while (chunkProvider.hasNextChunk() && chunkProvider.next()) {
      chunkIterator = chunkProvider.getChunk().getChunkIterator();
      if (chunkIterator.nextRow()) {
        currentRowIndex++;
        return true;
      }
    }
    return false;
  }

  /** {@inheritDoc} */
  @Override
  public boolean hasNext() {
    if (isClosed) {
      return false;
    }

    // Check if there are any more rows available in the current chunk
    if (chunkIterator != null && chunkIterator.hasNextRow()) {
      return true;
    }

    // For inline arrow, check if the chunk extractor has more chunks
    // Otherwise, check the chunk downloader
    return chunkProvider.hasNextChunk();
  }

  /** {@inheritDoc} */
  @Override
  public void close() {
    isClosed = true;
    chunkProvider.close();
  }

  @Override
  public long getRowCount() {
    return chunkProvider.getRowCount();
  }

  @Override
  public long getChunkCount() {
    return chunkProvider.getChunkCount();
  }

  /**
   * Returns the chunk provider for testing purposes.
   *
   * @return the chunk provider
   */
  @VisibleForTesting
  public ChunkProvider getChunkProvider() {
    return chunkProvider;
  }

  protected static Object getObjectWithComplexTypeHandling(
      IDatabricksSession session,
      ArrowResultChunkIterator chunkIterator,
      int columnIndex,
      ColumnInfoTypeName requiredType,
      String arrowMetadata,
      ColumnInfo columnInfo)
      throws DatabricksSQLException {
    boolean isComplexDatatypeSupportEnabled =
        session.getConnectionContext().isComplexDatatypeSupportEnabled();
    boolean isGeoSpatialSupportEnabled =
        session.getConnectionContext().isGeoSpatialSupportEnabled();

    if (!isGeoSpatialSupportEnabled && isGeospatialType(requiredType)) {
      LOGGER.debug("Geospatial support is disabled, converting {} to STRING", requiredType);
      return chunkIterator.getColumnObjectAtCurrentRow(
          columnIndex, ColumnInfoTypeName.STRING, "STRING", columnInfo);
    }

    if (!isComplexDatatypeSupportEnabled && isComplexType(requiredType)) {
      LOGGER.debug("Complex datatype support is disabled, converting complex type to STRING");
      Object result =
          chunkIterator.getColumnObjectAtCurrentRow(
              columnIndex, ColumnInfoTypeName.STRING, "STRING", columnInfo);
      if (result == null) {
        return null;
      }
      ComplexDataTypeParser parser = chunkIterator.getComplexParser(columnIndex, true);
      if (MetadataParser.containsGeospatialType(arrowMetadata)) {
        return parser.formatGeospatialComplexTypeString(
            result.toString(), requiredType.name(), arrowMetadata);
      }
      return parser.formatComplexTypeStringForResult(
          result.toString(), requiredType.name(), arrowMetadata);
    }

    if (isComplexType(requiredType)) {
      return chunkIterator.getColumnObjectAtCurrentRow(
          columnIndex, requiredType, arrowMetadata, columnInfo, isGeoSpatialSupportEnabled);
    }

    return chunkIterator.getColumnObjectAtCurrentRow(
        columnIndex, requiredType, arrowMetadata, columnInfo);
  }

  /**
   * Converts a collection of ExternalLinks to a ChunkLinkFetchResult.
   *
   * @param externalLinks The external links to convert, may be null
   * @param totalChunkCount The total chunk count from result manifest, may be null
   * @return A ChunkLinkFetchResult, or endOfStream if chunk count is zero, or null if unknown
   */
  private static ChunkLinkFetchResult convertToChunkLinkFetchResult(
      Collection<ExternalLink> externalLinks, Long totalChunkCount) {
    if (externalLinks == null || externalLinks.isEmpty()) {
      // total_chunk_count == 0: explicit empty result
      if (totalChunkCount != null && totalChunkCount == 0) {
        LOGGER.debug("Total chunk count is zero, returning end of stream");
        return ChunkLinkFetchResult.endOfStream();
      }
      // Bounded-SEA mode omits total_chunk_count; empty links means the server has no chunks.
      if (totalChunkCount == null) {
        LOGGER.debug("No external links and total_chunk_count absent — treating as end of stream");
        return ChunkLinkFetchResult.endOfStream();
      }
      return null;
    }

    List<ExternalLink> linkList =
        externalLinks instanceof List
            ? (List<ExternalLink>) externalLinks
            : new ArrayList<>(externalLinks);

    // Derive hasMore and nextRowOffset from last link (SEA style)
    ExternalLink lastLink = linkList.get(linkList.size() - 1);
    boolean hasMore = lastLink.getNextChunkIndex() != null;
    long nextFetchIndex = hasMore ? lastLink.getNextChunkIndex() : -1;
    long nextRowOffset = lastLink.getRowOffset() + lastLink.getRowCount();

    LOGGER.debug(
        "Converting ExternalLinks to ChunkLinkFetchResult: linkCount={}, hasMore={}, nextFetchIndex={}, nextRowOffset={}",
        linkList.size(),
        hasMore,
        nextFetchIndex,
        nextRowOffset);

    return ChunkLinkFetchResult.of(linkList, hasMore, nextFetchIndex, nextRowOffset);
  }

  /**
   * Converts Thrift result links to a ChunkLinkFetchResult.
   *
   * <p>This method converts TSparkArrowResultLink from the Thrift response to the unified
   * ChunkLinkFetchResult format used by StreamingChunkProvider.
   *
   * @param resultsResp The Thrift fetch results response containing initial links
   * @return A ChunkLinkFetchResult, or endOfStream if no more rows, or null if unknown
   */
  private static ChunkLinkFetchResult convertThriftLinksToChunkLinkFetchResult(
      TFetchResultsResp resultsResp) {
    List<TSparkArrowResultLink> resultLinks = resultsResp.getResults().getResultLinks();
    if (resultLinks == null || resultLinks.isEmpty()) {
      // If hasMoreRows is false, return end of stream
      if (!resultsResp.hasMoreRows) {
        LOGGER.debug("No result links and hasMoreRows is false, returning end of stream");
        return ChunkLinkFetchResult.endOfStream();
      }
      return null;
    }

    List<ExternalLink> chunkLinks = new ArrayList<>();
    int lastIndex = resultLinks.size() - 1;
    boolean hasMoreRows = resultsResp.hasMoreRows;

    for (int linkIndex = 0; linkIndex < resultLinks.size(); linkIndex++) {
      TSparkArrowResultLink thriftLink = resultLinks.get(linkIndex);

      // Convert Thrift link to ExternalLink (sets chunkIndex, rowOffset, rowCount, etc.)
      ExternalLink externalLink = createExternalLink(thriftLink, linkIndex);

      // For the last link, set nextChunkIndex based on hasMoreRows
      if (linkIndex == lastIndex) {
        if (hasMoreRows) {
          // More chunks available - next fetch should start from lastIndex + 1
          externalLink.setNextChunkIndex((long) linkIndex + 1);
        }
        // If hasMoreRows is false, nextChunkIndex remains null (end of stream)
      } else {
        // Not the last link - next chunk follows immediately
        externalLink.setNextChunkIndex((long) linkIndex + 1);
      }

      chunkLinks.add(externalLink);
    }

    // Calculate next fetch positions from last link
    TSparkArrowResultLink lastThriftLink = resultLinks.get(lastIndex);
    long nextFetchIndex = hasMoreRows ? lastIndex + 1 : -1;
    long nextRowOffset = lastThriftLink.getStartRowOffset() + lastThriftLink.getRowCount();

    return ChunkLinkFetchResult.of(chunkLinks, hasMoreRows, nextFetchIndex, nextRowOffset);
  }
}
