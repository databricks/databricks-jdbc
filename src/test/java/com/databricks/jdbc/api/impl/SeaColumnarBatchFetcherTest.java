package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verifyNoInteractions;

import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.ColumnVector;
import com.databricks.jdbc.model.core.ColumnarData;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class SeaColumnarBatchFetcherTest {
  private static final StatementId STATEMENT_ID = new StatementId("statementId");

  @Mock IDatabricksSession session;

  private static ResultManifest manifest(Long columnCount) {
    return new ResultManifest().setSchema(new ResultSchema().setColumnCount(columnCount));
  }

  private static ColumnVector strings(String... values) {
    return new ColumnVector().setStringValues(new ColumnVector.Values<>(Arrays.asList(values)));
  }

  private static ResultData page(ColumnVector... columns) {
    return new ResultData()
        .setChunkIndex(0L)
        .setRowOffset(0L)
        .setColumnarData(new ColumnarData().setColumns(Arrays.asList(columns)));
  }

  private static void assertInvalidState(SQLException e, String expectedMessage) {
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), e.getSQLState());
    assertEquals(DatabricksDriverErrorCode.INVALID_STATE.getCode(), e.getErrorCode());
    assertTrue(
        e.getMessage().contains(expectedMessage), () -> "Unexpected message: " + e.getMessage());
  }

  private DatabricksSQLException constructionFailure(ResultData data, ResultManifest manifest) {
    return assertThrows(
        DatabricksSQLException.class,
        () -> new SeaColumnarBatchFetcher(data, manifest, STATEMENT_ID, session));
  }

  @Test
  void acceptsMissingColumnarDataForEmptyPage() throws Exception {
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(new ResultData(), manifest(1L), STATEMENT_ID, session);

    assertTrue(fetcher.getInitialResponse().getResults().getColumns().isEmpty());
  }

  @Test
  void acceptsMissingInitialPageForEmptyResult() throws Exception {
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(null, manifest(1L).setTotalRowCount(0L), STATEMENT_ID, session);
    assertTrue(fetcher.getInitialResponse().getResults().getColumns().isEmpty());

    SeaColumnarBatchFetcher unknownCount =
        new SeaColumnarBatchFetcher(null, manifest(1L), STATEMENT_ID, session);
    assertFalse(unknownCount.getInitialResponse().isHasMoreRows());
  }

  @Test
  void rejectsMissingInitialPageForNonEmptyResult() {
    assertInvalidState(
        constructionFailure(null, manifest(1L).setTotalRowCount(2L)), "Missing SEA result page 0");
  }

  @Test
  void rejectsMissingInitialPageWhenUnknownRowCountButChunksReported() {
    assertInvalidState(
        constructionFailure(null, manifest(1L).setTotalChunkCount(2L)),
        "Missing SEA result page 0");
  }

  @Test
  void rejectsMissingColumnarDataForNonEmptyPage() {
    assertInvalidState(
        constructionFailure(new ResultData().setRowCount(1L), manifest(1L)),
        "Missing columnar_data");
  }

  @Test
  void rejectsColumnarDataMixedWithOtherPayloads() {
    ResultData withAttachment = page(strings("a"));
    withAttachment.setAttachment(new byte[] {1});
    assertInvalidState(
        constructionFailure(withAttachment, manifest(1L)), "Unexpected non-columnar payload");
    assertInvalidState(
        constructionFailure(
            page(strings("a")).setArrowBatches(java.util.Collections.emptyList()), manifest(1L)),
        "Unexpected non-columnar payload");
    assertInvalidState(
        constructionFailure(
            page(strings("a")).setDataArray(java.util.Collections.emptyList()), manifest(1L)),
        "Unexpected non-columnar payload");
    assertInvalidState(
        constructionFailure(
            page(strings("a")).setExternalLinks(java.util.Collections.emptyList()), manifest(1L)),
        "Unexpected non-columnar payload");
  }

  @Test
  void rejectsNonColumnarPayloadWithoutColumnarData() {
    assertInvalidState(
        constructionFailure(
            new ResultData().setDataArray(java.util.Collections.emptyList()), manifest(1L)),
        "Unexpected non-columnar payload");
  }

  @Test
  void rejectsColumnCountMismatchWithManifest() {
    assertInvalidState(
        constructionFailure(page(strings("a"), strings("b")), manifest(1L)),
        "does not match manifest schema");
  }

  @Test
  void rejectsInconsistentVectorLengths() {
    assertInvalidState(
        constructionFailure(page(strings("a", "b"), strings("c")), manifest(2L)),
        "inconsistent vector lengths");
  }

  @Test
  void rejectsVectorWithoutValuesArm() {
    assertInvalidState(
        constructionFailure(page(new ColumnVector()), manifest(1L)),
        "Unsupported columnar values arm");
  }

  @Test
  void rejectsNullVector() {
    assertInvalidState(
        constructionFailure(page((ColumnVector) null), manifest(1L)),
        "Unsupported columnar values arm");
  }

  @Test
  void rejectsChunkIndexMismatch() {
    assertInvalidState(
        constructionFailure(page(strings("a")).setChunkIndex(1L), manifest(1L)),
        "does not match requested chunk");
  }

  @Test
  void rejectsRowOffsetMismatch() {
    assertInvalidState(
        constructionFailure(page(strings("a")).setRowOffset(5L), manifest(1L)),
        "does not match requested row offset");
  }

  @Test
  void rejectsNonIncreasingNextChunkIndex() {
    assertInvalidState(
        constructionFailure(page(strings("a")).setNextChunkIndex(0L), manifest(1L)),
        "non-increasing next_chunk_index");
  }

  @Test
  void rejectsRowCountMismatch() {
    assertInvalidState(
        constructionFailure(page(strings("a")).setRowCount(2L), manifest(1L)),
        "does not match decoded row count");
  }

  @Test
  void rejectsManifestTotalRowCountMismatch() {
    assertInvalidState(
        constructionFailure(page(strings("a")), manifest(1L).setTotalRowCount(3L)),
        "does not match manifest total_row_count");
  }

  @Test
  void fetchNextBatchFailsWithoutContinuation() throws Exception {
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(page(strings("a")), manifest(1L), STATEMENT_ID, session);
    assertFalse(fetcher.getInitialResponse().isHasMoreRows());

    assertInvalidState(
        assertThrows(DatabricksSQLException.class, fetcher::fetchNextBatch),
        "no continuation page");
    verifyNoInteractions(session);
  }

  @Test
  void fetchNextBatchFailsAfterClose() throws Exception {
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(
            page(strings("a")).setNextChunkIndex(1L), manifest(1L), STATEMENT_ID, session);
    fetcher.close();

    assertTrue(fetcher.isClosed());
    assertInvalidState(
        assertThrows(DatabricksSQLException.class, fetcher::fetchNextBatch), "is closed");
    verifyNoInteractions(session);
  }

  @Test
  void acceptsMatchingPage() throws Exception {
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(
            page(strings("a", "b")).setRowCount(2L),
            manifest(1L).setTotalRowCount(2L),
            STATEMENT_ID,
            session);

    List<?> values =
        fetcher.getInitialResponse().getResults().getColumns().get(0).getStringVal().getValues();
    assertEquals(List.of("a", "b"), values);
  }

  @Test
  void mapsNullByteEntryToZero() throws Exception {
    ColumnVector bytes =
        new ColumnVector().setByteValues(new ColumnVector.Values<>(Arrays.asList(7, null)));
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(page(bytes), manifest(1L), STATEMENT_ID, session);

    List<?> byteValues =
        fetcher.getInitialResponse().getResults().getColumns().get(0).getByteVal().getValues();
    assertEquals(List.of((byte) 7, (byte) 0), byteValues);
  }

  @Test
  void mapsNullBinaryEntryToEmptyBuffer() throws Exception {
    ColumnVector binaries =
        new ColumnVector()
            .setBinaryValues(new ColumnVector.Values<>(Arrays.asList(new byte[] {1}, null)));
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(page(binaries), manifest(1L), STATEMENT_ID, session);

    List<ByteBuffer> values =
        fetcher.getInitialResponse().getResults().getColumns().get(0).getBinaryVal().getValues();
    assertEquals(2, values.size());
    assertEquals(0, values.get(1).remaining());
  }

  @Test
  void initialResponseIsReleasedAfterHandOff() throws Exception {
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(page(strings("a")), manifest(1L), STATEMENT_ID, session);

    assertNotNull(fetcher.getInitialResponse());
    assertNull(fetcher.getInitialResponse());
  }

  @Test
  void closeReleasesInitialResponse() throws Exception {
    SeaColumnarBatchFetcher fetcher =
        new SeaColumnarBatchFetcher(page(strings("a")), manifest(1L), STATEMENT_ID, session);
    fetcher.close();

    assertNull(fetcher.getInitialResponse());
  }
}
