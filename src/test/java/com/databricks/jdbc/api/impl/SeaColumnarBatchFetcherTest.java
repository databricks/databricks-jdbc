package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verifyNoInteractions;

import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.core.ColumnVector;
import com.databricks.jdbc.model.core.ColumnarData;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.sql.SQLException;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class SeaColumnarBatchFetcherTest {
  private static final StatementId STATEMENT_ID = new StatementId("statementId");

  @Mock IDatabricksSession session;

  private SeaColumnarBatchFetcher newFetcher() {
    return new SeaColumnarBatchFetcher(STATEMENT_ID, session);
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

  private DatabricksSQLException firstPageFailure(ResultData data) {
    return assertThrows(DatabricksSQLException.class, () -> newFetcher().adaptFirstPage(data));
  }

  @Test
  void acceptsMissingColumnarDataForEmptyPage() throws Exception {
    assertTrue(newFetcher().adaptFirstPage(new ResultData()).getResults().getColumns().isEmpty());
  }

  @Test
  void treatsMissingFirstPageAsEmpty() throws Exception {
    TFetchResultsResp response = newFetcher().adaptFirstPage(null);

    assertTrue(response.getResults().getColumns().isEmpty());
    assertFalse(response.isHasMoreRows());
  }

  @Test
  void rejectsMissingColumnarDataForNonEmptyPage() {
    assertInvalidState(firstPageFailure(new ResultData().setRowCount(1L)), "Missing columnar_data");
  }

  @Test
  void rejectsVectorWithUnknownValueType() {
    assertInvalidState(firstPageFailure(page(new ColumnVector())), "Unsupported column value type");
  }

  @Test
  void rejectsColumnsWithUnequalLengths() {
    assertInvalidState(
        firstPageFailure(page(strings("a", "b"), strings("c"))), "Column 1 has 1 values");
  }

  @Test
  void rejectsRowCountMismatch() {
    assertInvalidState(
        firstPageFailure(page(strings("a", "b")).setRowCount(3L)), "declares row_count 3");
  }

  @Test
  void rejectsRowsWithoutColumns() {
    assertInvalidState(firstPageFailure(page().setRowCount(1L)), "declares row_count 1");
  }

  @Test
  void acceptsMatchingRowCount() throws Exception {
    assertEquals(
        2,
        newFetcher()
            .adaptFirstPage(page(strings("a", "b"), strings("c", "d")).setRowCount(2L))
            .getResults()
            .getColumns()
            .size());
  }

  @Test
  void fetchNextBatchFailsAfterLastPage() throws Exception {
    SeaColumnarBatchFetcher fetcher = newFetcher();
    assertFalse(fetcher.adaptFirstPage(page(strings("a"))).isHasMoreRows());

    assertInvalidState(
        assertThrows(DatabricksSQLException.class, fetcher::fetchNextBatch),
        "no continuation page");
    verifyNoInteractions(session);
  }

  @Test
  void fetchNextBatchFailsAfterClose() throws Exception {
    SeaColumnarBatchFetcher fetcher = newFetcher();
    fetcher.adaptFirstPage(page(strings("a")).setNextChunkIndex(1L));
    fetcher.close();

    assertTrue(fetcher.isClosed());
    assertInvalidState(
        assertThrows(DatabricksSQLException.class, fetcher::fetchNextBatch), "is closed");
    verifyNoInteractions(session);
  }
}
