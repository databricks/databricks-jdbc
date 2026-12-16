package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.common.DatabricksJdbcConstants.OPERATION_CANCELLED_SQLSTATE;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.DatabricksClientType;
import com.databricks.jdbc.dbclient.IDatabricksClient;
import com.databricks.jdbc.dbclient.IDatabricksHttpClient;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksTimeoutException;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TRowSet;
import com.databricks.jdbc.model.client.thrift.generated.TSparkArrowResultLink;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class RemoteChunkProviderTest {

  private static final StatementId STATEMENT_ID = new StatementId("statement_id");
  @Mock private IDatabricksSession mockSession;
  @Mock private IDatabricksStatementInternal mockParentStatement;
  @Mock private IDatabricksClient mockClient;

  @Test
  public void testInitEmptyChunkDownloader() {
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()));
    ResultData resultData = new ResultData().setExternalLinks(new ArrayList<>());
    when(mockSession.getConnectionContext()).thenReturn(mock(IDatabricksConnectionContext.class));
    when(mockSession.getConnectionContext().getClientType()).thenReturn(DatabricksClientType.SEA);
    assertDoesNotThrow(
        () ->
            new RemoteChunkProvider(
                STATEMENT_ID, resultManifest, resultData, mockSession, null, 4));
  }

  @Test
  public void constructWithNullResultLinksSurfacesCancelledOperation() throws SQLException {
    when(mockSession.getDatabricksClient()).thenReturn(mockClient);
    doThrow(cancelledException()).when(mockClient).checkOperationStatusForErrors(STATEMENT_ID);
    DatabricksSQLException thrown =
        assertThrows(DatabricksSQLException.class, () -> buildProvider(resp(new TRowSet(), false)));
    assertEquals(OPERATION_CANCELLED_SQLSTATE, thrown.getSQLState());
  }

  @Test
  public void constructWithNullResultLinksSurfacesTimedOutOperation() throws SQLException {
    when(mockSession.getDatabricksClient()).thenReturn(mockClient);
    doThrow(
            new DatabricksTimeoutException(
                "Statement execution timed-out",
                null,
                DatabricksDriverErrorCode.OPERATION_TIMEOUT_ERROR))
        .when(mockClient)
        .checkOperationStatusForErrors(STATEMENT_ID);
    assertThrows(DatabricksTimeoutException.class, () -> buildProvider(resp(new TRowSet(), false)));
  }

  @Test
  public void constructWithNullResultLinksToleratesFinishedOperation() throws SQLException {
    when(mockSession.getDatabricksClient()).thenReturn(mockClient);
    RemoteChunkProvider provider = buildProvider(resp(new TRowSet(), false));
    assertEquals(0L, provider.getChunkCount());
    assertEquals(0L, provider.getRowCount());
  }

  @Test
  public void constructWithEmptyResultLinksSurfacesCancelledOperation() throws SQLException {
    when(mockSession.getDatabricksClient()).thenReturn(mockClient);
    doThrow(cancelledException()).when(mockClient).checkOperationStatusForErrors(STATEMENT_ID);
    TRowSet rowSet = new TRowSet().setResultLinks(new ArrayList<>());
    DatabricksSQLException thrown =
        assertThrows(DatabricksSQLException.class, () -> buildProvider(resp(rowSet, false)));
    assertEquals(OPERATION_CANCELLED_SQLSTATE, thrown.getSQLState());
  }

  @Test
  public void constructWithEmptyResultLinksToleratesFinishedOperation() throws SQLException {
    when(mockSession.getDatabricksClient()).thenReturn(mockClient);
    TRowSet rowSet = new TRowSet().setResultLinks(new ArrayList<>());
    RemoteChunkProvider provider = buildProvider(resp(rowSet, false));
    assertEquals(0L, provider.getChunkCount());
    assertEquals(0L, provider.getRowCount());
  }

  @Test
  public void constructWithLinklessContinuationSurfacesCancelledOperation() throws SQLException {
    TSparkArrowResultLink link = new TSparkArrowResultLink().setStartRowOffset(0L).setRowCount(10L);
    when(mockSession.getDatabricksClient()).thenReturn(mockClient);
    when(mockClient.getMoreResults(mockParentStatement)).thenReturn(resp(new TRowSet(), false));
    doThrow(cancelledException()).when(mockClient).checkOperationStatusForErrors(STATEMENT_ID);
    assertThrows(
        DatabricksSQLException.class,
        () ->
            buildProvider(
                resp(new TRowSet().setResultLinks(Collections.singletonList(link)), true)));
  }

  @Test
  public void constructWithPresentResultLinksPopulatesWithoutStatusCheck() throws SQLException {
    TSparkArrowResultLink link = new TSparkArrowResultLink().setStartRowOffset(0L).setRowCount(10L);
    RemoteChunkProvider provider =
        buildProvider(resp(new TRowSet().setResultLinks(Collections.singletonList(link)), false));
    assertEquals(1L, provider.getChunkCount());
    assertEquals(10L, provider.getRowCount());
    assertNotNull(provider.getChunkByIndex(0L));
    verify(mockClient, never()).checkOperationStatusForErrors(any());
  }

  /** Builds a provider from a fetch response through the Thrift chunk-map initialization. */
  private RemoteChunkProvider buildProvider(TFetchResultsResp resultsResp) throws SQLException {
    when(mockSession.getConnectionContext()).thenReturn(mock(IDatabricksConnectionContext.class));
    when(mockSession.getConnectionContext().getChunkReadyTimeoutSeconds()).thenReturn(30);
    when(mockParentStatement.getStatementId()).thenReturn(STATEMENT_ID);
    return new RemoteChunkProvider(
        mockParentStatement, resultsResp, mockSession, mock(IDatabricksHttpClient.class), 1, null);
  }

  private static TFetchResultsResp resp(TRowSet rowSet, boolean hasMoreRows) {
    return new TFetchResultsResp().setResults(rowSet).setHasMoreRows(hasMoreRows);
  }

  private static DatabricksSQLException cancelledException() {
    return new DatabricksSQLException(
        "Statement [" + STATEMENT_ID.toSQLExecStatementId() + "] was cancelled",
        OPERATION_CANCELLED_SQLSTATE,
        DatabricksDriverErrorCode.EXECUTE_STATEMENT_CANCELLED,
        true);
  }
}
