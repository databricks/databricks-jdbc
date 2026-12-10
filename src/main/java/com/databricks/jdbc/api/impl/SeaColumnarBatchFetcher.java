package com.databricks.jdbc.api.impl;

import com.databricks.jdbc.api.impl.thrift.ThriftBatchFetcher;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.client.thrift.generated.TBinaryColumn;
import com.databricks.jdbc.model.client.thrift.generated.TBoolColumn;
import com.databricks.jdbc.model.client.thrift.generated.TByteColumn;
import com.databricks.jdbc.model.client.thrift.generated.TColumn;
import com.databricks.jdbc.model.client.thrift.generated.TDoubleColumn;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TI16Column;
import com.databricks.jdbc.model.client.thrift.generated.TI32Column;
import com.databricks.jdbc.model.client.thrift.generated.TI64Column;
import com.databricks.jdbc.model.client.thrift.generated.TRowSet;
import com.databricks.jdbc.model.client.thrift.generated.TStringColumn;
import com.databricks.jdbc.model.core.ColumnVector;
import com.databricks.jdbc.model.core.ColumnarData;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Adapts paged SEA columnar results to the existing Thrift columnar streaming pipeline.
 *
 * <p>Only the API continuation is SEA-specific. Once fetched, every page is represented as the same
 * {@link TFetchResultsResp} consumed by Thrift columnar results.
 */
final class SeaColumnarBatchFetcher implements ThriftBatchFetcher {
  private final StatementId statementId;
  private final IDatabricksSession session;

  private Long nextChunkIndex;
  private long nextRowOffset;
  private volatile boolean closed;

  SeaColumnarBatchFetcher(StatementId statementId, IDatabricksSession session) {
    this.statementId = statementId;
    this.session = session;
  }

  /**
   * Converts the first page. Proto3 JSON may omit the whole result object for an empty first page,
   * so a missing page is an empty result.
   */
  TFetchResultsResp adaptFirstPage(ResultData page) throws DatabricksSQLException {
    return adaptPage(page == null ? new ResultData() : page, 0, 0);
  }

  @Override
  public TFetchResultsResp fetchNextBatch() throws SQLException {
    if (closed) {
      throw invalid("SEA columnar batch fetcher is closed");
    }
    if (nextChunkIndex == null) {
      throw invalid("SEA columnar result has no continuation page");
    }
    long chunkIndex = nextChunkIndex;
    return adaptPage(
        session.getDatabricksClient().getResultChunksData(statementId, chunkIndex, nextRowOffset),
        chunkIndex,
        nextRowOffset);
  }

  @Override
  public void close() {
    closed = true;
  }

  @Override
  public boolean isClosed() {
    return closed;
  }

  private TFetchResultsResp adaptPage(
      ResultData page, long expectedChunkIndex, long expectedRowOffset)
      throws DatabricksSQLException {
    if (page == null) {
      throw invalid("Missing SEA result page " + expectedChunkIndex);
    }
    ColumnarData columnarData = page.getColumnarData();
    if (columnarData == null && page.getRowCount() != null && page.getRowCount() != 0) {
      throw invalid("Missing columnar_data in SEA result page " + expectedChunkIndex);
    }
    if (columnarData == null) {
      columnarData = new ColumnarData();
    }

    TRowSet rowSet = toThriftRowSet(columnarData);
    nextRowOffset =
        expectedRowOffset + validateRowCount(rowSet, page.getRowCount(), expectedChunkIndex);
    nextChunkIndex = page.getNextChunkIndex();
    return new TFetchResultsResp().setResults(rowSet).setHasMoreRows(nextChunkIndex != null);
  }

  /**
   * Returns the page row count after checking that every column vector has the same length and that
   * the length matches the declared row_count, if present.
   */
  private static int validateRowCount(TRowSet rowSet, Long declaredRowCount, long chunkIndex)
      throws DatabricksSQLException {
    List<TColumn> columns = rowSet.getColumns();
    int rowCount = 0;
    for (int i = 0; i < columns.size(); i++) {
      int size = ColumnarRowView.getColumnSize(columns.get(i));
      if (i == 0) {
        rowCount = size;
      } else if (size != rowCount) {
        throw invalid(
            String.format(
                "Column %d has %d values but column 0 has %d in SEA result page %d",
                i, size, rowCount, chunkIndex));
      }
    }
    if (declaredRowCount != null && declaredRowCount != rowCount) {
      throw invalid(
          String.format(
              "SEA result page %d declares row_count %d but columnar_data has %d rows",
              chunkIndex, declaredRowCount, rowCount));
    }
    return rowCount;
  }

  private static TRowSet toThriftRowSet(ColumnarData columnarData) throws DatabricksSQLException {
    List<ColumnVector> vectors =
        columnarData.getColumns() == null ? Collections.emptyList() : columnarData.getColumns();
    List<TColumn> columns = new ArrayList<>(vectors.size());
    for (ColumnVector vector : vectors) {
      columns.add(toThriftColumn(vector));
    }
    return new TRowSet().setColumns(columns);
  }

  private static <T> List<T> valuesOrEmpty(ColumnVector.Values<T> values) {
    return values.getValues() == null ? Collections.emptyList() : values.getValues();
  }

  private static TColumn toThriftColumn(ColumnVector vector) throws DatabricksSQLException {
    if (vector == null) {
      throw invalid("Unsupported column value type");
    }
    byte[] nulls = vector.getNullMask();
    if (vector.getBoolValues() != null) {
      return TColumn.boolVal(
          new TBoolColumn().setValues(valuesOrEmpty(vector.getBoolValues())).setNulls(nulls));
    }
    if (vector.getByteValues() != null) {
      List<Integer> sourceValues = valuesOrEmpty(vector.getByteValues());
      List<Byte> values = new ArrayList<>(sourceValues.size());
      for (Integer value : sourceValues) {
        values.add(value.byteValue());
      }
      return TColumn.byteVal(new TByteColumn().setValues(values).setNulls(nulls));
    }
    if (vector.getI16Values() != null) {
      return TColumn.i16Val(
          new TI16Column().setValues(valuesOrEmpty(vector.getI16Values())).setNulls(nulls));
    }
    if (vector.getI32Values() != null) {
      return TColumn.i32Val(
          new TI32Column().setValues(valuesOrEmpty(vector.getI32Values())).setNulls(nulls));
    }
    if (vector.getI64Values() != null) {
      return TColumn.i64Val(
          new TI64Column().setValues(valuesOrEmpty(vector.getI64Values())).setNulls(nulls));
    }
    if (vector.getDoubleValues() != null) {
      return TColumn.doubleVal(
          new TDoubleColumn().setValues(valuesOrEmpty(vector.getDoubleValues())).setNulls(nulls));
    }
    if (vector.getStringValues() != null) {
      return TColumn.stringVal(
          new TStringColumn().setValues(valuesOrEmpty(vector.getStringValues())).setNulls(nulls));
    }
    if (vector.getBinaryValues() != null) {
      List<byte[]> sourceValues = valuesOrEmpty(vector.getBinaryValues());
      List<ByteBuffer> values = new ArrayList<>(sourceValues.size());
      for (byte[] value : sourceValues) {
        values.add(ByteBuffer.wrap(value));
      }
      return TColumn.binaryVal(new TBinaryColumn().setValues(values).setNulls(nulls));
    }
    throw invalid("Unsupported column value type");
  }

  private static DatabricksSQLException invalid(String message) {
    return new DatabricksSQLException(
        message,
        DatabricksDriverErrorCode.INVALID_STATE.name(),
        DatabricksDriverErrorCode.INVALID_STATE);
  }
}
