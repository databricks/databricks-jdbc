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
import com.databricks.jdbc.model.core.ResultManifest;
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
  private final ResultManifest manifest;
  private final StatementId statementId;
  private final IDatabricksSession session;
  // Cleared once handed off so the fetcher does not pin the first page's data.
  private TFetchResultsResp initialResponse;

  private Long nextChunkIndex;
  private long nextRowOffset;
  private long totalRows;
  private volatile boolean closed;

  SeaColumnarBatchFetcher(
      ResultData initialPage,
      ResultManifest manifest,
      StatementId statementId,
      IDatabricksSession session)
      throws DatabricksSQLException {
    this.manifest = manifest;
    this.statementId = statementId;
    this.session = session;
    // Proto3 JSON may omit the whole result object for an empty first page. With an unknown row
    // count, only treat it as empty when the manifest does not report any chunks either.
    Long totalRowCount = manifest.getTotalRowCount();
    Long totalChunkCount = manifest.getTotalChunkCount();
    boolean manifestReportsNoRows =
        (totalRowCount != null && totalRowCount == 0L)
            || (totalRowCount == null && (totalChunkCount == null || totalChunkCount == 0L));
    if (initialPage == null && manifestReportsNoRows) {
      initialPage = new ResultData();
    }
    this.initialResponse = adaptPage(initialPage, 0, 0);
  }

  /** Returns the adapted first page once; later calls return {@code null}. */
  TFetchResultsResp getInitialResponse() {
    TFetchResultsResp response = initialResponse;
    initialResponse = null;
    return response;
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
    initialResponse = null;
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
    boolean hasUnexpectedPayload =
        page.getAttachment() != null
            || page.getArrowBatches() != null
            || page.getDataArray() != null
            || page.getExternalLinks() != null;
    if (hasUnexpectedPayload) {
      throw invalid("Unexpected non-columnar payload in SEA result page " + expectedChunkIndex);
    }
    if (columnarData == null && page.getRowCount() != null && page.getRowCount() != 0) {
      throw invalid("Missing columnar_data in SEA result page " + expectedChunkIndex);
    }
    if (columnarData == null) {
      columnarData = new ColumnarData();
    }
    if (page.getChunkIndex() != null && page.getChunkIndex() != expectedChunkIndex) {
      throw invalid(
          String.format(
              "SEA columnar page chunk_index %d does not match requested chunk %d",
              page.getChunkIndex(), expectedChunkIndex));
    }
    if (page.getRowOffset() != null && page.getRowOffset() != expectedRowOffset) {
      throw invalid(
          String.format(
              "SEA columnar page row_offset %d does not match requested row offset %d",
              page.getRowOffset(), expectedRowOffset));
    }
    if (page.getNextChunkIndex() != null && page.getNextChunkIndex() <= expectedChunkIndex) {
      throw invalid(
          String.format(
              "SEA columnar page %d returned non-increasing next_chunk_index %d",
              expectedChunkIndex, page.getNextChunkIndex()));
    }

    TRowSet rowSet = toThriftRowSet(columnarData);
    ColumnarRowView rowView = new ColumnarRowView(rowSet);
    validateSchema(rowView, columnarData, page);
    long rowCount = rowView.getRowCount();
    if (page.getRowCount() != null && page.getRowCount() != rowCount) {
      throw invalid(
          String.format(
              "SEA columnar page row_count %d does not match decoded row count %d",
              page.getRowCount(), rowCount));
    }

    try {
      totalRows = Math.addExact(totalRows, rowCount);
      nextRowOffset = Math.addExact(expectedRowOffset, rowCount);
    } catch (ArithmeticException e) {
      throw invalid("SEA columnar row count overflowed");
    }
    nextChunkIndex = page.getNextChunkIndex();
    if (nextChunkIndex == null
        && manifest.getTotalRowCount() != null
        && manifest.getTotalRowCount() != totalRows) {
      throw invalid(
          String.format(
              "SEA columnar row count %d does not match manifest total_row_count %d",
              totalRows, manifest.getTotalRowCount()));
    }
    return new TFetchResultsResp().setResults(rowSet).setHasMoreRows(nextChunkIndex != null);
  }

  private void validateSchema(ColumnarRowView rowView, ColumnarData columnarData, ResultData page)
      throws DatabricksSQLException {
    boolean emptyPage =
        (columnarData.getColumns() == null || columnarData.getColumns().isEmpty())
            && (page.getRowCount() == null || page.getRowCount() == 0L);
    if (manifest.getSchema() != null
        && manifest.getSchema().getColumnCount() != null
        && !emptyPage
        && manifest.getSchema().getColumnCount() != rowView.getColumnCount()) {
      throw invalid("Columnar result does not match manifest schema");
    }
  }

  private static TRowSet toThriftRowSet(ColumnarData columnarData) throws DatabricksSQLException {
    List<ColumnVector> vectors =
        columnarData.getColumns() == null ? Collections.emptyList() : columnarData.getColumns();
    List<TColumn> columns = new ArrayList<>(vectors.size());
    Integer rowCount = null;
    for (ColumnVector vector : vectors) {
      int vectorSize = columnSize(vector);
      if (rowCount != null && rowCount != vectorSize) {
        throw invalid("Columnar result has inconsistent vector lengths");
      }
      rowCount = vectorSize;
      columns.add(toThriftColumn(vector));
    }
    return new TRowSet().setColumns(columns);
  }

  private static int columnSize(ColumnVector vector) throws DatabricksSQLException {
    if (vector == null) {
      throw invalid("Unsupported columnar values arm");
    }
    if (vector.getBoolValues() != null) {
      return valuesOrEmpty(vector.getBoolValues()).size();
    }
    if (vector.getByteValues() != null) {
      return valuesOrEmpty(vector.getByteValues()).size();
    }
    if (vector.getI16Values() != null) {
      return valuesOrEmpty(vector.getI16Values()).size();
    }
    if (vector.getI32Values() != null) {
      return valuesOrEmpty(vector.getI32Values()).size();
    }
    if (vector.getI64Values() != null) {
      return valuesOrEmpty(vector.getI64Values()).size();
    }
    if (vector.getDoubleValues() != null) {
      return valuesOrEmpty(vector.getDoubleValues()).size();
    }
    if (vector.getStringValues() != null) {
      return valuesOrEmpty(vector.getStringValues()).size();
    }
    if (vector.getBinaryValues() != null) {
      return valuesOrEmpty(vector.getBinaryValues()).size();
    }
    throw invalid("Unsupported columnar values arm");
  }

  private static <T> List<T> valuesOrEmpty(ColumnVector.Values<T> values) {
    return values.getValues() == null ? Collections.emptyList() : values.getValues();
  }

  private static TColumn toThriftColumn(ColumnVector vector) throws DatabricksSQLException {
    byte[] nulls = vector.getNullMask();
    if (vector.getBoolValues() != null) {
      TBoolColumn column = new TBoolColumn().setValues(valuesOrEmpty(vector.getBoolValues()));
      setNulls(column, nulls);
      return TColumn.boolVal(column);
    }
    if (vector.getByteValues() != null) {
      List<Integer> sourceValues = valuesOrEmpty(vector.getByteValues());
      List<Byte> values = new ArrayList<>(sourceValues.size());
      for (Integer value : sourceValues) {
        // Null entries occupy masked-null slots; the null mask carries nullness.
        values.add(value == null ? (byte) 0 : value.byteValue());
      }
      TByteColumn column = new TByteColumn().setValues(values);
      setNulls(column, nulls);
      return TColumn.byteVal(column);
    }
    if (vector.getI16Values() != null) {
      List<Short> sourceValues = valuesOrEmpty(vector.getI16Values());
      List<Short> values = new ArrayList<>(sourceValues.size());
      for (Short value : sourceValues) {
        values.add(value);
      }
      TI16Column column = new TI16Column().setValues(values);
      setNulls(column, nulls);
      return TColumn.i16Val(column);
    }
    if (vector.getI32Values() != null) {
      TI32Column column = new TI32Column().setValues(valuesOrEmpty(vector.getI32Values()));
      setNulls(column, nulls);
      return TColumn.i32Val(column);
    }
    if (vector.getI64Values() != null) {
      TI64Column column = new TI64Column().setValues(valuesOrEmpty(vector.getI64Values()));
      setNulls(column, nulls);
      return TColumn.i64Val(column);
    }
    if (vector.getDoubleValues() != null) {
      TDoubleColumn column = new TDoubleColumn().setValues(valuesOrEmpty(vector.getDoubleValues()));
      setNulls(column, nulls);
      return TColumn.doubleVal(column);
    }
    if (vector.getStringValues() != null) {
      TStringColumn column = new TStringColumn().setValues(valuesOrEmpty(vector.getStringValues()));
      setNulls(column, nulls);
      return TColumn.stringVal(column);
    }
    if (vector.getBinaryValues() != null) {
      List<byte[]> sourceValues = valuesOrEmpty(vector.getBinaryValues());
      List<ByteBuffer> values = new ArrayList<>(sourceValues.size());
      for (byte[] value : sourceValues) {
        values.add(ByteBuffer.wrap(value == null ? new byte[0] : value));
      }
      TBinaryColumn column = new TBinaryColumn().setValues(values);
      setNulls(column, nulls);
      return TColumn.binaryVal(column);
    }
    throw invalid("Unsupported columnar values arm");
  }

  private static void setNulls(TBoolColumn column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static void setNulls(TByteColumn column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static void setNulls(TI16Column column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static void setNulls(TI32Column column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static void setNulls(TI64Column column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static void setNulls(TDoubleColumn column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static void setNulls(TStringColumn column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static void setNulls(TBinaryColumn column, byte[] nulls) {
    if (nulls != null) column.setNulls(nulls);
  }

  private static DatabricksSQLException invalid(String message) {
    return new DatabricksSQLException(
        message,
        DatabricksDriverErrorCode.INVALID_STATE.name(),
        DatabricksDriverErrorCode.INVALID_STATE);
  }
}
