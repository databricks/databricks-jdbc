package com.databricks.jdbc.api.impl.arrow;

import com.databricks.jdbc.api.impl.ComplexDataTypeParser;
import com.databricks.jdbc.api.impl.converters.ArrowToJavaObjectConverter;
import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.ValueVector;

public class ArrowResultChunkIterator {
  private final AbstractArrowResultChunk resultChunk;
  private final boolean[] timeColumns;
  private final Map<Integer, ComplexDataTypeParser[]> complexParsers = new HashMap<>();

  // readers of the current record batch: null until first use, NONE for converter columns
  private ArrowColumnReader[] columnReaders;

  // index of record batch in chunk
  private int recordBatchCursorInChunk;

  // vectors of the current record batch
  private List<ValueVector> recordBatch;

  // total number of rows in record batch under consideration
  private int rowsInRecordBatch;

  // current row index in current record batch
  private int rowCursorInRecordBatch;

  // last row index of the current record batch that is within the chunk's row count, so moving
  // within a batch needs a single comparison
  private int lastReadableRowInRecordBatch;

  // number of rows read before the current record batch
  private long rowsReadBeforeRecordBatch;

  ArrowResultChunkIterator(AbstractArrowResultChunk resultChunk) {
    this.resultChunk = resultChunk;
    List<String> metadata = resultChunk.getArrowMetadata();
    this.timeColumns = new boolean[metadata == null ? 0 : metadata.size()];
    for (int index = 0; index < timeColumns.length; index++) {
      timeColumns[index] = DatabricksTypeUtil.isTimeType(metadata.get(index));
    }
    this.columnReaders = new ArrowColumnReader[timeColumns.length];
    // start before first batch
    this.recordBatchCursorInChunk = -1;
    // initialize to -1
    this.rowsInRecordBatch = -1;
    // start before first row
    this.rowCursorInRecordBatch = -1;
    this.lastReadableRowInRecordBatch = -1;
    this.rowsReadBeforeRecordBatch = 0;
  }

  /**
   * Moves iterator to the next row of the chunk. Returns false if it is at the last row in the
   * chunk. Waits for the next record batch if the chunk is still being parsed.
   */
  boolean nextRow() throws DatabricksSQLException {
    if (rowCursorInRecordBatch < lastReadableRowInRecordBatch) {
      rowCursorInRecordBatch++;
      return true;
    }
    return nextRowInNextRecordBatch();
  }

  private boolean nextRowInNextRecordBatch() throws DatabricksSQLException {
    if (!hasNextRow()) {
      return false;
    }
    // Find the next non-empty record batch before moving, so a failed wait keeps the cursor. The
    // number of rows in a record batch is the number of values in its first column vector.
    int nextRecordBatch = recordBatchCursorInChunk + 1;
    List<ValueVector> vectors = resultChunk.awaitRecordBatch(nextRecordBatch);
    while (vectors != null && vectors.get(0).getValueCount() == 0) {
      vectors = resultChunk.awaitRecordBatch(++nextRecordBatch);
    }
    if (vectors == null) {
      return false; // the stream had fewer rows than the chunk row count
    }
    for (int passed = Math.max(recordBatchCursorInChunk, 0); passed < nextRecordBatch; passed++) {
      resultChunk.closeRecordBatch(passed);
    }
    rowsReadBeforeRecordBatch += rowCursorInRecordBatch + 1;
    // reset rowCursor to 0
    rowCursorInRecordBatch = 0;
    recordBatchCursorInChunk = nextRecordBatch;
    recordBatch = vectors;
    rowsInRecordBatch = vectors.get(0).getValueCount();
    lastReadableRowInRecordBatch =
        (int) Math.min(rowsInRecordBatch, resultChunk.numRows - rowsReadBeforeRecordBatch) - 1;
    Arrays.fill(columnReaders, null);
    return true;
  }

  /** Returns whether the next row in the chunk exists. */
  boolean hasNextRow() {
    if (rowCursorInRecordBatch < lastReadableRowInRecordBatch) return true;
    if (rowsReadBeforeRecordBatch + rowCursorInRecordBatch + 1 >= resultChunk.numRows) {
      return false;
    }
    // If there are more rows in record batch
    return (rowCursorInRecordBatch < rowsInRecordBatch - 1)
        // or there are more record batches to be processed
        || resultChunk.hasRecordBatchAfter(recordBatchCursorInChunk);
  }

  /** Returns object in the current row at the specified columnIndex. */
  Object getColumnObjectAtCurrentRow(
      int columnIndex, ColumnInfoTypeName requiredType, String arrowMetadata, ColumnInfo columnInfo)
      throws DatabricksSQLException {
    return getColumnObjectAtCurrentRow(columnIndex, requiredType, arrowMetadata, columnInfo, true);
  }

  Object getColumnObjectAtCurrentRow(
      int columnIndex,
      ColumnInfoTypeName requiredType,
      String arrowMetadata,
      ColumnInfo columnInfo,
      boolean geoSpatialSupportEnabled)
      throws DatabricksSQLException {
    ValueVector columnVector = recordBatch.get(columnIndex);
    if ((requiredType == null || requiredType == ColumnInfoTypeName.STRING)
        && columnIndex < timeColumns.length
        && timeColumns[columnIndex]) {
      requiredType = ColumnInfoTypeName.TIME;
    }
    return ArrowToJavaObjectConverter.convertWithResolvedType(
        columnVector,
        this.rowCursorInRecordBatch,
        requiredType,
        arrowMetadata,
        columnInfo,
        geoSpatialSupportEnabled,
        requiredType == ColumnInfoTypeName.ARRAY
                || requiredType == ColumnInfoTypeName.MAP
                || requiredType == ColumnInfoTypeName.STRUCT
            ? getComplexParser(columnIndex, geoSpatialSupportEnabled)
            : null);
  }

  /**
   * Returns the reader of the column in the current record batch, or null if the value must be read
   * with {@link #getColumnObjectAtCurrentRow}. The reader is bound on first use in each batch.
   */
  ArrowColumnReader getColumnReader(int columnIndex, ColumnInfo columnInfo) {
    if (columnIndex >= columnReaders.length) {
      columnReaders = Arrays.copyOf(columnReaders, columnIndex + 1);
    }
    ArrowColumnReader reader = columnReaders[columnIndex];
    if (reader == null) {
      reader = bindColumnReader(columnIndex, columnInfo);
      columnReaders[columnIndex] = reader;
    }
    return reader == ArrowColumnReader.NONE ? null : reader;
  }

  private ArrowColumnReader bindColumnReader(int columnIndex, ColumnInfo columnInfo) {
    if (columnIndex < timeColumns.length && timeColumns[columnIndex]) {
      return ArrowColumnReader.NONE; // read as TIME by the converter
    }
    String arrowMetadata = getType(columnIndex);
    if (arrowMetadata == null) {
      arrowMetadata = columnInfo.getTypeText();
    }
    return ArrowColumnReader.forColumn(
        recordBatch.get(columnIndex),
        columnInfo.getTypeName(),
        arrowMetadata,
        columnInfo.getTypeScale());
  }

  /** Returns the index of the current row in the current record batch. */
  int getRowInRecordBatch() {
    return rowCursorInRecordBatch;
  }

  ComplexDataTypeParser getComplexParser(int columnIndex, boolean geoSpatialSupportEnabled) {
    ComplexDataTypeParser[] columnParsers = complexParsers.get(columnIndex);
    if (columnParsers == null) {
      columnParsers = new ComplexDataTypeParser[2];
      complexParsers.put(columnIndex, columnParsers);
    }
    int flagIndex = geoSpatialSupportEnabled ? 1 : 0;
    ComplexDataTypeParser parser = columnParsers[flagIndex];
    if (parser == null) {
      ValueVector vector = recordBatch.get(columnIndex);
      parser =
          ArrowToJavaObjectConverter.parserFor(
              vector, getType(columnIndex), geoSpatialSupportEnabled);
      columnParsers[flagIndex] = parser;
    }
    return parser;
  }

  /**
   * Returns true if the value at columnIndex can be read with {@link
   * #getJavaTimeObjectAtCurrentRow}.
   */
  boolean hasJavaTimeVector(int columnIndex) {
    return ArrowToJavaObjectConverter.isJavaTimeVector(recordBatch.get(columnIndex));
  }

  /**
   * Returns the DATE or TIMESTAMP value in the current row at the specified columnIndex, read
   * straight from the vector. See {@link ArrowToJavaObjectConverter#convertToJavaTime}.
   */
  Object getJavaTimeObjectAtCurrentRow(int columnIndex) throws DatabricksSQLException {
    return ArrowToJavaObjectConverter.convertToJavaTime(
        recordBatch.get(columnIndex), this.rowCursorInRecordBatch);
  }

  String getType(int columnIndex) {
    return this.resultChunk.getArrowMetadata().get(columnIndex);
  }
}
