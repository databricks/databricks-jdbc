package com.databricks.jdbc.api.impl;

import com.databricks.jdbc.api.impl.arrow.ArrowResult;
import com.databricks.jdbc.api.impl.arrow.LazyThriftInlineArrowResult;
import com.databricks.jdbc.api.impl.arrow.StreamingInlineArrowResult;
import com.databricks.jdbc.api.impl.thrift.StreamingColumnarResult;
import com.databricks.jdbc.api.impl.volume.VolumeOperationResult;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.util.DatabricksThriftUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.*;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TSparkRowSetType;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.TelemetryHelper;
import java.sql.SQLException;
import java.util.List;

class ExecutionResultFactory {
  private static final JdbcLogger LOGGER =
      JdbcLoggerFactory.getLogger(ExecutionResultFactory.class);

  static IExecutionResult getResultSet(
      ResultData data,
      ResultManifest manifest,
      StatementId statementId,
      IDatabricksSession session,
      IDatabricksStatementInternal statement)
      throws SQLException {
    IExecutionResult resultHandler = getResultHandler(data, manifest, statementId, session);
    if (manifest.getIsVolumeOperation() != null && manifest.getIsVolumeOperation()) {
      return new VolumeOperationResult(
          manifest.getTotalRowCount(),
          manifest.getSchema().getColumnCount(),
          session,
          resultHandler,
          statement);
    } else {
      return resultHandler;
    }
  }

  private static IExecutionResult getResultHandler(
      ResultData data, ResultManifest manifest, StatementId statementId, IDatabricksSession session)
      throws DatabricksSQLException {
    if (manifest.getFormat() == null) {
      throw new DatabricksParsingException(
          "Empty response format", DatabricksDriverErrorCode.INVALID_STATE);
    }
    if (manifest.getFormat() == Format.ARROW_BATCH) {
      ResultSchema schema = manifest.getSchema();
      // Proto3 JSON omits a zero column_count, so a zero-column result may arrive as "schema: {}".
      if (schema != null
          && schema.getColumnCount() == null
          && (schema.getColumns() == null || schema.getColumns().isEmpty())) {
        schema.setColumnCount(0L);
      }
      if (schema == null
          || schema.getColumnCount() == null
          || (schema.getColumnCount() > 0 && schema.getColumns() == null)) {
        throw new DatabricksParsingException(
            "ARROW_BATCH response is missing its schema",
            DatabricksDriverErrorCode.INLINE_CHUNK_PARSING_ERROR);
      }
    }
    IExecutionResult resultHandler;
    if (data != null
        && data.getColumnarData() != null
        && (manifest.getFormat() == Format.ARROW_STREAM
            || manifest.getFormat() == Format.COLUMN_BASED_SET)) {
      resultHandler = new ColumnarDataResult(manifest, data, statementId, session);
    } else {
      switch (manifest.getFormat()) {
        case ARROW_BATCH:
        case ARROW_STREAM:
          resultHandler = new ArrowResult(manifest, data, statementId, session);
          break;
        case COLUMN_BASED_SET:
          resultHandler = new ColumnarDataResult(manifest, data, statementId, session);
          break;
        case JSON_ARRAY:
          // This is used for metadata and update commands
          resultHandler = new InlineJsonResult(manifest, data, statementId, session);
          break;
        default:
          String errorMessage = String.format("Invalid response format %s", manifest.getFormat());
          LOGGER.error(errorMessage);
          throw new DatabricksParsingException(
              errorMessage, DatabricksDriverErrorCode.INVALID_STATE);
      }
    }
    Format selectedFormat =
        resultHandler instanceof ColumnarDataResult
            ? Format.COLUMN_BASED_SET
            : getTelemetryFormat(manifest, data);
    TelemetryHelper.setResultFormat(session.getConnectionContext(), statementId, selectedFormat);
    LOGGER.info("Processing result of format {} from SQL Execution API", selectedFormat);
    return resultHandler;
  }

  /**
   * ARROW_BATCH responses may carry external links instead of inline batches (e.g. APC with
   * INLINE_OR_EXTERNAL_LINKS); report those as external-link results in telemetry.
   */
  static Format getTelemetryFormat(ResultManifest manifest, ResultData data) {
    if (manifest.getFormat() == Format.ARROW_BATCH
        && data != null
        && data.getExternalLinks() != null
        && !data.getExternalLinks().isEmpty()) {
      return Format.ARROW_STREAM;
    }
    return manifest.getFormat();
  }

  static IExecutionResult getResultSet(
      TFetchResultsResp resultsResp,
      IDatabricksSession session,
      IDatabricksStatementInternal statement)
      throws SQLException {
    IExecutionResult resultHandler = getResultHandler(resultsResp, statement, session);
    if (resultsResp.getResultSetMetadata().isSetIsStagingOperation()
        && resultsResp.getResultSetMetadata().isIsStagingOperation()) {
      return new VolumeOperationResult(
          DatabricksThriftUtil.getRowCount(resultsResp.getResults()),
          resultsResp.getResultSetMetadata().getSchema().getColumnsSize(),
          session,
          resultHandler,
          statement);
    } else {
      return resultHandler;
    }
  }

  private static IExecutionResult getResultHandler(
      TFetchResultsResp resultsResp,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session)
      throws SQLException {
    TSparkRowSetType resultFormat = resultsResp.getResultSetMetadata().getResultFormat();
    TelemetryHelper.setResultFormat(session.getConnectionContext(), parentStatement, resultFormat);
    LOGGER.info("Processing result of format {} from Thrift server", resultFormat);
    switch (resultFormat) {
      case COLUMN_BASED_SET:
        return createThriftColumnarResult(resultsResp, parentStatement, session);
      case ARROW_BASED_SET:
        return createInlineArrowResult(resultsResp, parentStatement, session);
      case URL_BASED_SET:
        return new ArrowResult(resultsResp, parentStatement, session);
      case ROW_BASED_SET:
        throw new DatabricksSQLFeatureNotSupportedException(
            "Invalid state - row based set cannot be received");
      default:
        throw new DatabricksSQLFeatureNotImplementedException(
            "Invalid thrift response format " + resultFormat);
    }
  }

  /**
   * Creates the appropriate result handler for Thrift columnar results. Uses
   * StreamingColumnarResult by default for improved throughput, otherwise falls back to
   * LazyThriftResult if disabled.
   */
  private static IExecutionResult createThriftColumnarResult(
      TFetchResultsResp resultsResp,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session)
      throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext = session.getConnectionContext();

    // Streaming is enabled by default (ENABLE_INLINE_STREAMING defaults to "1")
    if (connectionContext.isInlineStreamingEnabled()) {
      LOGGER.info("Using StreamingColumnarResult for improved throughput (default)");
      return new StreamingColumnarResult(resultsResp, parentStatement, session);
    } else {
      LOGGER.info("Using LazyThriftResult (streaming explicitly disabled)");
      return new LazyThriftResult(resultsResp, parentStatement, session);
    }
  }

  /**
   * Creates the appropriate result handler for inline Arrow results. Uses
   * StreamingInlineArrowResult by default for improved throughput, otherwise falls back to
   * LazyThriftInlineArrowResult.
   */
  private static IExecutionResult createInlineArrowResult(
      TFetchResultsResp resultsResp,
      IDatabricksStatementInternal parentStatement,
      IDatabricksSession session)
      throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext = session.getConnectionContext();

    // Streaming is enabled by default (ENABLE_INLINE_STREAMING defaults to "1")
    if (connectionContext.isInlineStreamingEnabled()) {
      LOGGER.info("Using StreamingInlineArrowResult for improved throughput (default)");
      return new StreamingInlineArrowResult(resultsResp, parentStatement, session);
    } else {
      LOGGER.info("Using LazyThriftInlineArrowResult (streaming explicitly disabled)");
      return new LazyThriftInlineArrowResult(resultsResp, parentStatement, session);
    }
  }

  static IExecutionResult getResultSet(Object[][] rows) {
    return new InlineJsonResult(rows);
  }

  static IExecutionResult getResultSet(List<List<Object>> rows) {
    return new InlineJsonResult(rows);
  }

  static IExecutionResult getResultSet(List<List<Object>> rows, List<List<Object>> temporalRows) {
    return new InlineJsonResult(rows, temporalRows);
  }
}
