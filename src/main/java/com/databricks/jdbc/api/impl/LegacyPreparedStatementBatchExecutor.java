package com.databricks.jdbc.api.impl;

import com.databricks.jdbc.common.DatabricksJdbcConstants;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.util.InsertStatementParser;
import com.databricks.jdbc.common.util.SQLInterpolator;
import com.databricks.jdbc.exception.DatabricksBatchUpdateException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Executes prepared-statement batches using the legacy client-side strategies.
 *
 * <p>This class intentionally preserves the existing behavior: eligible INSERT statements may be
 * rewritten into chunked multi-row INSERTs, while all other statements execute one parameter set at
 * a time.
 */
class LegacyPreparedStatementBatchExecutor {

  private static final JdbcLogger LOGGER =
      JdbcLoggerFactory.getLogger(LegacyPreparedStatementBatchExecutor.class);

  private final String sql;
  private final DatabricksConnection connection;
  private final boolean interpolateParameters;
  private final PreparedStatementBatchExecutor.StatementExecutor statementExecutor;

  LegacyPreparedStatementBatchExecutor(
      String sql,
      DatabricksConnection connection,
      boolean interpolateParameters,
      PreparedStatementBatchExecutor.StatementExecutor statementExecutor) {
    this.sql = sql;
    this.connection = connection;
    this.interpolateParameters = interpolateParameters;
    this.statementExecutor = statementExecutor;
  }

  long[] executeBatch(List<BatchParameterSet> batchParameterSets)
      throws DatabricksBatchUpdateException {
    if (batchParameterSets.isEmpty()) {
      return new long[0];
    }

    // Try to optimize INSERT statements with multi-row batching
    if (canUseBatchedInsert()) {
      return executeBatchedInsert(batchParameterSets);
    } else {
      // Fall back to individual execution for non-INSERT or incompatible statements
      return executeIndividualStatements(batchParameterSets);
    }
  }

  private boolean canUseBatchedInsert() {
    // Check if batched inserts are enabled via connection property
    if (!connection.getConnectionContext().isBatchedInsertsEnabled()) {
      return false;
    }

    // Use strict exception-based parsing for better error handling
    try {
      InsertStatementParser.parseInsertStrict(sql);
      return true;
    } catch (Exception e) {
      // Not a valid INSERT statement suitable for batching
      LOGGER.warn(
          "EnableBatchedInserts is enabled but the INSERT statement could not be parsed for"
              + " batching, falling back to individual execution: {}",
          e.getMessage());
      return false;
    }
  }

  private long[] executeBatchedInsert(List<BatchParameterSet> batchParameterSets)
      throws DatabricksBatchUpdateException {
    LOGGER.debug("Executing batched INSERT with {} rows", batchParameterSets.size());

    try {
      InsertStatementParser.InsertInfo insertInfo = InsertStatementParser.parseInsertStrict(sql);

      // Calculate how many rows we can fit in one chunk
      int parametersPerRow = insertInfo.getColumnCount();
      int maxRowsPerChunk;
      boolean interpolate = shouldInterpolateParameters();

      if (interpolate) {
        // When parameter interpolation is enabled (supportManyParameters=1), there is no
        // parameter limit since values are interpolated directly into the SQL string.
        // Try to execute all rows in a single batch, only limited by configured BatchInsertSize
        // which users can set based on their data to avoid exceeding the 16MB statement limit.
        int configuredBatchSize = connection.getConnectionContext().getBatchInsertSize();
        if (configuredBatchSize < 1) {
          throw new DatabricksSQLException(
              "BatchInsertSize must be at least 1, got: " + configuredBatchSize,
              DatabricksDriverErrorCode.INVALID_STATE);
        }
        maxRowsPerChunk = Math.min(configuredBatchSize, batchParameterSets.size());
      } else {
        // When using parameterized queries, respect the 256 parameter limit from Databricks
        // backend
        int maxRowsByParameterLimit =
            DatabricksJdbcConstants.MAX_QUERY_PARAMETERS / parametersPerRow;

        // Ensure we have at least 1 row per chunk
        if (maxRowsByParameterLimit < 1) {
          maxRowsPerChunk = 1;
        } else {
          maxRowsPerChunk = maxRowsByParameterLimit;
        }
      }

      long[] allUpdateCounts = new long[batchParameterSets.size()];

      // Process batches in chunks
      for (int startIndex = 0;
          startIndex < batchParameterSets.size();
          startIndex += maxRowsPerChunk) {
        int endIndex = Math.min(startIndex + maxRowsPerChunk, batchParameterSets.size());
        int chunkSize = endIndex - startIndex;

        // Build multi-row INSERT for this chunk
        String multiRowSql = InsertStatementParser.generateMultiRowInsert(insertInfo, chunkSize);
        Map<Integer, ImmutableSqlParameter> chunkParams = new HashMap<>();
        int paramIndex = 1;

        for (int i = startIndex; i < endIndex; i++) {
          BatchParameterSet batchParams = batchParameterSets.get(i);
          Map<Integer, ImmutableSqlParameter> rowParams = batchParams.getParameterBindings();
          for (int j = 1; j <= rowParams.size(); j++) {
            if (rowParams.containsKey(j)) {
              chunkParams.put(paramIndex++, rowParams.get(j));
            }
          }
        }

        // Execute this chunk
        String sqlToExecute =
            interpolate
                ? com.databricks.jdbc.common.util.SQLInterpolator.interpolateSQL(
                    multiRowSql, chunkParams)
                : multiRowSql;
        Map<Integer, ImmutableSqlParameter> paramsToSend =
            interpolate ? new HashMap<>() : chunkParams;
        statementExecutor.execute(sqlToExecute, paramsToSend, StatementType.UPDATE, false);

        // Set update counts for this chunk (each row typically affects 1 row)
        for (int i = startIndex; i < endIndex; i++) {
          allUpdateCounts[i] = 1;
        }
      }

      return allUpdateCounts;

    } catch (DatabricksBatchUpdateException e) {
      // Re-throw batch update exceptions (these already have proper update counts)
      throw e;
    } catch (Exception e) {
      // Unexpected exception - mark all as failed
      LOGGER.error("Unexpected error executing batched INSERT: {}", e.getMessage(), e);
      long[] failedCounts = new long[batchParameterSets.size()];
      for (int i = 0; i < failedCounts.length; i++) {
        failedCounts[i] = Statement.EXECUTE_FAILED;
      }
      throw new DatabricksBatchUpdateException(
          e.getMessage(), DatabricksDriverErrorCode.BATCH_EXECUTE_EXCEPTION, failedCounts);
    }
  }

  public long[] executeIndividualStatements(List<BatchParameterSet> batchParameterSets)
      throws DatabricksBatchUpdateException {
    LOGGER.debug("Executing batch individually with {} statements", batchParameterSets.size());
    long[] largeUpdateCount = new long[batchParameterSets.size()];

    for (int sqlQueryIndex = 0; sqlQueryIndex < batchParameterSets.size(); sqlQueryIndex++) {
      BatchParameterSet batchParameterSet = batchParameterSets.get(sqlQueryIndex);
      try {
        Map<Integer, ImmutableSqlParameter> parameters = batchParameterSet.getParameterBindings();
        // Individual execution keeps native bindings for supportManyParameters=1; only APC
        // sessions whose negotiated protocol predates native parameters need client-side
        // interpolation here.
        boolean interpolate = requiresApcInterpolationFallback();
        String sqlToExecute = interpolate ? SQLInterpolator.interpolateSQL(sql, parameters) : sql;
        Map<Integer, ImmutableSqlParameter> parametersToSend =
            interpolate ? new HashMap<>() : parameters;
        DatabricksResultSet resultSet =
            statementExecutor.execute(sqlToExecute, parametersToSend, StatementType.UPDATE, false);
        largeUpdateCount[sqlQueryIndex] = resultSet.getUpdateCount();
      } catch (Exception e) {
        LOGGER.error(
            "Error executing batch update for index {}: {}", sqlQueryIndex, e.getMessage(), e);
        // Set the current failed statement's count
        largeUpdateCount[sqlQueryIndex] = Statement.EXECUTE_FAILED;
        // Set all remaining statements as failed
        for (int i = sqlQueryIndex + 1; i < largeUpdateCount.length; i++) {
          largeUpdateCount[i] = Statement.EXECUTE_FAILED;
        }
        // WARNING: Due to lack of transaction support, any successfully executed statements
        // before this failure have already been committed and cannot be rolled back
        throw new DatabricksBatchUpdateException(
            e.getMessage(), DatabricksDriverErrorCode.BATCH_EXECUTE_EXCEPTION, largeUpdateCount);
      }
    }
    return largeUpdateCount;
  }

  private boolean shouldInterpolateParameters() {
    return interpolateParameters || requiresApcInterpolationFallback();
  }

  private boolean requiresApcInterpolationFallback() {
    return ApcParameterCapabilities.isApcSea(connection.getSession())
        && !ApcParameterCapabilities.negotiatedNativeParameters(connection.getSession());
  }
}
