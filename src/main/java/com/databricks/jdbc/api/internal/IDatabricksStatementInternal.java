package com.databricks.jdbc.api.internal;

import com.databricks.jdbc.api.IDatabricksResultSet;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksSQLException;
import java.sql.Statement;
import org.apache.http.entity.InputStreamEntity;

/** Extended callback handle for java.sql.Statement interface */
public interface IDatabricksStatementInternal {

  void close(boolean removeFromSession) throws DatabricksSQLException;

  default boolean close(boolean removeFromSession, boolean closeOnServer)
      throws DatabricksSQLException {
    close(removeFromSession);
    return false;
  }

  void handleResultSetClose(IDatabricksResultSet resultSet) throws DatabricksSQLException;

  int getMaxRows() throws DatabricksSQLException;

  long getLargeMaxRows() throws DatabricksSQLException;

  void setStatementId(StatementId statementId);

  StatementId getStatementId();

  /**
   * Returns true when {@link Statement#cancel()} was requested for the execution identified by
   * {@code statementId}, including a cancel whose RPC is still in flight. Keyed by id so a
   * re-executed statement is not reported as cancelled.
   */
  default boolean isCancelRequested(StatementId statementId) {
    return false;
  }

  /**
   * Returns true once a {@link Statement#cancel()} RPC for the execution identified by {@code
   * statementId} succeeded, after which no further rows are delivered.
   */
  default boolean isCancelConfirmed(StatementId statementId) {
    return false;
  }

  Statement getStatement();

  void allowInputStreamForVolumeOperation(boolean allowedInputStream) throws DatabricksSQLException;

  boolean isAllowedInputStreamForVolumeOperation() throws DatabricksSQLException;

  void setInputStreamForUCVolume(InputStreamEntity inputStream) throws DatabricksSQLException;

  InputStreamEntity getInputStreamForUCVolume() throws DatabricksSQLException;

  /**
   * Marks that the server returned direct (inline) results and closed the operation. The JDBC
   * Statement remains open for re-execution. Default no-op for implementations that don't support
   * direct results.
   */
  default void markDirectResultsReceived() {
    // no-op by default
  }

  /**
   * Proactively closes the server-side operation to release server resources while keeping the
   * client-side Statement open for reuse. Default no-op for implementations that don't support
   * proactive close.
   */
  default void closeServerOperation() {
    // no-op by default
  }
}
