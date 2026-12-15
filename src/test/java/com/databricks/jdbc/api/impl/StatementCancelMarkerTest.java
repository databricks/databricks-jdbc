package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.sqlexec.DatabricksSdkClient;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.service.sql.StatementState;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Unit tests for the per-execution cancel state ({@code
 * IDatabricksStatementInternal.isCancelRequested} / {@code isCancelConfirmed}): keyed by statement
 * id, pending while the cancel RPC is in flight, confirmed once it succeeds, reverted when it
 * fails, and never set on the branches where cancel has no server effect.
 */
@ExtendWith(MockitoExtension.class)
@Timeout(60)
public class StatementCancelMarkerTest {

  private static final String WAREHOUSE_ID = "99999999";
  private static final String STATEMENT = "select 1";
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;"
          + "AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;";
  private static final StatementId FIRST_ID = new StatementId("statement-id-first");
  private static final int AWAIT_SECONDS = 10;

  @Mock private DatabricksSdkClient client;

  private DatabricksConnection connection;
  private DatabricksStatement statement;

  @BeforeEach
  void setUp() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    connection = new DatabricksConnection(context, client);
    statement = new DatabricksStatement(connection);
  }

  @Test
  void testCancelMarksOnlyTheCancelledExecutionId() throws Exception {
    statement.setStatementId(FIRST_ID);
    assertFalse(statement.isCancelRequested(FIRST_ID));
    assertFalse(statement.isCancelConfirmed(FIRST_ID));

    statement.cancel();

    assertTrue(statement.isCancelRequested(FIRST_ID));
    assertTrue(statement.isCancelConfirmed(FIRST_ID));
    StatementId otherId = new StatementId("statement-id-other");
    assertFalse(statement.isCancelRequested(otherId));
    assertFalse(statement.isCancelConfirmed(otherId));
    assertFalse(statement.isCancelRequested(null));
    assertFalse(statement.isCancelConfirmed(null));
    verify(client, times(1)).cancelStatement(FIRST_ID);
  }

  @Test
  void testFailedCancelRpcClearsTheMark() throws Exception {
    statement.setStatementId(FIRST_ID);
    doThrow(
            new DatabricksSQLException(
                "cancel RPC failed", DatabricksDriverErrorCode.SDK_CLIENT_ERROR))
        .when(client)
        .cancelStatement(FIRST_ID);

    assertThrows(SQLException.class, () -> statement.cancel());

    assertFalse(statement.isCancelRequested(FIRST_ID), "failed cancel must not leave the mark");
    assertFalse(statement.isCancelConfirmed(FIRST_ID));
  }

  @Test
  void testCancelIsPendingUntilTheRpcReturns() throws Exception {
    statement.setStatementId(FIRST_ID);
    attach(FIRST_ID, new Object[][] {{"a"}, {"b"}});
    CountDownLatch rpcStarted = new CountDownLatch(1);
    CountDownLatch releaseRpc = new CountDownLatch(1);
    doAnswer(
            inv -> {
              rpcStarted.countDown();
              assertTrue(releaseRpc.await(AWAIT_SECONDS, TimeUnit.SECONDS));
              throw new DatabricksSQLException(
                  "cancel RPC failed", DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
            })
        .when(client)
        .cancelStatement(FIRST_ID);
    AtomicReference<Throwable> cancelOutcome = new AtomicReference<>();
    Thread canceller =
        new Thread(
            () -> {
              try {
                statement.cancel();
              } catch (Throwable e) {
                cancelOutcome.set(e);
              }
            },
            "canceller");
    canceller.setDaemon(true);
    canceller.start();
    assertTrue(rpcStarted.await(AWAIT_SECONDS, TimeUnit.SECONDS), "cancel RPC did not start");

    // While the RPC is in flight the cancel is requested but not confirmed, so buffered rows are
    // still delivered: a cancel that may yet fail must not report the cancelled state early.
    assertTrue(statement.isCancelRequested(FIRST_ID));
    assertFalse(statement.isCancelConfirmed(FIRST_ID));
    DatabricksResultSet results = statement.resultSet;
    assertTrue(results.next(), "buffered row delivered while cancel RPC is pending");

    releaseRpc.countDown();
    canceller.join(TimeUnit.SECONDS.toMillis(AWAIT_SECONDS));
    assertFalse(canceller.isAlive(), "cancel did not finish");
    SQLException cancelFailure = assertInstanceOf(SQLException.class, cancelOutcome.get());
    assertEquals("cancel RPC failed", cancelFailure.getMessage());

    assertFalse(statement.isCancelRequested(FIRST_ID));
    assertTrue(results.next(), "rows keep flowing after the cancel RPC failed");
    assertFalse(results.next());
  }

  @Test
  void testFailedSecondCancelKeepsAConfirmedCancel() throws Exception {
    statement.setStatementId(FIRST_ID);
    statement.cancel();
    doThrow(
            new DatabricksSQLException(
                "cancel RPC failed", DatabricksDriverErrorCode.SDK_CLIENT_ERROR))
        .when(client)
        .cancelStatement(FIRST_ID);

    assertThrows(SQLException.class, () -> statement.cancel());

    // The server already accepted the first cancel; a later failed attempt must not undo it.
    assertTrue(statement.isCancelConfirmed(FIRST_ID));
    assertTrue(statement.isCancelRequested(FIRST_ID));
  }

  @Test
  void testSlowCancelOfEarlierExecutionDoesNotOverrideNewerConfirmedCancel() throws Exception {
    StatementId secondId = new StatementId("statement-id-second");
    statement.setStatementId(FIRST_ID);
    CountDownLatch firstRpcStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstRpc = new CountDownLatch(1);
    doAnswer(
            inv -> {
              firstRpcStarted.countDown();
              if (!releaseFirstRpc.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("test did not release the first cancel RPC");
              }
              return null;
            })
        .when(client)
        .cancelStatement(FIRST_ID);
    AtomicReference<Throwable> firstCancelOutcome = new AtomicReference<>();
    Thread firstCanceller =
        new Thread(
            () -> {
              try {
                statement.cancel();
              } catch (Throwable e) {
                firstCancelOutcome.set(e);
              }
            },
            "first-canceller");
    firstCanceller.setDaemon(true);
    firstCanceller.start();
    assertTrue(firstRpcStarted.await(AWAIT_SECONDS, TimeUnit.SECONDS), "first RPC did not start");

    // The statement moves on to a new execution whose cancel completes first.
    statement.setStatementId(secondId);
    statement.cancel();
    assertTrue(statement.isCancelConfirmed(secondId));

    releaseFirstRpc.countDown();
    firstCanceller.join(TimeUnit.SECONDS.toMillis(AWAIT_SECONDS));
    assertFalse(firstCanceller.isAlive(), "first cancel did not finish");
    assertNull(firstCancelOutcome.get());

    assertTrue(statement.isCancelConfirmed(secondId), "newer confirmed cancel must survive");
    assertTrue(statement.isCancelRequested(secondId));
  }

  @Test
  void testOlderCompletionCannotEraseNewerConfirmedCancel() throws Exception {
    BlockingStatementId firstId = new BlockingStatementId();
    StatementId secondId = new StatementId("statement-id-second");
    statement.setStatementId(firstId);
    doAnswer(
            inv -> {
              if (inv.getArgument(0) == firstId) {
                firstId.armed.set(true);
              }
              return null;
            })
        .when(client)
        .cancelStatement(any(StatementId.class));
    when(client.executeStatement(
            eq(STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            eq(new HashMap<>()),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenAnswer(
            inv -> {
              statement.setStatementId(secondId);
              return attach(secondId, new Object[][] {{"a"}});
            });
    AtomicReference<Throwable> firstCancelOutcome = new AtomicReference<>();
    Thread firstCanceller =
        new Thread(
            () -> {
              try {
                statement.cancel();
              } catch (Throwable e) {
                firstCancelOutcome.set(e);
              }
            },
            "first-canceller");
    firstCanceller.setDaemon(true);
    firstCanceller.start();
    try {
      assertTrue(firstId.comparisonReached.await(AWAIT_SECONDS, TimeUnit.SECONDS));
      ResultSet second = statement.executeQuery(STATEMENT);
      statement.cancel();
      assertTrue(statement.isCancelConfirmed(secondId));
      firstId.releaseComparison.countDown();
      firstCanceller.join(TimeUnit.SECONDS.toMillis(AWAIT_SECONDS));
      assertFalse(firstCanceller.isAlive());
      assertNull(firstCancelOutcome.get());
      assertTrue(statement.isCancelConfirmed(secondId), "newer confirmed cancel must survive");
      assertEquals("HY008", assertThrows(SQLException.class, second::next).getSQLState());
      verify(client, times(2)).cancelStatement(any(StatementId.class));
    } finally {
      firstId.releaseComparison.countDown();
      firstCanceller.join(TimeUnit.SECONDS.toMillis(AWAIT_SECONDS));
    }
  }

  private static final class BlockingStatementId extends StatementId {
    final AtomicBoolean armed = new AtomicBoolean();
    final CountDownLatch comparisonReached = new CountDownLatch(1);
    final CountDownLatch releaseComparison = new CountDownLatch(1);

    BlockingStatementId() {
      super("statement-id-first");
    }

    @Override
    public boolean equals(Object other) {
      boolean equal = super.equals(other);
      if (Thread.currentThread().getName().equals("first-canceller")
          && armed.compareAndSet(true, false)) {
        comparisonReached.countDown();
        try {
          if (!releaseComparison.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
            throw new AssertionError("comparison was not released");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError(e);
        }
      }
      return equal;
    }

    @Override
    public int hashCode() {
      return super.hashCode();
    }
  }

  @Test
  void testCancelAfterDirectResultsDoesNotMark() throws Exception {
    statement.setStatementId(FIRST_ID);
    statement.markDirectResultsReceived();

    statement.cancel();

    assertFalse(statement.isCancelRequested(FIRST_ID));
    assertFalse(statement.isCancelConfirmed(FIRST_ID));
    verify(client, never()).cancelStatement(any(StatementId.class));
    assertNotNull(statement.getWarnings());
  }

  @Test
  void testCancelAfterServerOperationClosedDoesNotMark() throws Exception {
    statement.setStatementId(FIRST_ID);
    statement.closeServerOperation();

    statement.cancel();

    assertFalse(statement.isCancelRequested(FIRST_ID));
    assertFalse(statement.isCancelConfirmed(FIRST_ID));
    verify(client, never()).cancelStatement(any(StatementId.class));
    assertNotNull(statement.getWarnings());
  }

  @Test
  void testCancelWithoutStatementIdDoesNotMark() throws Exception {
    assertNull(statement.getStatementId());

    statement.cancel();

    assertFalse(statement.isCancelRequested(FIRST_ID));
    verify(client, never()).cancelStatement(any(StatementId.class));
    assertNotNull(statement.getWarnings());
  }

  @Test
  void testMarkIsKeyedByExecutionIdAcrossReExecution() throws Exception {
    statement.setStatementId(FIRST_ID);
    statement.cancel();
    assertTrue(statement.isCancelConfirmed(FIRST_ID));

    // A new execution gets a new statement id; the mark stays keyed to the cancelled execution.
    StatementId secondId = new StatementId("statement-id-second");
    when(client.executeStatement(
            eq(STATEMENT),
            eq(new Warehouse(WAREHOUSE_ID)),
            eq(new HashMap<>()),
            eq(StatementType.QUERY),
            any(IDatabricksSession.class),
            eq(statement),
            any()))
        .thenAnswer(
            inv -> {
              statement.setStatementId(secondId);
              return attach(secondId, new Object[][] {{"a"}});
            });

    ResultSet second = statement.executeQuery(STATEMENT);

    assertFalse(statement.isCancelRequested(secondId), "new execution is not cancelled");
    assertTrue(statement.isCancelConfirmed(FIRST_ID), "cancelled execution stays marked");
    assertTrue(second.next(), "new execution reads normally");
    assertFalse(second.next());
  }

  private DatabricksResultSet attach(StatementId statementId, Object[][] rows) {
    DatabricksResultSet results =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            statementId,
            StatementType.QUERY,
            statement,
            ExecutionResultFactory.getResultSet(rows),
            mock(DatabricksResultSetMetaData.class),
            false);
    statement.resultSet = results;
    return results;
  }
}
