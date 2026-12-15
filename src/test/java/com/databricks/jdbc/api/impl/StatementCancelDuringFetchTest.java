package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.impl.arrow.ArrowResult;
import com.databricks.jdbc.api.impl.thrift.StreamingColumnarResult;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.common.Warehouse;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.sqlexec.DatabricksSdkClient;
import com.databricks.jdbc.exception.DatabricksHttpException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.client.thrift.generated.TColumn;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TRowSet;
import com.databricks.jdbc.model.client.thrift.generated.TStringColumn;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.core.StatementStatus;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.core.error.details.ErrorDetails;
import com.databricks.sdk.core.error.platform.NotFound;
import com.databricks.sdk.service.sql.StatementState;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Regression tests for Statement.cancel() racing an outstanding result fetch: the reader must get
 * the typed cancelled state (SQLState HY008, error code 1008) instead of the server not-found error
 * the failing fetch surfaces (CHUNK_READY_ERROR), and genuine not-found failures without a cancel
 * must keep surfacing unchanged.
 *
 * <p>Each test runs the real production pipeline for its backend (Thrift streaming columnar over
 * ThriftBatchFetcherImpl, SEA paged inline Arrow over ArrowResult/PagedArrowChunkProvider) attached
 * to a real DatabricksResultSet on a real DatabricksStatement, so Statement.cancel() goes through
 * the production path. Statement.cancel() and ResultSet.next() run production code; the mocked
 * client makes the in-flight fetch block until the cancel RPC releases it, mirroring a server-side
 * cancel.
 */
@ExtendWith(MockitoExtension.class)
@Timeout(120)
public class StatementCancelDuringFetchTest {

  private static final String WAREHOUSE_ID = "99999999";
  private static final String STATEMENT = "select 1";
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;"
          + "AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;UseBoundedSeaApi=1;";
  private static final int AWAIT_SECONDS = 10;
  private static final String NOT_FOUND_MARKER = "RESOURCE_DOES_NOT_EXIST";

  /** Backend whose real streaming result pipeline the tests run against. */
  private enum Backend {
    THRIFT,
    SEA
  }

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

  @AfterEach
  void tearDown() throws Exception {
    if (statement != null && !statement.isClosed()) {
      // Closing the statement closes the attached result set, which unblocks a reader that is
      // still waiting for a fetch no test released.
      statement.close();
    }
  }

  @ParameterizedTest
  @EnumSource(Backend.class)
  void testPendingReadDuringCancelThrowsCancelledState(Backend backend) throws Exception {
    StatementId statementId = statementIdFor(backend);
    statement.setStatementId(statementId);
    Latches latches = new Latches();
    stubCancelReleasesFetch(statementId, latches);
    DatabricksResultSet results =
        attachStreamingResult(backend, statementId, latches, notFoundOutcome(backend, statementId));

    Reader reader = startReader(results, latches, firstPageRows(backend));
    assertTrue(
        latches.firstRowRead.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "reader did not read the first page");
    cancelOnceFetchIsInFlight(statementId, latches, reader);

    reader.join();
    SQLException failure = reader.failureAsSql();
    // The typed cancelled state, not the CHUNK_READY_ERROR wrap of the racing fetch failure.
    assertEquals("HY008", failure.getSQLState(), "unexpected SQLState for: " + failure);
    assertEquals(1008, failure.getErrorCode());
    assertNotEquals("CHUNK_READY_ERROR", failure.getSQLState());
    assertTrue(failure.getMessage().contains("was cancelled"));
    assertTrue(failure.getMessage().contains(statementId.toSQLExecStatementId()));
    assertTrue(
        causeChainContains(failure, NOT_FOUND_MARKER),
        "cause chain should contain the original not-found failure");
    assertTrue(reader.rows.size() >= 1, "rows read before cancel");
    verifyFetchRanOnce(backend, statementId);
  }

  @ParameterizedTest
  @EnumSource(Backend.class)
  void testFailedConcurrentCancelKeepsOtherCancelPending(Backend backend) throws Exception {
    StatementId statementId = statementIdFor(backend);
    statement.setStatementId(statementId);
    Latches latches = new Latches();
    CountDownLatch firstRpcStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstRpc = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    doAnswer(
            inv -> {
              if (calls.incrementAndGet() == 1) {
                firstRpcStarted.countDown();
                // Outlast reader.join() so a slow reader cannot turn this into a failed cancel.
                if (!releaseFirstRpc.await(6 * AWAIT_SECONDS, TimeUnit.SECONDS)) {
                  throw new IllegalStateException("first cancel RPC was not released");
                }
                return null;
              }
              throw new DatabricksSQLException(
                  "second cancel RPC failed", DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
            })
        .when(client)
        .cancelStatement(statementId);
    DatabricksResultSet results =
        attachStreamingResult(backend, statementId, latches, notFoundOutcome(backend, statementId));
    Reader reader = startReader(results, latches, firstPageRows(backend));
    Reader canceller = null;
    try {
      assertTrue(latches.firstRowRead.await(AWAIT_SECONDS, TimeUnit.SECONDS));
      assertTrue(latches.fetchInFlight.await(AWAIT_SECONDS, TimeUnit.SECONDS));
      reader.awaitParked();
      canceller = Reader.start("first-canceller", rows -> statement.cancel());
      assertTrue(firstRpcStarted.await(AWAIT_SECONDS, TimeUnit.SECONDS));
      SQLException cancelFailure = assertThrows(SQLException.class, () -> statement.cancel());
      assertEquals("second cancel RPC failed", cancelFailure.getMessage());
      // The first RPC is still pending when the failed fetch reaches next().
      latches.releaseFetch.countDown();
      reader.join();
      SQLException failure = reader.failureAsSql();
      assertEquals("HY008", failure.getSQLState(), "unexpected SQLState for: " + failure);
      assertEquals(1008, failure.getErrorCode());
      assertTrue(causeChainContains(failure, NOT_FOUND_MARKER));
    } finally {
      latches.releaseFetch.countDown();
      releaseFirstRpc.countDown();
      if (canceller != null) {
        canceller.join();
      }
      reader.join();
    }
    assertNull(canceller.failure);
    assertEquals("HY008", assertThrows(SQLException.class, results::next).getSQLState());
    verify(client, times(2)).cancelStatement(statementId);
    verifyFetchRanOnce(backend, statementId);
  }

  @ParameterizedTest
  @EnumSource(Backend.class)
  void testLaterReadsAfterCancelKeepReportingCancelledState(Backend backend) throws Exception {
    StatementId statementId = statementIdFor(backend);
    statement.setStatementId(statementId);
    Latches latches = new Latches();
    stubCancelReleasesFetch(statementId, latches);
    DatabricksResultSet results =
        attachStreamingResult(backend, statementId, latches, notFoundOutcome(backend, statementId));

    List<Object> laterReads = Collections.synchronizedList(new ArrayList<>());
    Reader reader =
        Reader.start(
            backend + "-reader",
            rows -> {
              for (int i = 0; i < firstPageRows(backend); i++) {
                rows.add(results.next());
              }
              latches.firstRowRead.countDown();
              try {
                // The read that races the cancel fails.
                rows.add(results.next());
              } finally {
                // Reads after cancellation must never deliver a row.
                for (int i = 0; i < 3; i++) {
                  try {
                    laterReads.add(results.next());
                  } catch (SQLException e) {
                    laterReads.add(e);
                  }
                }
              }
            });
    assertTrue(
        latches.firstRowRead.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "reader did not read the first page");
    cancelOnceFetchIsInFlight(statementId, latches, reader);

    reader.join();
    SQLException failure = reader.failureAsSql();
    assertEquals("HY008", failure.getSQLState(), "unexpected SQLState for: " + failure);
    assertEquals(1008, failure.getErrorCode());
    assertEquals(firstPageRows(backend), reader.rows.size(), "rows read before cancel");
    assertEquals(3, laterReads.size(), "later reads after cancel");
    for (Object later : laterReads) {
      SQLException laterFailure = assertInstanceOf(SQLException.class, later);
      assertEquals("HY008", laterFailure.getSQLState(), "unexpected SQLState for: " + laterFailure);
      assertEquals(1008, laterFailure.getErrorCode());
    }
    verify(client, times(1)).cancelStatement(statementId);
  }

  @ParameterizedTest
  @EnumSource(Backend.class)
  void testStatementReusableAfterCancel(Backend backend) throws Exception {
    StatementId firstId = statementIdFor(backend);
    statement.setStatementId(firstId);
    Latches latches = new Latches();
    stubCancelReleasesFetch(firstId, latches);
    // Stub before the producer thread starts using the mock.
    StatementId secondId = new StatementId("second-statement-id");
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
              return attach(
                  secondId, ExecutionResultFactory.getResultSet(new Object[][] {{"a"}, {"b"}}));
            });
    DatabricksResultSet results =
        attachStreamingResult(backend, firstId, latches, notFoundOutcome(backend, firstId));

    Reader reader = startReader(results, latches, firstPageRows(backend));
    assertTrue(
        latches.firstRowRead.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "reader did not read the first page");
    cancelOnceFetchIsInFlight(firstId, latches, reader);
    reader.join();
    assertEquals("HY008", reader.failureAsSql().getSQLState());

    // Same statement, new execution under a new statement id: must read normally.
    results.close();
    ResultSet second = statement.executeQuery(STATEMENT);

    assertEquals(secondId, statement.getStatementId());
    assertTrue(second.next(), "new execution row 1");
    assertTrue(second.next(), "new execution row 2");
    assertFalse(second.next(), "new execution end");
    verify(client, times(1)).cancelStatement(firstId);
  }

  @ParameterizedTest
  @EnumSource(Backend.class)
  void testProducerFailureWithoutCancelSurfacesUnchanged(Backend backend) throws Exception {
    StatementId statementId = statementIdFor(backend);
    statement.setStatementId(statementId);
    Latches latches = new Latches();
    DatabricksResultSet results =
        attachStreamingResult(backend, statementId, latches, notFoundOutcome(backend, statementId));

    Reader reader = startReader(results, latches, firstPageRows(backend));
    assertTrue(
        latches.firstRowRead.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "reader did not read the first page");
    // No cancel: the test itself releases the pending fetch, which fails with not-found.
    latches.releaseFetch.countDown();

    reader.join();
    SQLException failure = reader.failureAsSql();
    // Without a cancel the genuine producer failure must surface as before.
    assertEquals("CHUNK_READY_ERROR", failure.getSQLState(), "unexpected SQLState for: " + failure);
    assertEquals(0, failure.getErrorCode());
    assertTrue(failure.getMessage().contains("Prefetch failed"));
    assertTrue(
        causeChainContains(failure, NOT_FOUND_MARKER),
        "cause chain should contain the original not-found failure");
    assertEquals(firstPageRows(backend), reader.rows.size(), "rows read before failure");
    verify(client, never()).cancelStatement(any(StatementId.class));
  }

  @ParameterizedTest
  @EnumSource(Backend.class)
  void testCancelRpcFailureDoesNotMarkCancellation(Backend backend) throws Exception {
    StatementId statementId = statementIdFor(backend);
    statement.setStatementId(statementId);
    // Stub before the pipeline starts its producer thread: stubbing a mock while another thread
    // invokes it is not thread-safe in Mockito.
    doThrow(
            new DatabricksSQLException(
                "cancel RPC failed", DatabricksDriverErrorCode.SDK_CLIENT_ERROR))
        .when(client)
        .cancelStatement(statementId);
    CountDownLatch releaseFailure = new CountDownLatch(1);
    DatabricksResultSet results =
        attachImmediateFailureResult(backend, statementId, releaseFailure);

    assertThrows(SQLException.class, () -> statement.cancel());

    // The fetch fails and the reader starts only after the failed cancel, so the read sees the
    // reverted state: the genuine producer failure surfaces, not cancellation.
    releaseFailure.countDown();
    Reader reader = startReader(results, null, firstPageRows(backend));
    reader.join();
    SQLException failure = reader.failureAsSql();
    assertNotEquals("HY008", failure.getSQLState(), "unexpected SQLState for: " + failure);
    assertEquals("CHUNK_READY_ERROR", failure.getSQLState());
    assertEquals(firstPageRows(backend), reader.rows.size(), "rows read before failure");
  }

  @Test
  void testInterruptedReaderKeepsInterruptionErrorDuringCancel() throws Exception {
    StatementId statementId = statementIdFor(Backend.THRIFT);
    statement.setStatementId(statementId);
    Latches latches = new Latches();
    DatabricksResultSet results =
        attachThriftResult(
            statementId,
            latches,
            () -> {
              throw new IllegalStateException(
                  "fetch must stay blocked until the interrupt arrives");
            });

    Reader reader = startReader(results, latches, firstPageRows(Backend.THRIFT));
    assertTrue(
        latches.firstRowRead.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "reader did not read the first page");
    assertTrue(
        latches.fetchInFlight.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "in-flight fetch did not start");
    // Cancel marks the statement (the unstubbed RPC is a no-op and leaves the fetch blocked), then
    // the reader is interrupted while its read is still outstanding inside next().
    reader.awaitParked();
    statement.cancel();
    reader.interrupt();

    reader.join();
    // The blocked fetch is never needed again; release it rather than wait for teardown.
    latches.releaseFetch.countDown();
    SQLException failure = reader.failureAsSql();
    // An interrupted reader keeps its interruption error and interrupt flag.
    assertEquals(
        "THREAD_INTERRUPTED_ERROR", failure.getSQLState(), "unexpected SQLState for: " + failure);
    assertNotEquals("HY008", failure.getSQLState());
    assertTrue(reader.interruptedAfterFailure, "interrupt flag should be preserved");
    verify(client, times(1)).cancelStatement(statementId);
  }

  @Test
  void testInFlightPageCompletesAfterCancelThenCancelledState() throws Exception {
    StatementId statementId = statementIdFor(Backend.THRIFT);
    statement.setStatementId(statementId);
    Latches latches = new Latches();
    // The in-flight page completes after the cancel (server already computed it)...
    DatabricksResultSet results =
        attachThriftResult(statementId, latches, () -> columnarResponse(1, false));

    Reader reader = startReader(results, latches, firstPageRows(Backend.THRIFT));
    assertTrue(
        latches.firstRowRead.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "reader did not read the first page");
    assertTrue(
        latches.fetchInFlight.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "in-flight fetch did not start");
    // The pending read must already be blocked inside next() (past its entry check) when the
    // cancel is confirmed, and the page must arrive only after cancel() returned.
    reader.awaitParked();
    statement.cancel();
    latches.releaseFetch.countDown();

    reader.join();
    verify(client, times(1)).cancelStatement(statementId);
    // ...so the pending read returns normally with that row...
    assertEquals(2, reader.rows.size(), "rows delivered including the in-flight page");
    // ...and the next read reports the cancelled state instead of more rows.
    SQLException failure = reader.failureAsSql();
    assertEquals("HY008", failure.getSQLState(), "unexpected SQLState for: " + failure);
    assertEquals(1008, failure.getErrorCode());
    assertTrue(failure.getMessage().contains("was cancelled"));
  }

  // ==================== Harness ====================

  /** Latches coordinating the in-flight fetch with the test. */
  private static final class Latches {
    final CountDownLatch fetchInFlight = new CountDownLatch(1);
    final CountDownLatch releaseFetch = new CountDownLatch(1);
    final CountDownLatch firstRowRead = new CountDownLatch(1);
  }

  /** Outcome captured from the reader thread. */
  private static final class Reader {
    private final Thread thread;
    private final List<Boolean> rows = Collections.synchronizedList(new ArrayList<>());
    private volatile Throwable failure;
    private volatile boolean interruptedAfterFailure;

    @FunctionalInterface
    private interface ReadAction {
      // Appends into the shared list so rows read before a failure stay visible to the test.
      void readInto(List<Boolean> rows) throws Exception;
    }

    private Reader(String name, ReadAction action) {
      this.thread =
          new Thread(
              () -> {
                try {
                  action.readInto(rows);
                } catch (Throwable e) {
                  failure = e;
                  interruptedAfterFailure = Thread.currentThread().isInterrupted();
                }
              },
              name);
      this.thread.setDaemon(true);
    }

    static Reader start(String name, ReadAction action) {
      Reader reader = new Reader(name, action);
      reader.thread.start();
      return reader;
    }

    void interrupt() {
      thread.interrupt();
    }

    /** Waits until the reader thread is blocked (parked in the result pipeline's wait). */
    void awaitParked() {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
      while (thread.getState() != Thread.State.WAITING
          && thread.getState() != Thread.State.TIMED_WAITING) {
        assertTrue(thread.isAlive(), "reader thread ended before blocking");
        assertTrue(System.nanoTime() < deadline, "reader thread did not block in time");
        Thread.yield();
      }
    }

    void join() throws InterruptedException {
      thread.join(TimeUnit.SECONDS.toMillis(6 * AWAIT_SECONDS));
      assertFalse(thread.isAlive(), "reader thread did not finish in time");
    }

    SQLException failureAsSql() {
      assertNotNull(failure, "reader thread did not fail");
      return assertInstanceOf(SQLException.class, failure);
    }
  }

  /** Reads the first page, signals, then keeps reading until an exception ends the loop. */
  private static Reader startReader(
      DatabricksResultSet results, Latches latches, int firstPageRows) {
    return Reader.start(
        "result-reader",
        rows -> {
          for (int i = 0; i < firstPageRows; i++) {
            rows.add(results.next());
          }
          if (latches != null) {
            latches.firstRowRead.countDown();
          }
          while (results.next()) {
            rows.add(true);
          }
        });
  }

  /**
   * Makes the cancel RPC release the blocked fetch (a server-side cancel fails the in-flight
   * fetch). Must run before the pipeline starts its producer thread: stubbing a mock while another
   * thread invokes it is not thread-safe in Mockito.
   */
  private void stubCancelReleasesFetch(StatementId statementId, Latches latches) throws Exception {
    doAnswer(
            inv -> {
              latches.releaseFetch.countDown();
              return null;
            })
        .when(client)
        .cancelStatement(statementId);
  }

  /**
   * Cancels through the production path once the pending fetch is genuinely outstanding and the
   * reader is blocked inside its pending next() (past the entry check; the producer, not the
   * reader, signals fetchInFlight).
   */
  private void cancelOnceFetchIsInFlight(StatementId statementId, Latches latches, Reader reader)
      throws Exception {
    assertTrue(
        latches.fetchInFlight.await(AWAIT_SECONDS, TimeUnit.SECONDS),
        "in-flight fetch did not start");
    reader.awaitParked();
    statement.cancel();
    verify(client, times(1)).cancelStatement(statementId);
  }

  private DatabricksResultSet attachStreamingResult(
      Backend backend, StatementId statementId, Latches latches, Callable<Object> pendingFetch)
      throws Exception {
    if (backend == Backend.THRIFT) {
      return attachThriftResult(statementId, latches, pendingFetch);
    }
    return attachSeaResult(statementId, latches, pendingFetch);
  }

  /** Thrift streaming columnar result whose page-1 fetch runs the given outcome once released. */
  private DatabricksResultSet attachThriftResult(
      StatementId statementId, Latches latches, Callable<Object> pendingFetch) throws Exception {
    when(client.getMoreResults(statement))
        .thenAnswer(
            inv -> {
              latches.fetchInFlight.countDown();
              if (!latches.releaseFetch.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("test did not release the in-flight fetch");
              }
              return pendingFetch.call();
            });
    StreamingColumnarResult executionResult =
        new StreamingColumnarResult(columnarResponse(1, true), statement, connection.getSession());
    return attach(statementId, executionResult);
  }

  /** SEA paged inline Arrow result whose chunk-1 fetch runs the given outcome once released. */
  private DatabricksResultSet attachSeaResult(
      StatementId statementId, Latches latches, Callable<Object> pendingFetch) throws Exception {
    when(client.getResultChunksData(eq(statementId), eq(1L), anyLong()))
        .thenAnswer(
            inv -> {
              latches.fetchInFlight.countDown();
              if (!latches.releaseFetch.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("test did not release the in-flight fetch");
              }
              return (ResultData) pendingFetch.call();
            });
    ArrowResult executionResult =
        new ArrowResult(
            arrowManifest(),
            arrowChunk(arrowData(1, 2), 2L, 0L, 1L),
            statementId,
            connection.getSession());
    return attach(statementId, executionResult);
  }

  /**
   * Pipeline whose pending fetch fails as soon as {@code releaseFailure} opens. Gating the failure
   * keeps it from being stored before the result constructor consumes the first page.
   */
  private DatabricksResultSet attachImmediateFailureResult(
      Backend backend, StatementId statementId, CountDownLatch releaseFailure) throws Exception {
    if (backend == Backend.THRIFT) {
      when(client.getMoreResults(statement))
          .thenAnswer(
              inv -> {
                awaitFailureRelease(releaseFailure);
                throw thriftNotFound();
              });
      return attach(
          statementId,
          new StreamingColumnarResult(
              columnarResponse(1, true), statement, connection.getSession()));
    }
    when(client.getResultChunksData(eq(statementId), eq(1L), anyLong()))
        .thenAnswer(
            inv -> {
              awaitFailureRelease(releaseFailure);
              throw seaNotFound(statementId);
            });
    return attach(
        statementId,
        new ArrowResult(
            arrowManifest(),
            arrowChunk(arrowData(1, 2), 2L, 0L, 1L),
            statementId,
            connection.getSession()));
  }

  private static void awaitFailureRelease(CountDownLatch releaseFailure)
      throws InterruptedException {
    if (!releaseFailure.await(AWAIT_SECONDS, TimeUnit.SECONDS)) {
      throw new IllegalStateException("test did not release the fetch failure");
    }
  }

  /** Attaches a real result set backed by the given execution result to the statement. */
  private DatabricksResultSet attach(StatementId statementId, IExecutionResult executionResult) {
    DatabricksResultSet results =
        new DatabricksResultSet(
            new StatementStatus().setState(StatementState.SUCCEEDED),
            statementId,
            StatementType.QUERY,
            statement,
            executionResult,
            mock(DatabricksResultSetMetaData.class),
            false);
    statement.resultSet = results;
    return results;
  }

  private static StatementId statementIdFor(Backend backend) {
    return backend == Backend.THRIFT
        ? StatementId.deserialize("thrift-statement-guid|thrift-statement-secret")
        : new StatementId("sea-statement-id");
  }

  /** Rows served inline before the pipeline needs the blocked fetch. */
  private static int firstPageRows(Backend backend) {
    return backend == Backend.THRIFT ? 1 : 2;
  }

  private static Callable<Object> notFoundOutcome(Backend backend, StatementId statementId) {
    return backend == Backend.THRIFT
        ? () -> {
          throw thriftNotFound();
        }
        : () -> {
          throw seaNotFound(statementId);
        };
  }

  /** The failure the Thrift accessor surfaces for an HTTP 404 on the cancelled operation. */
  private static DatabricksHttpException thriftNotFound() {
    return new DatabricksHttpException(
        "HTTP/1.1 404 Not Found: " + NOT_FOUND_MARKER + " - Operation does not exist.", "08000");
  }

  /** The failure the SEA SDK client surfaces for an SDK NotFound on the chunk RPC. */
  private static DatabricksSQLException seaNotFound(StatementId statementId) {
    return new DatabricksSQLException(
        String.format(
            "Error fetching result data for statement [%s] chunk [1]: Results have expired",
            statementId.toSQLExecStatementId()),
        new NotFound(NOT_FOUND_MARKER + ": statement not found", ErrorDetails.builder().build()),
        DatabricksDriverErrorCode.SDK_CLIENT_ERROR);
  }

  private static boolean causeChainContains(Throwable failure, String fragment) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause.getMessage() != null && cause.getMessage().contains(fragment)) {
        return true;
      }
    }
    return false;
  }

  private void verifyFetchRanOnce(Backend backend, StatementId statementId) throws Exception {
    if (backend == Backend.THRIFT) {
      verify(client, times(1)).getMoreResults(statement);
    } else {
      verify(client, times(1)).getResultChunksData(eq(statementId), eq(1L), anyLong());
    }
  }

  // ==================== Fixtures ====================

  private static TFetchResultsResp columnarResponse(int rowCount, boolean hasMoreRows) {
    TFetchResultsResp response = new TFetchResultsResp();
    response.hasMoreRows = hasMoreRows;
    TStringColumn stringColumn = new TStringColumn();
    List<String> values = new ArrayList<>();
    for (int i = 0; i < rowCount; i++) {
      values.add("value_" + i);
    }
    stringColumn.setValues(values);
    TColumn column = new TColumn();
    column.setStringVal(stringColumn);
    TRowSet rowSet = new TRowSet();
    rowSet.setColumns(Collections.singletonList(column));
    response.setResults(rowSet);
    return response;
  }

  private static ResultManifest arrowManifest() {
    return new ResultManifest()
        .setFormat(Format.ARROW_STREAM)
        .setResultCompression(CompressionCodec.NONE)
        .setTotalChunkCount(2L)
        .setTotalRowCount(3L)
        .setSchema(
            new ResultSchema()
                .setColumns(
                    Collections.singletonList(
                        new ColumnInfo()
                            .setName("c1")
                            .setTypeName(ColumnInfoTypeName.INT)
                            .setPosition(0L)))
                .setColumnCount(1L));
  }

  private static ResultData arrowChunk(
      byte[] arrow, Long rowCount, Long rowOffset, Long nextChunkIndex) {
    ResultData resultData = new ResultData();
    resultData.setAttachment(arrow);
    resultData.setRowCount(rowCount);
    resultData.setRowOffset(rowOffset);
    resultData.setNextChunkIndex(nextChunkIndex);
    return resultData;
  }

  /** Serializes the given ints as a single-column uncompressed Arrow IPC stream. */
  private static byte[] arrowData(int... values) {
    try (BufferAllocator allocator = new RootAllocator()) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (IntVector vector = new IntVector("c1", allocator)) {
        vector.allocateNew(values.length);
        for (int i = 0; i < values.length; i++) {
          vector.set(i, values[i]);
        }
        vector.setValueCount(values.length);
        VectorSchemaRoot root = VectorSchemaRoot.of(vector);
        ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out);
        writer.start();
        writer.writeBatch();
        writer.end();
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
