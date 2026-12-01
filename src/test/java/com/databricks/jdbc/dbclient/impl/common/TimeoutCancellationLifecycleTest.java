package com.databricks.jdbc.dbclient.impl.common;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.impl.DatabricksConnection;
import com.databricks.jdbc.api.impl.DatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.util.DatabricksThreadContextHolder;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksTimeoutException;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.TelemetryClientFactory;
import com.databricks.jdbc.telemetry.latency.TelemetryCollectorManager;
import java.lang.reflect.Field;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

class TimeoutCancellationLifecycleTest {
  @Test
  void failureRacingWithCloseDoesNotRecreateCollectorOrExport() throws Exception {
    IDatabricksConnectionContext context = context();
    TelemetryClientFactory factory = spy(TelemetryClientFactory.getInstance());
    TelemetryCollectorManager collectors = spy(TelemetryCollectorManager.getInstance());
    try (DatabricksConnection connection = new DatabricksConnection(context);
        MockedStatic<TelemetryClientFactory> factories = mockStatic(TelemetryClientFactory.class);
        MockedStatic<TelemetryCollectorManager> managers =
            mockStatic(TelemetryCollectorManager.class)) {
      factories.when(TelemetryClientFactory::getInstance).thenReturn(factory);
      managers.when(TelemetryCollectorManager::getInstance).thenReturn(collectors);
      doAnswer(
              call -> {
                connection.close();
                return call.callRealMethod();
              })
          .when(collectors)
          .getOrCreateCollector(context);
      DatabricksThreadContextHolder.setStatementId("cancel-close-race");
      new DatabricksSQLException("Cancel failed during close", "08000");
      assertNull(collectors.removeCollector(context));
      verify(factory, never()).getTelemetryClient(context);
    } finally {
      DatabricksThreadContextHolder.clearAllContext();
    }
  }

  @Test
  void openConnectionFailureStillCollectsAndExports() throws Exception {
    IDatabricksConnectionContext context = context();
    TelemetryClientFactory factory = spy(TelemetryClientFactory.getInstance());
    try (DatabricksConnection connection = new DatabricksConnection(context);
        MockedStatic<TelemetryClientFactory> factories = mockStatic(TelemetryClientFactory.class)) {
      factories.when(TelemetryClientFactory::getInstance).thenReturn(factory);
      DatabricksThreadContextHolder.setStatementId("cancel-open");
      new DatabricksSQLException("Cancel failed while open", "08000");
      assertNotNull(TelemetryCollectorManager.getInstance().removeCollector(context));
      verify(factory).getTelemetryClient(context);
    } finally {
      DatabricksThreadContextHolder.clearAllContext();
    }
  }

  @Test
  void queuedCancellationSkipsClosedConnection() throws Exception {
    IDatabricksConnectionContext context = context();
    AtomicReference<Runnable> queued = new AtomicReference<>();
    Runnable cancel = mock(Runnable.class);
    try (DatabricksConnection connection = new DatabricksConnection(context)) {
      TimeoutHandler handler = handler(context, cancel, queued::set);
      assertThrows(DatabricksTimeoutException.class, handler::checkTimeout);
      assertNotNull(queued.get());
      connection.close();
      queued.get().run();
      verifyNoInteractions(cancel);
      assertNull(TelemetryCollectorManager.getInstance().removeCollector(context));
    } finally {
      DatabricksThreadContextHolder.clearAllContext();
    }
  }

  @Test
  void cancelFailureAfterCloseDoesNotRecreateCollectorOrExport() throws Exception {
    IDatabricksConnectionContext context = context();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    TelemetryClientFactory factory = spy(TelemetryClientFactory.getInstance());
    try (DatabricksConnection connection = new DatabricksConnection(context)) {
      DatabricksThreadContextHolder.setStatementId("cancel-after-close");
      TimeoutHandler handler =
          handler(
              context,
              () -> {
                started.countDown();
                try {
                  assertTrue(release.await(10, TimeUnit.SECONDS));
                  assertEquals(
                      "cancel-after-close", DatabricksThreadContextHolder.getStatementId());
                  try (MockedStatic<TelemetryClientFactory> factories =
                      mockStatic(TelemetryClientFactory.class)) {
                    factories.when(TelemetryClientFactory::getInstance).thenReturn(factory);
                    DatabricksSQLException cancelFailure =
                        new DatabricksSQLException("Cancel failed after close", "08000");
                    assertNull(TelemetryCollectorManager.getInstance().removeCollector(context));
                    verify(factory, never()).getTelemetryClient(context);
                    throw new IllegalStateException(cancelFailure);
                  }
                } catch (AssertionError | InterruptedException unexpected) {
                  failure.set(unexpected);
                } finally {
                  finished.countDown();
                }
              },
              null);
      assertThrows(DatabricksTimeoutException.class, handler::checkTimeout);
      assertEquals(0, started.getCount());
      connection.close();
      assertNull(TelemetryCollectorManager.getInstance().removeCollector(context));
      release.countDown();
      assertTrue(finished.await(5, TimeUnit.SECONDS));
      assertNull(failure.get());
      assertNull(TelemetryCollectorManager.getInstance().removeCollector(context));
    } finally {
      release.countDown();
      DatabricksThreadContextHolder.clearAllContext();
    }
  }

  private IDatabricksConnectionContext context() throws Exception {
    return DatabricksConnectionContext.parse(
        "jdbc:databricks://127.0.0.1:443/default;AuthMech=3;UID=token;PWD=unused-lifecycle-token;"
            + "httpPath=/sql/1.0/warehouses/cancel-lifecycle;EnableTelemetry=0;UseThriftClient=1",
        new Properties());
  }

  private TimeoutHandler handler(
      IDatabricksConnectionContext context, Runnable cancel, Executor executor) throws Exception {
    TimeoutHandler handler =
        executor == null
            ? new TimeoutHandler(
                1,
                "cancel lifecycle",
                cancel,
                DatabricksDriverErrorCode.STATEMENT_EXECUTION_TIMEOUT,
                context)
            : new TimeoutHandler(
                1,
                "cancel lifecycle",
                cancel,
                DatabricksDriverErrorCode.STATEMENT_EXECUTION_TIMEOUT,
                context,
                executor);
    Field start = TimeoutHandler.class.getDeclaredField("startTimeNanos");
    start.setAccessible(true);
    start.setLong(handler, System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(2000));
    return handler;
  }
}
