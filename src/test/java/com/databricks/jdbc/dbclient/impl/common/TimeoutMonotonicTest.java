package com.databricks.jdbc.dbclient.impl.common;

import static org.junit.jupiter.api.Assertions.*;

import com.databricks.jdbc.exception.DatabricksTimeoutException;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class TimeoutMonotonicTest {
  @Test
  void deadlineUsesElapsedNanosecondsNotClockEpoch() {
    AtomicLong ticker = new AtomicLong(-TimeUnit.DAYS.toNanos(1));
    TimeoutHandler handler = handler(ticker);
    assertDoesNotThrow(handler::checkTimeout);
    ticker.addAndGet(TimeUnit.MILLISECONDS.toNanos(1999));
    assertDoesNotThrow(handler::checkTimeout);
    ticker.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
    assertThrows(DatabricksTimeoutException.class, handler::checkTimeout);
  }

  @Test
  void terminalPollWithinGraceUsesElapsedTickerTime() throws Exception {
    AtomicLong ticker = new AtomicLong();
    TimeoutHandler handler = handler(ticker);
    assertEquals(
        "terminal",
        handler.executeWithTimeout(
            () -> {
              ticker.addAndGet(TimeUnit.MILLISECONDS.toNanos(6999));
              return "terminal";
            }));
    assertThrows(DatabricksTimeoutException.class, handler::checkTimeout);
  }

  @Test
  void terminalPollAfterGraceIsRejectedAcrossTickerWraparound() {
    AtomicLong ticker = new AtomicLong(Long.MAX_VALUE - TimeUnit.SECONDS.toNanos(1));
    TimeoutHandler handler = handler(ticker);
    DatabricksTimeoutException failure =
        assertThrows(
            DatabricksTimeoutException.class,
            () ->
                handler.executeWithTimeout(
                    () -> {
                      ticker.addAndGet(TimeUnit.SECONDS.toNanos(7));
                      return "terminal";
                    }));
    assertNotNull(failure.getCause());
    assertFalse(Thread.currentThread().isInterrupted());
  }

  private TimeoutHandler handler(AtomicLong ticker) {
    return new TimeoutHandler(
        2,
        "monotonic clock",
        null,
        DatabricksDriverErrorCode.STATEMENT_EXECUTION_TIMEOUT,
        null,
        Runnable::run,
        ticker::get);
  }
}
