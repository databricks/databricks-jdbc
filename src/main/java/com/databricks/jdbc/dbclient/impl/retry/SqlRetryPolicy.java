package com.databricks.jdbc.dbclient.impl.retry;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.PortUnreachableException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertificateException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongSupplier;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import org.apache.http.conn.ConnectTimeoutException;

/**
 * Idempotency-aware retry policy for SQL API requests on Thrift and SEA, following the DBSQL
 * connector retry spec as databricks-sql-kernel implements it. See docs/design/RETRY_POLICY.md.
 */
public final class SqlRetryPolicy {
  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(SqlRetryPolicy.class);

  public static final String RETRY_AFTER_HEADER = "Retry-After";
  public static final long STOP = -1L;

  static final long DEFAULT_MIN_WAIT_MILLIS = 1_000L;
  static final long DEFAULT_MAX_WAIT_MILLIS = 60_000L;
  static final int DEFAULT_MAX_RETRIES = 5;

  private static final Set<Integer> NON_RETRYABLE_STATUSES =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(400, 401, 403, 404, 405, 409, 410, 411, 412, 413, 414, 415, 416)));
  // Messages that identify a host name that does not exist, not a temporary resolver failure.
  private static final List<String> PERMANENT_DNS_MARKERS =
      Arrays.asList(
          "name or service not known",
          "nodename nor servname",
          "no such host",
          "non-existent domain",
          "nxdomain");
  private static final int MAX_CAUSE_DEPTH = 16;

  private final boolean retryRateLimit;
  private final boolean retryTemporarilyUnavailable;
  private final long rateLimitBudgetMillis;
  private final long temporarilyUnavailableBudgetMillis;
  private final long customCodesBudgetMillis;
  private final Set<Integer> customCodes;
  private final long minWaitMillis;
  private final long maxWaitMillis;
  private final int maxRetries;
  private final LongSupplier nanoClock;

  @VisibleForTesting
  SqlRetryPolicy(
      boolean retryRateLimit,
      boolean retryTemporarilyUnavailable,
      long rateLimitBudgetMillis,
      long temporarilyUnavailableBudgetMillis,
      long customCodesBudgetMillis,
      Set<Integer> customCodes,
      long minWaitMillis,
      long maxWaitMillis,
      int maxRetries,
      LongSupplier nanoClock) {
    this.retryRateLimit = retryRateLimit;
    this.retryTemporarilyUnavailable = retryTemporarilyUnavailable;
    this.rateLimitBudgetMillis = rateLimitBudgetMillis;
    this.temporarilyUnavailableBudgetMillis = temporarilyUnavailableBudgetMillis;
    this.customCodesBudgetMillis = customCodesBudgetMillis;
    this.customCodes =
        customCodes == null ? Collections.emptySet() : Collections.unmodifiableSet(customCodes);
    this.minWaitMillis = minWaitMillis;
    this.maxWaitMillis = maxWaitMillis;
    this.maxRetries = maxRetries;
    this.nanoClock = nanoClock;
  }

  /** Maps the existing JDBC retry URL parameters onto the policy. */
  public static SqlRetryPolicy from(IDatabricksConnectionContext context) {
    return new SqlRetryPolicy(
        Boolean.TRUE.equals(context.shouldRetryRateLimitError()),
        Boolean.TRUE.equals(context.shouldRetryTemporarilyUnavailableError()),
        secondsToMillis(context.getRateLimitRetryTimeout()),
        secondsToMillis(context.getTemporarilyUnavailableRetryTimeout()),
        secondsToMillis(context.getApiRetryTimeout()),
        context.getApiRetriableHttpCodes() == null
            ? null
            : new HashSet<>(context.getApiRetriableHttpCodes()),
        DEFAULT_MIN_WAIT_MILLIS,
        DEFAULT_MAX_WAIT_MILLIS,
        DEFAULT_MAX_RETRIES,
        System::nanoTime);
  }

  /** Starts tracking one logical request; call before its first attempt. */
  public Attempts start(SqlRequestType type) {
    return new Attempts(type, nanoClock.getAsLong());
  }

  /**
   * Returns the wait in milliseconds before retrying a request that received {@code status}, or
   * {@link #STOP}. A non-stop result counts as one retry.
   */
  public long delayAfterStatus(Attempts attempts, int status, String retryAfter) {
    boolean hasRetryAfter = retryAfter != null;
    if (!isRetryableStatus(attempts.type, status, hasRetryAfter)) {
      return STOP;
    }
    boolean customCode = customCodes.contains(status);
    long budget =
        customCode
            ? customCodesBudgetMillis
            : status == 429 ? rateLimitBudgetMillis : temporarilyUnavailableBudgetMillis;
    // Server-directed retries and custom codes keep main's time-only budgets.
    boolean countCapped = !customCode && !hasRetryAfter;
    return nextDelay(attempts, budget, countCapped, retryAfter, "HTTP " + status);
  }

  /** Returns the wait before retrying a request that failed with {@code error}, or STOP. */
  public long delayAfterException(Attempts attempts, IOException error) {
    if (!isRetryableException(attempts.type, error)) {
      return STOP;
    }
    return nextDelay(
        attempts, temporarilyUnavailableBudgetMillis, true, null, error.getClass().getSimpleName());
  }

  public boolean isRetryableStatus(SqlRequestType type, int status, boolean hasRetryAfter) {
    if (status < 400) {
      return false;
    }
    // ApiRetriableHttpCodes add to the defaults for every request type.
    if (customCodes.contains(status)) {
      return true;
    }
    if ((status == 429 && !retryRateLimit) || (status == 503 && !retryTemporarilyUnavailable)) {
      return false;
    }
    if (type.isIdempotent()) {
      return !NON_RETRYABLE_STATUSES.contains(status);
    }
    // 429 means the request was not executed; 503 is ambiguous unless the server asks to retry.
    return status == 429 || (status == 503 && hasRetryAfter);
  }

  public boolean isRetryableException(SqlRequestType type, Throwable error) {
    if (error == null || isCertificateVerificationFailure(error) || isPermanentDnsFailure(error)) {
      return false;
    }
    if (isConnectFailure(error)) {
      return true;
    }
    if (!type.isIdempotent()) {
      return false;
    }
    // Interrupted or aborted I/O is not transient; read timeouts are.
    return !(error instanceof InterruptedIOException) || error instanceof SocketTimeoutException;
  }

  /** Wait before retry number {@code attempt} (1-based), including jitter. */
  @VisibleForTesting
  long backoffMillis(int attempt, String retryAfter) {
    long ceiling = Math.max(maxWaitMillis, minWaitMillis);
    Long retryAfterMillis = parseRetryAfterMillis(retryAfter);
    long base =
        retryAfterMillis != null
            ? Math.min(Math.max(retryAfterMillis, minWaitMillis), ceiling)
            : Math.min(exponentialMillis(attempt), ceiling);
    long low = Math.max(base * 5 / 100, 50L);
    long high = Math.max(base * 25 / 100, low + 1);
    return base + ThreadLocalRandom.current().nextLong(low, high + 1);
  }

  /** Parses Retry-After as delta seconds or an HTTP-date; returns null when unparseable. */
  @VisibleForTesting
  static Long parseRetryAfterMillis(String value) {
    if (value == null || value.trim().isEmpty()) {
      return null;
    }
    String trimmed = value.trim();
    try {
      long seconds = Long.parseLong(trimmed);
      if (seconds < 0) {
        return null;
      }
      return seconds > Long.MAX_VALUE / 1000 ? Long.MAX_VALUE : seconds * 1000;
    } catch (NumberFormatException ignored) {
      // Not delta-seconds; try HTTP-date.
    }
    try {
      ZonedDateTime date = ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME);
      return Math.max(0L, Duration.between(Instant.now(), date.toInstant()).toMillis());
    } catch (DateTimeParseException ignored) {
      return null;
    }
  }

  @VisibleForTesting
  static boolean isCertificateVerificationFailure(Throwable error) {
    Throwable cause = error;
    for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (cause instanceof CertificateException
          || cause instanceof CertPathValidatorException
          || cause instanceof CertPathBuilderException
          || cause instanceof SSLPeerUnverifiedException) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  @VisibleForTesting
  static boolean isPermanentDnsFailure(Throwable error) {
    Throwable cause = error;
    for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (cause instanceof UnknownHostException && cause.getMessage() != null) {
        String message = cause.getMessage().toLowerCase(Locale.ROOT);
        for (String marker : PERMANENT_DNS_MARKERS) {
          if (message.contains(marker)) {
            return true;
          }
        }
      }
      cause = cause.getCause();
    }
    return false;
  }

  /** Failures before the request reached the server: connect, TLS handshake, DNS, pool lease. */
  @VisibleForTesting
  static boolean isConnectFailure(Throwable error) {
    Throwable cause = error;
    for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (cause instanceof ConnectException
          || cause instanceof NoRouteToHostException
          || cause instanceof PortUnreachableException
          || cause instanceof ConnectTimeoutException
          || cause instanceof UnknownHostException
          || cause instanceof SSLHandshakeException) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  private long nextDelay(
      Attempts attempts,
      long budgetMillis,
      boolean countCapped,
      String retryAfter,
      String failure) {
    if (countCapped && attempts.retries >= maxRetries) {
      LOGGER.warn(
          "{} failed with {} after {} retries; retry limit reached",
          attempts.type,
          failure,
          attempts.retries);
      return STOP;
    }
    long wait = backoffMillis(attempts.retries + 1, retryAfter);
    long elapsed = (nanoClock.getAsLong() - attempts.startNanos) / 1_000_000L;
    if (elapsed + wait > budgetMillis) {
      LOGGER.warn(
          "{} failed with {} after {} retries in {} ms; retry timeout of {} ms reached",
          attempts.type,
          failure,
          attempts.retries,
          elapsed,
          budgetMillis);
      return STOP;
    }
    attempts.retries++;
    LOGGER.debug(
        "{} failed with {} (retry {}), retrying in {} ms",
        attempts.type,
        failure,
        attempts.retries,
        wait);
    return wait;
  }

  private long exponentialMillis(int attempt) {
    if (attempt >= 62) {
      return Long.MAX_VALUE;
    }
    long factor = 1L << Math.max(attempt, 0);
    return minWaitMillis > Long.MAX_VALUE / factor ? Long.MAX_VALUE : minWaitMillis * factor;
  }

  private static long secondsToMillis(int seconds) {
    return Math.max(seconds, 0) * 1000L;
  }

  /** Retry state of one logical request: its type, start time and retries so far. */
  public static final class Attempts {
    private final SqlRequestType type;
    private final long startNanos;
    private int retries;

    Attempts(SqlRequestType type, long startNanos) {
      this.type = type;
      this.startNanos = startNanos;
    }

    /** Starts tracking a request on the system clock, which {@link #from} policies use. */
    public static Attempts begin(SqlRequestType type) {
      return new Attempts(type, System.nanoTime());
    }

    public SqlRequestType type() {
      return type;
    }

    public int retries() {
      return retries;
    }
  }
}
