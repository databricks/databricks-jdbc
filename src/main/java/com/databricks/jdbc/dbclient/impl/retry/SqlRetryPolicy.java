package com.databricks.jdbc.dbclient.impl.retry;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.google.common.annotations.VisibleForTesting;
import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.PortUnreachableException;
import java.net.SocketException;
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
import javax.net.ssl.SSLException;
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

  // Best-effort cleanup fails within seconds during an outage.
  static final int CLEANUP_MAX_RETRIES = 2;
  static final long CLEANUP_MAX_WAIT_MILLIS = 2_000L;
  static final long CLEANUP_BUDGET_MILLIS = 5_000L;

  /** Strategy and limits shared by a group of request types. */
  public enum RetryClass {
    /** Idempotent requests: the full policy. */
    IDEMPOTENT,
    /**
     * Idempotent best-effort cleanup (close, cancel): at most {@link #CLEANUP_MAX_RETRIES} retries,
     * within {@link #CLEANUP_BUDGET_MILLIS} in total. Waits without {@code Retry-After} are capped
     * at {@link #CLEANUP_MAX_WAIT_MILLIS}; a {@code Retry-After} that does not fit stops retrying.
     */
    CLEANUP,
    /** Requests that may have run on the server: retried only when it is known they did not. */
    NON_IDEMPOTENT
  }

  private static final Set<Integer> NON_RETRYABLE_STATUSES =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(400, 401, 403, 404, 405, 409, 410, 411, 412, 413, 414, 415, 416)));
  // Resolver messages for a temporary lookup failure; any other unknown host is permanent.
  private static final List<String> TEMPORARY_DNS_MARKERS =
      Arrays.asList(
          "temporary failure",
          "temporary error",
          "try again",
          "timed out",
          "server failure",
          "servfail");
  // The peer closed the connection mid-handshake (JDK 11+ and JDK 8 wording). Such a handshake,
  // or one with an EOF cause, is a connect failure that non-idempotent requests may retry.
  private static final List<String> TRANSIENT_HANDSHAKE_MARKERS =
      Arrays.asList(
          "remote host terminated the handshake", "remote host closed connection during handshake");
  // The JDK reports a reset or closed connection under TLS as "SSLException: Connection reset".
  private static final List<String> PEER_CLOSED_TLS_MARKERS =
      Arrays.asList("connection reset", "broken pipe");
  private static final int MAX_CAUSE_DEPTH = 16;

  /** Failure classes with separate time budgets. */
  private enum BudgetClass {
    RATE_LIMIT,
    CUSTOM_CODES,
    TEMPORARILY_UNAVAILABLE
  }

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

  /**
   * Maps the existing JDBC retry URL parameters onto the policy. Build it once per client: the
   * values it reads are validated when the connection context is parsed ({@code
   * ValidationUtil.validateRetryParameters}), and the timeouts of disabled retries stay unread.
   */
  public static SqlRetryPolicy from(IDatabricksConnectionContext context) {
    boolean retryRateLimit = Boolean.TRUE.equals(context.shouldRetryRateLimitError());
    Set<Integer> customCodes = context.getApiRetriableHttpCodes();
    boolean hasCustomCodes = customCodes != null && !customCodes.isEmpty();
    return new SqlRetryPolicy(
        retryRateLimit,
        Boolean.TRUE.equals(context.shouldRetryTemporarilyUnavailableError()),
        retryRateLimit ? secondsToMillis(context.getRateLimitRetryTimeout()) : 0L,
        secondsToMillis(context.getTemporarilyUnavailableRetryTimeout()),
        hasCustomCodes ? secondsToMillis(context.getApiRetryTimeout()) : 0L,
        hasCustomCodes ? new HashSet<>(customCodes) : null,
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
    Long retryAfterMillis = parseRetryAfterMillis(retryAfter);
    boolean hasRetryAfter = retryAfterMillis != null;
    if (!isRetryableStatus(attempts.type, status, hasRetryAfter)) {
      return STOP;
    }
    boolean customCode = customCodes.contains(status);
    BudgetClass budgetClass =
        customCode
            ? BudgetClass.CUSTOM_CODES
            : status == 429 ? BudgetClass.RATE_LIMIT : BudgetClass.TEMPORARILY_UNAVAILABLE;
    // Server-directed 429/503 retries and custom codes keep main's time-only budgets.
    boolean countCapped = !customCode && !(hasRetryAfter && (status == 429 || status == 503));
    return nextDelay(attempts, budgetClass, countCapped, retryAfterMillis, "HTTP " + status);
  }

  /** Returns the wait before retrying a request that failed with {@code error}, or STOP. */
  public long delayAfterException(Attempts attempts, IOException error) {
    if (!isRetryableException(attempts.type, error)) {
      return STOP;
    }
    return nextDelay(
        attempts,
        BudgetClass.TEMPORARILY_UNAVAILABLE,
        true,
        null,
        error.getClass().getSimpleName());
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
    if (error == null
        || isCertificateVerificationFailure(error)
        || isPermanentDnsFailure(error)
        || isPermanentTlsFailure(error)) {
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
    return backoffMillis(attempt, parseRetryAfterMillis(retryAfter), maxWaitMillis);
  }

  private long backoffMillis(int attempt, Long retryAfterMillis, long maxWait) {
    long ceiling = Math.max(maxWait, minWaitMillis);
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

  /**
   * An unknown host is permanent unless the resolver reports a temporary failure. The JDK's
   * negative cache rethrows it with only the host name, and resolver wording varies by platform.
   */
  @VisibleForTesting
  static boolean isPermanentDnsFailure(Throwable error) {
    Throwable cause = error;
    for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (cause instanceof UnknownHostException) {
        String message =
            cause.getMessage() == null ? "" : cause.getMessage().toLowerCase(Locale.ROOT);
        for (String marker : TEMPORARY_DNS_MARKERS) {
          if (message.contains(marker)) {
            return false;
          }
        }
        return true;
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
          || (cause instanceof SSLHandshakeException && isPeerClosedHandshake(cause))) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  /**
   * A TLS error the peer did not cause by closing the connection is permanent: a fatal alert, no
   * common protocol, or TLS to a plaintext port ("Unsupported or unrecognized SSL message").
   */
  @VisibleForTesting
  static boolean isPermanentTlsFailure(Throwable error) {
    Throwable cause = error;
    for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (cause instanceof SSLException) {
        return !isPeerClosedHandshake(cause) && !isPeerClosedTls(cause);
      }
      cause = cause.getCause();
    }
    return false;
  }

  private static boolean isPeerClosedHandshake(Throwable handshakeFailure) {
    return hasMarker(handshakeFailure, TRANSIENT_HANDSHAKE_MARKERS)
        || hasCause(handshakeFailure, EOFException.class);
  }

  /** A reset or closed connection under TLS; retried like other I/O errors. */
  private static boolean isPeerClosedTls(Throwable tlsFailure) {
    return hasMarker(tlsFailure, PEER_CLOSED_TLS_MARKERS)
        || hasCause(tlsFailure, SocketException.class);
  }

  private static boolean hasMarker(Throwable error, List<String> markers) {
    String message = error.getMessage() == null ? "" : error.getMessage().toLowerCase(Locale.ROOT);
    for (String marker : markers) {
      if (message.contains(marker)) {
        return true;
      }
    }
    return false;
  }

  private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
    Throwable cause = error.getCause();
    for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (type.isInstance(cause)) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  /**
   * Charges the failed attempt's duration and the next wait to its budget class (main charged only
   * the waits) and returns the next wait if it still fits that class's budget.
   */
  private long nextDelay(
      Attempts attempts,
      BudgetClass budgetClass,
      boolean countCapped,
      Long retryAfterMillis,
      String failure) {
    boolean cleanup = attempts.type.retryClass() == RetryClass.CLEANUP;
    if ((countCapped && attempts.cappedRetries >= maxRetries)
        || (cleanup && attempts.retries >= CLEANUP_MAX_RETRIES)) {
      LOGGER.warn(
          "{} failed with {} after {} retries; retry limit reached",
          attempts.type,
          failure,
          attempts.retries);
      return STOP;
    }
    long now = nanoClock.getAsLong();
    long attemptMillis = Math.max(0L, (now - attempts.attemptStartNanos) / 1_000_000L);
    long spent = attempts.spentMillis[budgetClass.ordinal()] + attemptMillis;
    long budgetMillis = budgetMillis(budgetClass);
    // Cleanup never resends before a server's Retry-After; the budget check below stops instead.
    long wait =
        backoffMillis(
            attempts.retries + 1,
            retryAfterMillis,
            cleanup && retryAfterMillis == null
                ? Math.min(CLEANUP_MAX_WAIT_MILLIS, maxWaitMillis)
                : maxWaitMillis);
    if (cleanup) {
      long total = attempts.totalSpentMillis() + attemptMillis;
      if (total + wait > CLEANUP_BUDGET_MILLIS) {
        LOGGER.warn(
            "{} failed with {} after {} retries; {} ms spent of the {} ms cleanup retry budget",
            attempts.type,
            failure,
            attempts.retries,
            total,
            CLEANUP_BUDGET_MILLIS);
        return STOP;
      }
    }
    if (spent + wait > budgetMillis) {
      LOGGER.warn(
          "{} failed with {} after {} retries; {} ms spent of its {} ms retry timeout",
          attempts.type,
          failure,
          attempts.retries,
          spent,
          budgetMillis);
      return STOP;
    }
    attempts.spentMillis[budgetClass.ordinal()] = spent + wait;
    attempts.attemptStartNanos = now + wait * 1_000_000L;
    attempts.retries++;
    if (countCapped) {
      attempts.cappedRetries++;
    }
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

  private long budgetMillis(BudgetClass budgetClass) {
    switch (budgetClass) {
      case RATE_LIMIT:
        return rateLimitBudgetMillis;
      case CUSTOM_CODES:
        return customCodesBudgetMillis;
      default:
        return temporarilyUnavailableBudgetMillis;
    }
  }

  private static long secondsToMillis(int seconds) {
    return Math.max(seconds, 0) * 1000L;
  }

  /** Retry state of one logical request: its type, retries and time spent per budget class. */
  public static final class Attempts {
    private final SqlRequestType type;
    private final long[] spentMillis = new long[BudgetClass.values().length];
    private long attemptStartNanos;
    private int retries;
    // Retries that count toward the cap: all but custom codes and 429/503 with Retry-After.
    private int cappedRetries;

    Attempts(SqlRequestType type, long startNanos) {
      this.type = type;
      this.attemptStartNanos = startNanos;
    }

    /** Starts tracking a request on the system clock, which {@link #from} policies use. */
    public static Attempts begin(SqlRequestType type) {
      return new Attempts(type, System.nanoTime());
    }

    public SqlRequestType type() {
      return type;
    }

    private long totalSpentMillis() {
      long total = 0;
      for (long spent : spentMillis) {
        total += spent;
      }
      return total;
    }

    public int retries() {
      return retries;
    }
  }
}
