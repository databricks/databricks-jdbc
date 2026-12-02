package com.databricks.jdbc.dbclient.impl.retry;

import static com.databricks.jdbc.TestConstants.WAREHOUSE_JDBC_URL;
import static com.databricks.jdbc.dbclient.impl.retry.SqlRequestType.EXECUTE_STATEMENT;
import static com.databricks.jdbc.dbclient.impl.retry.SqlRequestType.FETCH_RESULTS;
import static com.databricks.jdbc.dbclient.impl.retry.SqlRequestType.GET_OPERATION_STATUS;
import static com.databricks.jdbc.dbclient.impl.retry.SqlRequestType.OPEN_SESSION;
import static com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy.STOP;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.databricks.jdbc.api.impl.DatabricksConnectionContextFactory;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy.RetryClass;
import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.NoRouteToHostException;
import java.net.PortUnreachableException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertificateException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import org.apache.http.HttpHost;
import org.apache.http.NoHttpResponseException;
import org.apache.http.conn.ConnectTimeoutException;
import org.apache.http.conn.ConnectionPoolTimeoutException;
import org.apache.http.conn.HttpHostConnectException;
import org.apache.http.impl.execchain.RequestAbortedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class SqlRetryPolicyTest {
  private final AtomicLong clock = new AtomicLong();

  private SqlRetryPolicy policy() {
    return policy(true, true, 120, 900, 300, Collections.emptySet());
  }

  private SqlRetryPolicy policy(
      boolean rateLimitRetry,
      boolean unavailableRetry,
      int rateLimitSeconds,
      int unavailableSeconds,
      int customSeconds,
      Set<Integer> customCodes) {
    return new SqlRetryPolicy(
        rateLimitRetry,
        unavailableRetry,
        rateLimitSeconds * 1000L,
        unavailableSeconds * 1000L,
        customSeconds * 1000L,
        new HashSet<>(customCodes),
        1_000,
        60_000,
        5,
        clock::get);
  }

  private void advance(long millis) {
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
  }

  // status, idempotent without / with Retry-After, non-idempotent without / with Retry-After
  @ParameterizedTest(name = "HTTP {0}")
  @CsvSource({
    "200, false, false, false, false",
    "204, false, false, false, false",
    "302, false, false, false, false",
    "400, false, false, false, false",
    "401, false, false, false, false",
    "403, false, false, false, false",
    "404, false, false, false, false",
    "405, false, false, false, false",
    "409, false, false, false, false",
    "410, false, false, false, false",
    "411, false, false, false, false",
    "412, false, false, false, false",
    "413, false, false, false, false",
    "414, false, false, false, false",
    "415, false, false, false, false",
    "416, false, false, false, false",
    "408, true, true, false, false",
    "418, true, true, false, false",
    "429, true, true, true, true",
    "500, true, true, false, false",
    "501, true, true, false, false",
    "502, true, true, false, false",
    "503, true, true, false, true",
    "504, true, true, false, false"
  })
  void statusDecisionsFollowTheIdempotencyStrategy(
      int status, boolean idempotent, boolean idempotentRa, boolean nonIdem, boolean nonIdemRa) {
    SqlRetryPolicy policy = policy();
    assertEquals(idempotent, policy.isRetryableStatus(OPEN_SESSION, status, false));
    assertEquals(idempotentRa, policy.isRetryableStatus(OPEN_SESSION, status, true));
    assertEquals(nonIdem, policy.isRetryableStatus(EXECUTE_STATEMENT, status, false));
    assertEquals(nonIdemRa, policy.isRetryableStatus(EXECUTE_STATEMENT, status, true));
    assertEquals(nonIdem, policy.isRetryableStatus(FETCH_RESULTS, status, false));
    assertEquals(nonIdemRa, policy.isRetryableStatus(FETCH_RESULTS, status, true));
  }

  @Test
  void disabledRateLimitAndUnavailableRetriesApplyToEveryRequestType() {
    SqlRetryPolicy policy = policy(false, false, 120, 900, 300, Collections.emptySet());
    for (SqlRequestType type : SqlRequestType.values()) {
      assertFalse(policy.isRetryableStatus(type, 429, true), "" + type);
      assertFalse(policy.isRetryableStatus(type, 503, true), "" + type);
    }
    assertTrue(policy.isRetryableStatus(OPEN_SESSION, 502, false));
  }

  @Test
  void customCodesAddToTheDefaultsForEveryRequestType() {
    SqlRetryPolicy policy = policy(true, false, 120, 900, 300, Set.of(500, 404, 503));
    for (SqlRequestType type : SqlRequestType.values()) {
      assertTrue(policy.isRetryableStatus(type, 500, false), "" + type);
      assertTrue(policy.isRetryableStatus(type, 404, false), "" + type);
      // A custom code is retried even when its flag is off, as on main.
      assertTrue(policy.isRetryableStatus(type, 503, false), "" + type);
    }
    assertTrue(policy.isRetryableStatus(OPEN_SESSION, 502, false), "defaults still apply");
    assertFalse(policy.isRetryableStatus(EXECUTE_STATEMENT, 502, false));
  }

  static Stream<Arguments> networkErrors() throws Exception {
    return Stream.of(
        // error, idempotent retryable, non-idempotent retryable
        Arguments.of(new ConnectException("Connection refused"), true, true),
        Arguments.of(
            new HttpHostConnectException(
                new ConnectException("Connection refused"),
                new HttpHost("localhost", 1),
                InetAddress.getLoopbackAddress()),
            true,
            true),
        Arguments.of(new NoRouteToHostException("No route to host"), true, true),
        Arguments.of(new PortUnreachableException("unreachable"), true, true),
        Arguments.of(new ConnectTimeoutException("connect timed out"), true, true),
        Arguments.of(new ConnectionPoolTimeoutException("pool lease timed out"), true, true),
        Arguments.of(
            new UnknownHostException("host: Temporary failure in name resolution"), true, true),
        Arguments.of(
            new UnknownHostException("failed to lookup address information: Try again"),
            true,
            true),
        Arguments.of(
            new UnknownHostException(
                "This is usually a temporary error during hostname resolution"),
            true,
            true),
        // The server closed the connection mid-handshake.
        Arguments.of(
            withCause(
                new SSLHandshakeException("Remote host terminated the handshake"),
                new EOFException("SSL peer shut down incorrectly")),
            true,
            true),
        Arguments.of(
            new SSLHandshakeException("Remote host closed connection during handshake"),
            true,
            true),
        Arguments.of(
            withCause(new SSLHandshakeException("handshake failed"), new EOFException()),
            true,
            true),
        // Locally raised or fatal-alert handshake failures are configuration errors.
        Arguments.of(
            new SSLHandshakeException(
                "No appropriate protocol (protocol is disabled or cipher suites are inappropriate)"),
            false,
            false),
        Arguments.of(
            new SSLHandshakeException("Received fatal alert: handshake_failure"), false, false),
        Arguments.of(
            new SSLHandshakeException("Received fatal alert: protocol_version"), false, false),
        Arguments.of(
            withCause(
                new IOException("TLS setup failed"),
                new SSLHandshakeException("Received fatal alert: handshake_failure")),
            false,
            false),
        Arguments.of(new SocketTimeoutException("Read timed out"), true, false),
        Arguments.of(
            new NoHttpResponseException("The target server failed to respond"), true, false),
        Arguments.of(new SocketException("Connection reset"), true, false),
        Arguments.of(new SSLException("Connection reset"), true, false),
        Arguments.of(new IOException("stream closed"), true, false),
        // Certificate verification failures never recover.
        Arguments.of(
            withCause(
                new SSLHandshakeException("PKIX path building failed"),
                new CertificateException("unable to find valid certification path")),
            false,
            false),
        Arguments.of(
            withCause(
                new SSLHandshakeException("revoked"), new CertPathValidatorException("revoked")),
            false,
            false),
        Arguments.of(
            new SSLPeerUnverifiedException("Certificate for <h> doesn't match"), false, false),
        // Permanent DNS failures never recover.
        Arguments.of(
            new UnknownHostException("bogus.invalid: Name or service not known"), false, false),
        Arguments.of(
            new UnknownHostException("nodename nor servname provided, or not known"), false, false),
        Arguments.of(new UnknownHostException("No such host is known (bogus)"), false, false),
        // The JDK negative cache rethrows the failure with only the host name.
        Arguments.of(new UnknownHostException("no-such-host.invalid"), false, false),
        Arguments.of(new UnknownHostException(), false, false),
        // musl (Alpine) wording.
        Arguments.of(
            new UnknownHostException("typo.cloud.databricks.com: Name does not resolve"),
            false,
            false),
        Arguments.of(
            withCause(new IOException("lookup failed"), new UnknownHostException("NXDOMAIN")),
            false,
            false),
        // Interrupted or aborted I/O is not transient.
        Arguments.of(new InterruptedIOException("interrupted"), false, false),
        Arguments.of(new RequestAbortedException("Request aborted"), false, false));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("networkErrors")
  void networkErrorsAreClassifiedByWhetherTheRequestReachedTheServer(
      IOException error, boolean idempotent, boolean nonIdempotent) {
    SqlRetryPolicy policy = policy();
    assertEquals(idempotent, policy.isRetryableException(GET_OPERATION_STATUS, error));
    assertEquals(nonIdempotent, policy.isRetryableException(EXECUTE_STATEMENT, error));
    assertEquals(nonIdempotent, policy.isRetryableException(FETCH_RESULTS, error));
  }

  private static <T extends Throwable> T withCause(T error, Throwable cause) {
    error.initCause(cause);
    return error;
  }

  @Test
  void exponentialBackoffDoublesFromTwiceTheMinimumWaitWithProportionalJitter() {
    SqlRetryPolicy policy = policy();
    for (int attempt = 1; attempt <= 5; attempt++) {
      long base = 1000L << attempt;
      for (int sample = 0; sample < 200; sample++) {
        long wait = policy.backoffMillis(attempt, null);
        assertTrue(wait >= base + base * 5 / 100 && wait <= base + base * 25 / 100, "" + wait);
      }
    }
  }

  @Test
  void backoffIsCappedAtTheMaximumWait() {
    SqlRetryPolicy policy = policy();
    for (int attempt : new int[] {6, 10, 40, 62, 100, Integer.MAX_VALUE}) {
      long wait = policy.backoffMillis(attempt, null);
      assertTrue(wait >= 63_000 && wait <= 75_000, attempt + " -> " + wait);
    }
  }

  @Test
  void retryAfterIsHonoredAndClampedToTheWaitBounds() {
    SqlRetryPolicy policy = policy();
    for (int sample = 0; sample < 100; sample++) {
      long fiveSeconds = policy.backoffMillis(3, "5");
      assertTrue(fiveSeconds >= 5_250 && fiveSeconds <= 6_250, "" + fiveSeconds);
      long zero = policy.backoffMillis(3, "0");
      assertTrue(zero >= 1_050 && zero <= 1_250, "clamped up to min_wait: " + zero);
      long large = policy.backoffMillis(1, "120");
      assertTrue(large >= 63_000 && large <= 75_000, "clamped down to max_wait: " + large);
    }
  }

  @Test
  void retryAfterAcceptsAnHttpDate() {
    SqlRetryPolicy policy = policy();
    String future =
        ZonedDateTime.now().plusSeconds(30).format(DateTimeFormatter.RFC_1123_DATE_TIME);
    long wait = policy.backoffMillis(1, future);
    assertTrue(wait >= 28_000 * 105 / 100 && wait <= 30_000 * 125 / 100, "" + wait);
    String past = ZonedDateTime.now().minusSeconds(60).format(DateTimeFormatter.RFC_1123_DATE_TIME);
    long pastWait = policy.backoffMillis(1, past);
    assertTrue(pastWait >= 1_050 && pastWait <= 1_250, "past date is clamped: " + pastWait);
  }

  @Test
  void unparseableRetryAfterFallsBackToExponentialBackoff() {
    long wait = policy().backoffMillis(1, "soon");
    assertTrue(wait >= 2_100 && wait <= 2_500, "" + wait);
  }

  @Test
  void parseRetryAfter() {
    assertEquals(120_000L, SqlRetryPolicy.parseRetryAfterMillis("120"));
    assertEquals(5_000L, SqlRetryPolicy.parseRetryAfterMillis(" 5 "));
    assertEquals(0L, SqlRetryPolicy.parseRetryAfterMillis("0"));
    assertEquals(0L, SqlRetryPolicy.parseRetryAfterMillis("Wed, 21 Oct 2015 07:28:00 GMT"));
    assertNull(SqlRetryPolicy.parseRetryAfterMillis("-1"));
    assertNull(SqlRetryPolicy.parseRetryAfterMillis(""));
    assertNull(SqlRetryPolicy.parseRetryAfterMillis(null));
    assertNull(SqlRetryPolicy.parseRetryAfterMillis("not-a-number"));
    assertNull(SqlRetryPolicy.parseRetryAfterMillis("99999999999999999999"));
  }

  @Test
  void jitterIsAtLeastFiftyMilliseconds() {
    SqlRetryPolicy policy =
        new SqlRetryPolicy(
            true, true, 1000, 1000, 1000, Collections.emptySet(), 10, 60_000, 5, clock::get);
    for (int sample = 0; sample < 100; sample++) {
      long wait = policy.backoffMillis(1, null);
      assertTrue(wait >= 70 && wait <= 71, "" + wait);
    }
  }

  @Test
  void maximumWaitBelowMinimumIsRaisedToTheMinimum() {
    SqlRetryPolicy policy =
        new SqlRetryPolicy(
            true, true, 1000, 1000, 1000, Collections.emptySet(), 3_000, 1_000, 5, clock::get);
    assertTrue(policy.backoffMillis(1, "5") >= 3_000);
    assertTrue(policy.backoffMillis(1, null) >= 3_000);
  }

  @Test
  void headerlessRetriesStopAfterMaxRetries() {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    for (int retry = 1; retry <= 5; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(attempts, 502, null), "retry " + retry);
    }
    assertEquals(STOP, policy.delayAfterStatus(attempts, 502, null));
    assertEquals(5, attempts.retries());

    SqlRetryPolicy.Attempts network = policy.start(OPEN_SESSION);
    for (int retry = 1; retry <= 5; retry++) {
      assertNotEquals(STOP, policy.delayAfterException(network, new ConnectException()));
    }
    assertEquals(STOP, policy.delayAfterException(network, new ConnectException()));
  }

  @Test
  void serverDirectedRetriesAndCustomCodesAreBoundedOnlyByTime() {
    SqlRetryPolicy policy = policy(true, true, 120, 900, 3600, Set.of(500));
    SqlRetryPolicy.Attempts unavailable = policy.start(OPEN_SESSION);
    SqlRetryPolicy.Attempts custom = policy.start(EXECUTE_STATEMENT);
    for (int retry = 1; retry <= 20; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(unavailable, 503, "1"), "retry " + retry);
      assertNotEquals(STOP, policy.delayAfterStatus(custom, 500, null), "retry " + retry);
    }
    // Server-directed and custom-code retries do not use up the cap for header-less failures.
    for (int retry = 1; retry <= 5; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(unavailable, 502, null), "retry " + retry);
      assertNotEquals(STOP, policy.delayAfterException(custom, new ConnectException()));
    }
    assertEquals(STOP, policy.delayAfterStatus(unavailable, 502, null));
    assertEquals(STOP, policy.delayAfterException(custom, new ConnectException()));
    assertEquals(25, unavailable.retries());
  }

  @Test
  void otherStatusesWithRetryAfterStayCapped() {
    SqlRetryPolicy policy = policy();
    for (int status : new int[] {500, 502, 504}) {
      SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
      for (int retry = 1; retry <= 5; retry++) {
        assertNotEquals(STOP, policy.delayAfterStatus(attempts, status, "1"), status + " " + retry);
      }
      assertEquals(STOP, policy.delayAfterStatus(attempts, status, "1"), "HTTP " + status);
    }
  }

  @Test
  void onlyAParseableRetryAfterCountsAsServerDirected() {
    SqlRetryPolicy policy = policy();
    for (String invalid : new String[] {"", " ", "soon", "-1"}) {
      assertEquals(
          STOP,
          policy.delayAfterStatus(policy.start(EXECUTE_STATEMENT), 503, invalid),
          "'" + invalid + "'");
      SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
      for (int retry = 1; retry <= 5; retry++) {
        assertNotEquals(STOP, policy.delayAfterStatus(attempts, 502, invalid));
      }
      assertEquals(STOP, policy.delayAfterStatus(attempts, 502, invalid), "still capped");
    }
    assertNotEquals(STOP, policy.delayAfterStatus(policy.start(EXECUTE_STATEMENT), 503, "0"));
  }

  @Test
  void attemptTimeCountsTowardTheBudget() {
    SqlRetryPolicy policy = policy(true, true, 120, 5, 300, Collections.emptySet());
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    advance(4_000); // the first attempt itself took 4 s
    assertEquals(STOP, policy.delayAfterStatus(attempts, 502, null));
    assertEquals(0, attempts.retries());
  }

  @Test
  void eachBudgetCountsOnlyTimeSpentOnItsFailureClass() {
    // A warehouse cold start (503 + Retry-After) followed by rate limiting on the same request.
    SqlRetryPolicy policy = policy(true, true, 120, 900, 300, Set.of(500));
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    for (int retry = 1; retry <= 3; retry++) {
      long delay = policy.delayAfterStatus(attempts, 503, "60");
      assertNotEquals(STOP, delay);
      advance(delay + 100);
    }
    long rateLimited = policy.delayAfterStatus(attempts, 429, "1");
    assertNotEquals(STOP, rateLimited, "429 has its own 120 s budget");
    advance(rateLimited + 100);
    assertNotEquals(STOP, policy.delayAfterStatus(attempts, 500, "1"), "custom codes too");
  }

  @Test
  void aClassStopsWhenItsOwnTimeIsSpent() {
    SqlRetryPolicy policy = policy(true, true, 5, 900, 300, Collections.emptySet());
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    long delay = policy.delayAfterStatus(attempts, 429, "3");
    assertNotEquals(STOP, delay);
    advance(delay + 100);
    // 503 time does not count against the 5 s rate-limit budget, but 429 time does.
    delay = policy.delayAfterStatus(attempts, 503, "30");
    assertNotEquals(STOP, delay);
    advance(delay + 100);
    assertEquals(STOP, policy.delayAfterStatus(attempts, 429, "3"));
  }

  @Test
  void longerTemporarilyUnavailableBudgetAllowsMoreRetries() {
    for (int status : new int[] {502, 503, 504}) {
      assertEquals(0, retriesWithin(policy(true, true, 120, 1, 300, Set.of()), status), status);
      assertEquals(1, retriesWithin(policy(true, true, 120, 5, 300, Set.of()), status), status);
      assertEquals(2, retriesWithin(policy(true, true, 120, 10, 300, Set.of()), status), status);
    }
  }

  @Test
  void rateLimitUsesItsOwnBudget() {
    assertEquals(0, retriesWithin(policy(true, true, 1, 900, 300, Set.of()), 429));
    assertEquals(1, retriesWithin(policy(true, true, 5, 900, 300, Set.of()), 429));
    // A long rate-limit budget does not extend other statuses.
    assertEquals(0, retriesWithin(policy(true, true, 900, 1, 300, Set.of()), 504));
  }

  @Test
  void customCodesUseTheApiRetryBudget() {
    assertEquals(0, retriesWithin(policy(true, true, 900, 900, 1, Set.of(500)), 500));
    assertEquals(1, retriesWithin(policy(true, true, 900, 900, 5, Set.of(500)), 500));
  }

  @Test
  void nonRetryableFailuresStopWithoutCountingARetry() {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(EXECUTE_STATEMENT);
    assertEquals(STOP, policy.delayAfterStatus(attempts, 503, null));
    assertEquals(STOP, policy.delayAfterStatus(attempts, 500, "1"));
    assertEquals(STOP, policy.delayAfterException(attempts, new SocketTimeoutException()));
    assertEquals(0, attempts.retries());
  }

  static Stream<SqlRequestType> cleanupTypes() {
    return Stream.of(SqlRequestType.values()).filter(t -> t.retryClass() == RetryClass.CLEANUP);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("cleanupTypes")
  void cleanupRetriesAtMostTwiceWithinItsShortBudget(SqlRequestType type) {
    for (String retryAfter : new String[] {null, "1"}) {
      SqlRetryPolicy policy = policy();
      SqlRetryPolicy.Attempts attempts = policy.start(type);
      long totalWait = 0;
      long delay;
      while ((delay = policy.delayAfterStatus(attempts, 503, retryAfter)) != STOP) {
        assertTrue(delay <= 2_500, type + " wait is capped at 2 s plus jitter: " + delay);
        totalWait += delay;
        advance(delay + 20);
      }
      assertTrue(
          attempts.retries() >= 1 && attempts.retries() <= 2, type + " " + attempts.retries());
      assertTrue(totalWait <= 5_000, type + " total wait " + totalWait);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("cleanupTypes")
  void cleanupWaitsOutARetryAfterThatFitsItsBudget(SqlRequestType type) {
    for (int status : new int[] {429, 503}) {
      SqlRetryPolicy policy = policy();
      SqlRetryPolicy.Attempts attempts = policy.start(type);
      long delay = policy.delayAfterStatus(attempts, status, "3");
      assertTrue(delay >= 3_000 && delay <= 3_750, type + " waits the full 3 s: " + delay);
      advance(delay + 20);
      // A second 3 s wait would exceed 5 s; stop instead of resending early.
      assertEquals(STOP, policy.delayAfterStatus(attempts, status, "3"));

      for (String tooLong : new String[] {"5", "10", "30"}) {
        SqlRetryPolicy.Attempts fresh = policy.start(type);
        assertEquals(STOP, policy.delayAfterStatus(fresh, status, tooLong), type + " " + tooLong);
        assertEquals(0, fresh.retries());
      }
    }
  }

  @Test
  void cleanupCapCoversCustomCodesAndNetworkErrors() {
    SqlRetryPolicy policy = policy(true, true, 120, 900, 300, Set.of(500));
    SqlRetryPolicy.Attempts custom = policy.start(SqlRequestType.CLOSE_OPERATION);
    SqlRetryPolicy.Attempts network = policy.start(SqlRequestType.CLOSE_SESSION);
    for (int retry = 1; retry <= 2; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(custom, 500, null), "retry " + retry);
      assertNotEquals(STOP, policy.delayAfterException(network, new ConnectException()));
    }
    assertEquals(STOP, policy.delayAfterStatus(custom, 500, null));
    assertEquals(STOP, policy.delayAfterException(network, new ConnectException()));
  }

  @Test
  void slowCleanupAttemptsUseUpTheBudget() {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(SqlRequestType.CANCEL_STATEMENT);
    advance(3_500); // the first attempt took 3.5 s, so no 2 s wait fits in 5 s
    assertEquals(STOP, policy.delayAfterStatus(attempts, 503, null));
  }

  @Test
  void statusPollsKeepTheFullPolicy() {
    SqlRetryPolicy policy = policy();
    for (SqlRequestType type :
        new SqlRequestType[] {GET_OPERATION_STATUS, SqlRequestType.GET_STATEMENT_STATUS}) {
      SqlRetryPolicy.Attempts attempts = policy.start(type);
      for (int retry = 1; retry <= 5; retry++) {
        assertNotEquals(STOP, policy.delayAfterStatus(attempts, 503, null), type + " " + retry);
      }
      assertEquals(STOP, policy.delayAfterStatus(attempts, 503, null));
      assertEquals(5, attempts.retries());
    }
  }

  /** Retries made for a persistent status, advancing the clock by each wait. */
  private int retriesWithin(SqlRetryPolicy policy, int status) {
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    long delay;
    while ((delay = policy.delayAfterStatus(attempts, status, null)) != STOP) {
      advance(delay);
    }
    return attempts.retries();
  }

  @Test
  void existingUrlParametersMapOntoThePolicy() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContextFactory.create(
            WAREHOUSE_JDBC_URL
                + ";RateLimitRetry=0;TemporarilyUnavailableRetryTimeout=1"
                + ";ApiRetriableHttpCodes=500,418;ApiRetryTimeout=900",
            new Properties());
    SqlRetryPolicy policy = SqlRetryPolicy.from(context);
    assertFalse(policy.isRetryableStatus(OPEN_SESSION, 429, true), "RateLimitRetry=0");
    assertTrue(policy.isRetryableStatus(EXECUTE_STATEMENT, 418, false), "custom code");
    assertTrue(policy.isRetryableStatus(EXECUTE_STATEMENT, 503, true), "default flag");
    // A 1 s TemporarilyUnavailableRetryTimeout cannot fit the first 2 s backoff.
    assertEquals(STOP, policy.delayAfterStatus(policy.start(OPEN_SESSION), 502, null));
    assertNotEquals(STOP, policy.delayAfterStatus(policy.start(EXECUTE_STATEMENT), 500, null));

    SqlRetryPolicy defaults =
        SqlRetryPolicy.from(
            DatabricksConnectionContextFactory.create(WAREHOUSE_JDBC_URL, new Properties()));
    assertTrue(defaults.isRetryableStatus(OPEN_SESSION, 429, false));
    assertFalse(defaults.isRetryableStatus(EXECUTE_STATEMENT, 500, false));
    assertNotEquals(STOP, defaults.delayAfterStatus(defaults.start(OPEN_SESSION), 502, null));
  }
}
