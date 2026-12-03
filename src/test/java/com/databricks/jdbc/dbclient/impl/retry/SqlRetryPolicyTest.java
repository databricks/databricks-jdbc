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
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertificateException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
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
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class SqlRetryPolicyTest {
  private static final Set<Integer> CLIENT_ERROR_STATUSES =
      Set.of(400, 401, 403, 404, 405, 409, 410, 411, 412, 413, 414, 415, 416);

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

  static Stream<Integer> errorStatuses() {
    return IntStream.rangeClosed(400, 599).boxed();
  }

  @ParameterizedTest(name = "HTTP {0}")
  @MethodSource("errorStatuses")
  void idempotentRequestsRetryEveryErrorStatusExceptTheClientErrorSet(int status) {
    SqlRetryPolicy policy = policy();
    boolean retryable = !CLIENT_ERROR_STATUSES.contains(status);
    assertEquals(retryable, policy.isRetryableStatus(OPEN_SESSION, status, false));
    assertEquals(retryable, policy.isRetryableStatus(OPEN_SESSION, status, true));
  }

  static Stream<Arguments> nonIdempotentStatusCases() {
    return Stream.of(EXECUTE_STATEMENT, FETCH_RESULTS)
        .flatMap(type -> errorStatuses().map(status -> Arguments.of(type, status)));
  }

  @ParameterizedTest(name = "{0}, HTTP {1}")
  @MethodSource("nonIdempotentStatusCases")
  void nonIdempotentRequestsRetryOnlyRateLimitsAndServerDirectedUnavailable(
      SqlRequestType type, int status) {
    SqlRetryPolicy policy = policy();
    assertEquals(status == 429, policy.isRetryableStatus(type, status, false), "" + status);
    assertEquals(
        status == 429 || status == 503, policy.isRetryableStatus(type, status, true), "" + status);
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(SqlRequestType.class)
  void disabledRateLimitAndUnavailableRetriesApplyToEveryRequestType(SqlRequestType type) {
    SqlRetryPolicy policy = policy(false, false, 120, 900, 300, Collections.emptySet());
    assertFalse(policy.isRetryableStatus(type, 429, true), "" + type);
    assertFalse(policy.isRetryableStatus(type, 503, true), "" + type);
    assertFalse(policy.isRetryableStatus(type, 429, false), "" + type);
    assertFalse(policy.isRetryableStatus(type, 503, false), "" + type);
  }

  @Test
  void disabledRetryFlagsLeaveOtherGatewayErrorsRetryable() {
    SqlRetryPolicy policy = policy(false, false, 120, 900, 300, Collections.emptySet());
    assertTrue(policy.isRetryableStatus(OPEN_SESSION, 502, false));
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(SqlRequestType.class)
  void customCodesAddToTheDefaultsForEveryRequestType(SqlRequestType type) {
    SqlRetryPolicy policy = policy(true, false, 120, 900, 300, Set.of(500, 404, 503));
    assertTrue(policy.isRetryableStatus(type, 500, false), "" + type);
    assertTrue(policy.isRetryableStatus(type, 404, false), "" + type);
    // A custom code is retried even when its flag is off, as on main.
    assertTrue(policy.isRetryableStatus(type, 503, false), "" + type);
  }

  @Test
  void customCodesDoNotChangeTheDefaultsOfOtherStatuses() {
    SqlRetryPolicy policy = policy(true, false, 120, 900, 300, Set.of(500, 404, 503));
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
        // A reset or closed connection under TLS is retried like other request I/O errors.
        Arguments.of(new SSLException("Connection reset"), true, false),
        Arguments.of(new SSLException("Broken pipe"), true, false),
        // A handshake reset is retried like a TLS reset, not as a connect failure.
        Arguments.of(
            withCause(
                new SSLHandshakeException("Connection reset"),
                new SocketException("Connection reset")),
            true,
            false),
        Arguments.of(new SSLException("Remote host terminated the handshake"), true, false),
        Arguments.of(
            withCause(
                new SSLException("Connection reset"), new SocketException("Connection reset")),
            true,
            false),
        Arguments.of(
            withCause(new SSLException("write failed"), new SocketException("Broken pipe")),
            true,
            false),
        Arguments.of(
            withCause(new SSLException("read failed"), new EOFException("SSL peer shut down")),
            true,
            false),
        // Any other TLS error is permanent, e.g. TLS to a plaintext port or a corrupted record.
        Arguments.of(new SSLException("Unsupported or unrecognized SSL message"), false, false),
        Arguments.of(new SSLException("bad record MAC"), false, false),
        Arguments.of(
            withCause(new IOException("request failed"), new SSLException("bad record MAC")),
            false,
            false),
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
                new SSLHandshakeException("PKIX path building failed"),
                new CertPathBuilderException("no valid certification path")),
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

  // attempt, Retry-After, minimum and maximum wait in milliseconds. Without Retry-After the wait
  // doubles from twice the minimum wait, plus 5-25% jitter, up to the cap.
  @ParameterizedTest(name = "attempt {0}, Retry-After \"{1}\"")
  @CsvSource({
    "1, , 2100, 2500",
    "2, , 4200, 5000",
    "3, , 8400, 10000",
    "4, , 16800, 20000",
    "5, , 33600, 40000",
    "3, 5, 5250, 6250",
    "3, 0, 1050, 1250",
    "1, 120, 63000, 75000",
    "1, soon, 2100, 2500",
    "6, , 63000, 75000",
    "10, , 63000, 75000",
    "40, , 63000, 75000",
    "62, , 63000, 75000",
    "100, , 63000, 75000",
    "2147483647, , 63000, 75000"
  })
  void backoffFollowsRetryAfterWithinTheWaitBoundsOrExponentialBackoffWithinTheCap(
      int attempt, String retryAfter, long min, long max) {
    SqlRetryPolicy policy = policy();
    for (int sample = 0; sample < 200; sample++) {
      long wait = policy.backoffMillis(attempt, retryAfter);
      assertTrue(wait >= min && wait <= max, attempt + " " + retryAfter + " -> " + wait);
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

  static Stream<Arguments> retryAfterValues() {
    return Stream.of(
        Arguments.of("120", 120_000L),
        Arguments.of(" 5 ", 5_000L),
        Arguments.of("0", 0L),
        Arguments.of("Wed, 21 Oct 2015 07:28:00 GMT", 0L),
        Arguments.of("-1", null),
        Arguments.of("", null),
        Arguments.of(null, null),
        Arguments.of("not-a-number", null),
        Arguments.of("99999999999999999999", null));
  }

  @ParameterizedTest(name = "Retry-After \"{0}\"")
  @MethodSource("retryAfterValues")
  void parseRetryAfter(String value, Long expectedMillis) {
    assertEquals(expectedMillis, SqlRetryPolicy.parseRetryAfterMillis(value));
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
  void rateLimitWithRetryAfterIsNotCappedByRetryCount() {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    for (int retry = 1; retry <= 20; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(attempts, 429, "1"), "retry " + retry);
    }
    assertEquals(20, attempts.retries());
  }

  @Test
  void rateLimitWithoutRetryAfterStopsAtTheRetryCap() {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    for (int retry = 1; retry <= 5; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(attempts, 429, null), "retry " + retry);
    }
    assertEquals(STOP, policy.delayAfterStatus(attempts, 429, null));
    assertEquals(5, attempts.retries());
  }

  @ParameterizedTest(name = "HTTP {0}")
  @ValueSource(ints = {500, 502, 504})
  void otherStatusesWithRetryAfterStayCapped(int status) {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(OPEN_SESSION);
    for (int retry = 1; retry <= 5; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(attempts, status, "1"), status + " " + retry);
    }
    assertEquals(STOP, policy.delayAfterStatus(attempts, status, "1"), "HTTP " + status);
  }

  @ParameterizedTest(name = "Retry-After \"{0}\"")
  @ValueSource(strings = {"", " ", "soon", "-1"})
  void unparseableRetryAfterDoesNotCountAsServerDirected(String invalid) {
    SqlRetryPolicy policy = policy();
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

  @Test
  void zeroRetryAfterIsServerDirected() {
    SqlRetryPolicy policy = policy();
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

  // read timeout as a share of the default socketTimeout, whether it is retried
  @ParameterizedTest(name = "read times out after {0}% of socketTimeout")
  @CsvSource({"100, false", "50, true"})
  void readTimeoutIsRetriedOnlyWhenItsAttemptLeavesRoomInTheDefaultBudget(
      int percent, boolean retried) throws Exception {
    IDatabricksConnectionContext defaults =
        DatabricksConnectionContextFactory.create(WAREHOUSE_JDBC_URL, new Properties());
    int budgetSeconds = defaults.getTemporarilyUnavailableRetryTimeout();
    assertEquals(900, defaults.getSocketTimeout());
    assertEquals(defaults.getSocketTimeout(), budgetSeconds);

    SqlRetryPolicy policy = policy(true, true, 120, budgetSeconds, 300, Collections.emptySet());
    SqlRetryPolicy.Attempts attempts = policy.start(GET_OPERATION_STATUS);
    advance(defaults.getSocketTimeout() * 10L * percent);
    long delay = policy.delayAfterException(attempts, new SocketTimeoutException("Read timed out"));

    assertEquals(retried, delay != STOP, "delay " + delay);
    assertEquals(retried ? 1 : 0, attempts.retries());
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

  @ParameterizedTest(name = "HTTP {0}, budget {1} s")
  @CsvSource({
    "502, 1, 0",
    "502, 5, 1",
    "502, 10, 2",
    "503, 1, 0",
    "503, 5, 1",
    "503, 10, 2",
    "504, 1, 0",
    "504, 5, 1",
    "504, 10, 2"
  })
  void temporarilyUnavailableBudgetBoundsTheRetries(int status, int seconds, int expected) {
    assertEquals(
        expected,
        retriesWithin(policy(true, true, 120, seconds, 300, Set.of()), status),
        "" + status);
  }

  @ParameterizedTest(name = "HTTP {0}")
  @ValueSource(ints = {408, 418, 500})
  void newlyRetriedStatusesAreBoundedByTheTemporarilyUnavailableBudget(int status) {
    assertEquals(0, retriesWithin(policy(true, true, 120, 1, 300, Set.of()), status), "1 s budget");
    assertEquals(1, retriesWithin(policy(true, true, 120, 5, 300, Set.of()), status), "5 s budget");
  }

  @Test
  void connectErrorsAreBoundedByTheTemporarilyUnavailableBudget() {
    SqlRetryPolicy tight = policy(true, true, 120, 1, 300, Set.of());
    assertEquals(
        STOP, tight.delayAfterException(tight.start(OPEN_SESSION), new ConnectException()));
    SqlRetryPolicy roomy = policy(true, true, 120, 5, 300, Set.of());
    assertNotEquals(
        STOP, roomy.delayAfterException(roomy.start(OPEN_SESSION), new ConnectException()));
  }

  // Rate-limit budget, temporarily-unavailable budget, status, expected retries
  @ParameterizedTest(name = "rate limit {0} s, unavailable {1} s, HTTP {2}")
  @CsvSource({"1, 900, 429, 0", "5, 900, 429, 1", "900, 1, 504, 0"})
  void rateLimitUsesItsOwnBudget(
      int rateLimitSeconds, int unavailableSeconds, int status, int expected) {
    assertEquals(
        expected,
        retriesWithin(
            policy(true, true, rateLimitSeconds, unavailableSeconds, 300, Set.of()), status));
  }

  @ParameterizedTest(name = "custom budget {0} s")
  @CsvSource({"1, 0", "5, 1"})
  void customCodesUseTheApiRetryBudget(int customSeconds, int expected) {
    assertEquals(
        expected, retriesWithin(policy(true, true, 900, 900, customSeconds, Set.of(500)), 500));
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
  void customCodeWaitsGrowBeyondTenSeconds() {
    SqlRetryPolicy policy = policy(true, true, 120, 900, 3600, Set.of(500));
    SqlRetryPolicy.Attempts attempts = policy.start(EXECUTE_STATEMENT);
    for (int retry = 1; retry <= 6; retry++) {
      long delay = policy.delayAfterStatus(attempts, 500, null);
      assertNotEquals(STOP, delay, "retry " + retry);
      if (retry >= 4) {
        assertTrue(delay > 10_000, "retry " + retry + " waits " + delay);
      }
      advance(delay);
    }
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

  @Test
  void temporaryDnsFailureIsRetriedOnceThenAHostOnlyFailureStops() {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(GET_OPERATION_STATUS);
    assertNotEquals(
        STOP,
        policy.delayAfterException(
            attempts, new UnknownHostException("host: Temporary failure in name resolution")));
    assertEquals(
        STOP,
        policy.delayAfterException(attempts, new UnknownHostException("no-such-host.invalid")));
    assertEquals(1, attempts.retries());
  }

  static Stream<SqlRequestType> cleanupTypes() {
    return Stream.of(SqlRequestType.values()).filter(t -> t.retryClass() == RetryClass.CLEANUP);
  }

  static Stream<Arguments> cleanupTypeStatusCases() {
    return cleanupTypes()
        .flatMap(type -> errorStatuses().map(status -> Arguments.of(type, status)));
  }

  @ParameterizedTest(name = "{0}, HTTP {1}")
  @MethodSource("cleanupTypeStatusCases")
  void cleanupTypesRetryTheSameStatusesAsIdempotentRequests(SqlRequestType type, int status) {
    SqlRetryPolicy policy = policy();
    assertEquals(
        policy.isRetryableStatus(OPEN_SESSION, status, false),
        policy.isRetryableStatus(type, status, false));
    assertEquals(
        policy.isRetryableStatus(OPEN_SESSION, status, true),
        policy.isRetryableStatus(type, status, true));
  }

  static Stream<Arguments> cleanupNetworkErrors() throws Exception {
    List<Arguments> errors = networkErrors().collect(Collectors.toList());
    return cleanupTypes()
        .flatMap(
            type ->
                errors.stream()
                    .map(
                        args -> {
                          Object[] values = args.get();
                          return Arguments.of(type, values[0], values[1]);
                        }));
  }

  @ParameterizedTest(name = "{0}: {1}")
  @MethodSource("cleanupNetworkErrors")
  void cleanupTypesRetryTheSameNetworkErrorsAsIdempotentRequests(
      SqlRequestType type, IOException error, boolean idempotent) {
    assertEquals(idempotent, policy().isRetryableException(type, error));
  }

  static Stream<Arguments> cleanupRetryAfterCases() {
    return cleanupTypes()
        .flatMap(type -> Stream.of(Arguments.of(type, (String) null), Arguments.of(type, "1")));
  }

  @ParameterizedTest(name = "{0}, Retry-After \"{1}\"")
  @MethodSource("cleanupRetryAfterCases")
  void cleanupRetriesAtMostTwiceWithinItsShortBudget(SqlRequestType type, String retryAfter) {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(type);
    long totalWait = 0;
    long delay;
    while ((delay = policy.delayAfterStatus(attempts, 503, retryAfter)) != STOP) {
      assertTrue(delay <= 2_500, type + " wait is capped at 2 s plus jitter: " + delay);
      totalWait += delay;
      advance(delay + 20);
    }
    assertTrue(attempts.retries() >= 1 && attempts.retries() <= 2, type + " " + attempts.retries());
    assertTrue(totalWait <= 5_000, type + " total wait " + totalWait);
  }

  static Stream<Arguments> cleanupStatusCases() {
    return cleanupTypes()
        .flatMap(type -> Stream.of(429, 503).map(status -> Arguments.of(type, status)));
  }

  @ParameterizedTest(name = "{0}, HTTP {1}")
  @MethodSource("cleanupStatusCases")
  void cleanupWaitsOutARetryAfterThatFitsItsBudget(SqlRequestType type, int status) {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(type);
    long delay = policy.delayAfterStatus(attempts, status, "3");
    assertTrue(delay >= 3_000 && delay <= 3_750, type + " waits the full 3 s: " + delay);
    advance(delay + 20);
    // A second 3 s wait would exceed 5 s; stop instead of resending early.
    assertEquals(STOP, policy.delayAfterStatus(attempts, status, "3"));
  }

  static Stream<Arguments> cleanupTooLongRetryAfterCases() {
    return cleanupStatusCases()
        .flatMap(
            args ->
                Stream.of("5", "10", "30")
                    .map(tooLong -> Arguments.of(args.get()[0], args.get()[1], tooLong)));
  }

  @ParameterizedTest(name = "{0}, HTTP {1}, Retry-After {2}")
  @MethodSource("cleanupTooLongRetryAfterCases")
  void cleanupStopsWithoutResendingWhenRetryAfterExceedsItsBudget(
      SqlRequestType type, int status, String tooLong) {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts fresh = policy.start(type);
    assertEquals(STOP, policy.delayAfterStatus(fresh, status, tooLong), type + " " + tooLong);
    assertEquals(0, fresh.retries());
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

  @ParameterizedTest(name = "{0}")
  @EnumSource(
      value = SqlRequestType.class,
      names = {"GET_OPERATION_STATUS", "GET_STATEMENT_STATUS"})
  void statusPollsKeepTheFullPolicy(SqlRequestType type) {
    SqlRetryPolicy policy = policy();
    SqlRetryPolicy.Attempts attempts = policy.start(type);
    for (int retry = 1; retry <= 5; retry++) {
      assertNotEquals(STOP, policy.delayAfterStatus(attempts, 503, null), type + " " + retry);
    }
    assertEquals(STOP, policy.delayAfterStatus(attempts, 503, null));
    assertEquals(5, attempts.retries());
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

  @Test
  void temporarilyUnavailableRetryFlagFromTheUrlTurnsOff503Only() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContextFactory.create(
            WAREHOUSE_JDBC_URL + ";TemporarilyUnavailableRetry=0", new Properties());
    SqlRetryPolicy policy = SqlRetryPolicy.from(context);
    assertFalse(policy.isRetryableStatus(OPEN_SESSION, 503, true), "503 with Retry-After");
    assertFalse(policy.isRetryableStatus(EXECUTE_STATEMENT, 503, true), "non-idempotent 503");
    assertTrue(policy.isRetryableStatus(OPEN_SESSION, 429, false), "429 keeps its flag");
    assertTrue(policy.isRetryableStatus(OPEN_SESSION, 502, false), "502 keeps its flag");
  }
}
