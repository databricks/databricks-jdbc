package com.databricks.jdbc.dbclient.impl.sqlexec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.databricks.jdbc.api.impl.DatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.dbclient.impl.retry.SqlRequestType;
import com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.core.DatabricksException;
import com.databricks.sdk.core.http.HttpClient;
import com.databricks.sdk.core.http.Request;
import com.databricks.sdk.core.http.Response;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.security.cert.CertificateException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Tagged SEA requests against a fake transport: which transport failures the policy retries. */
class SeaRetryingHttpClientTest {
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;"
          + "ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;";

  private final List<Long> sleeps = new ArrayList<>();
  private final FakeTransport transport = new FakeTransport();

  /** Transport failures that main's SDK retried for idempotent requests. */
  static Stream<Arguments> permanentTransportFailures() {
    SSLHandshakeException untrustedCertificate =
        new SSLHandshakeException("unable to find valid certification path to requested target");
    untrustedCertificate.initCause(new CertificateException("PKIX path building failed"));
    return Stream.of(
        Arguments.of("certificate verification", (IOException) untrustedCertificate),
        Arguments.of(
            "fatal handshake alert",
            (IOException) new SSLHandshakeException("Received fatal alert: handshake_failure")),
        Arguments.of(
            "interrupted I/O", (IOException) new InterruptedIOException("operation interrupted")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("permanentTransportFailures")
  void idempotentRequestsDoNotRetryPermanentTransportFailures(String name, IOException error)
      throws Exception {
    transport.failWith(error);

    DatabricksException thrown =
        assertThrows(DatabricksException.class, () -> client().execute(statusRequest()));

    assertEquals(1, transport.calls(), name);
    assertTrue(sleeps.isEmpty(), name + " sleeps " + sleeps);
    // Main's SDK retried every IOException; the exhausted wrapper records that it would have.
    assertEquals(523, assertInstanceOf(DatabricksError.class, thrown.getCause()).getStatusCode());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("com.databricks.jdbc.dbclient.impl.TlsFailureCases#cases")
  void tlsFailuresAreRetriedOnlyWhenThePeerClosedTheConnection(
      String name, boolean idempotent, IOException error, boolean retried) throws Exception {
    transport.failWith(error);
    SeaRetryingHttpClient.SqlRequest request = idempotent ? statusRequest() : executeRequest();

    if (retried) {
      assertEquals(200, client().execute(request).getStatusCode(), name);
    } else {
      Exception thrown = assertThrows(Exception.class, () -> client().execute(request), name);
      Throwable cause = thrown;
      while (cause != null && cause != error) {
        cause = cause.getCause();
      }
      assertEquals(error, cause, name + ": the TLS error is not in " + thrown);
    }

    assertEquals(retried ? 2 : 1, transport.calls(), name);
    assertEquals(retried ? 1 : 0, sleeps.size(), name + " sleeps " + sleeps);
  }

  @Test
  void idempotentRequestsStillRetryConnectFailures() throws Exception {
    transport.failWith(new ConnectException("Connection refused"));

    Response response = client().execute(statusRequest());

    assertEquals(200, response.getStatusCode());
    assertEquals(2, transport.calls(), "the connect failure was retried once");
    assertEquals(1, sleeps.size());
  }

  private SeaRetryingHttpClient client() throws Exception {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(JDBC_URL, new Properties());
    return new SeaRetryingHttpClient(
        transport, SqlRetryPolicy.from(context), config(), sleeps::add);
  }

  private static DatabricksConfig config() {
    return new DatabricksConfig()
        .setHost("https://sample-host.18.azuredatabricks.net")
        .setAuthType("pat")
        .setToken("token");
  }

  private static SeaRetryingHttpClient.SqlRequest statusRequest() {
    return new SeaRetryingHttpClient.SqlRequest(
        SqlRequestType.GET_STATEMENT_STATUS,
        Request.GET,
        "https://sample-host.18.azuredatabricks.net/api/2.0/sql/statements/stmt/status");
  }

  private static SeaRetryingHttpClient.SqlRequest executeRequest() {
    return new SeaRetryingHttpClient.SqlRequest(
        SqlRequestType.EXECUTE_STATEMENT,
        Request.POST,
        "https://sample-host.18.azuredatabricks.net/api/2.0/sql/statements/",
        "{\"statement\":\"INSERT INTO t VALUES (1)\"}");
  }

  /** Transport that fails the first call and then succeeds, counting every call. */
  private static final class FakeTransport implements HttpClient {
    private final AtomicInteger calls = new AtomicInteger();
    private IOException failure;

    void failWith(IOException failure) {
      this.failure = failure;
    }

    int calls() {
      return calls.get();
    }

    @Override
    public Response execute(Request request) throws IOException {
      if (failure != null && calls.incrementAndGet() == 1) {
        throw failure;
      }
      return new Response(request, 200, "OK", Collections.emptyMap());
    }
  }
}
