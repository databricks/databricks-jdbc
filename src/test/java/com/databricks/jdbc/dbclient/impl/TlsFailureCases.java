package com.databricks.jdbc.dbclient.impl;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.util.stream.Stream;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.params.provider.Arguments;

/** TLS transport failures and whether each request class retries them, shared by both backends. */
public final class TlsFailureCases {
  private TlsFailureCases() {}

  /** Rows of: name, idempotent request, failure, retried. */
  public static Stream<Arguments> cases() {
    return Stream.of(
            // name, failure, idempotent requests retry it, ExecuteStatement retries it
            row(
                "TLS to a plaintext port",
                new SSLException("Unsupported or unrecognized SSL message"),
                false,
                false),
            row("corrupted TLS record", new SSLException("bad record MAC"), false, false),
            row(
                "connection reset under TLS",
                withCause(
                    new SSLException("Connection reset"), new SocketException("Connection reset")),
                true,
                false),
            row(
                "peer closed the handshake",
                withCause(
                    new SSLHandshakeException("Remote host terminated the handshake"),
                    new EOFException("SSL peer shut down incorrectly")),
                true,
                true))
        .flatMap(rows -> rows);
  }

  private static Stream<Arguments> row(
      String name, IOException failure, boolean idempotentRetried, boolean executeRetried) {
    return Stream.of(
        Arguments.of(name + ", status poll", true, failure, idempotentRetried),
        Arguments.of(name + ", ExecuteStatement", false, failure, executeRetried));
  }

  private static <T extends Throwable> T withCause(T error, Throwable cause) {
    error.initCause(cause);
    return error;
  }
}
