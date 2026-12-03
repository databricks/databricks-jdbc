package com.databricks.jdbc.dbclient.impl;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A plain-HTTP server on 127.0.0.1 that counts connections, for clients that wrongly speak TLS to
 * it. It reads the TLS ClientHello before answering and drains until the client closes, so the
 * client sees a plaintext reply rather than a connection reset.
 */
public final class PlaintextHttpServer implements AutoCloseable {
  private static final byte[] RESPONSE =
      "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          .getBytes(StandardCharsets.US_ASCII);

  private final ServerSocket socket;
  private final AtomicInteger connections = new AtomicInteger();

  public PlaintextHttpServer() throws IOException {
    socket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
    Thread acceptor = new Thread(this::serve, "plaintext-http-server");
    acceptor.setDaemon(true);
    acceptor.start();
  }

  /** The https:// base URL a TLS client would use for this plaintext port. */
  public String httpsBaseUrl() {
    return "https://127.0.0.1:" + socket.getLocalPort();
  }

  public int connections() {
    return connections.get();
  }

  private void serve() {
    while (!socket.isClosed()) {
      try (Socket client = socket.accept()) {
        connections.incrementAndGet();
        client.setSoTimeout(5_000);
        InputStream in = client.getInputStream();
        byte[] buffer = new byte[8192];
        if (in.read(buffer) < 0) {
          continue;
        }
        OutputStream out = client.getOutputStream();
        out.write(RESPONSE);
        out.flush();
        client.shutdownOutput();
        while (in.read(buffer) >= 0) {
          // Wait for the client to give up on the handshake and close.
        }
      } catch (IOException e) {
        // The client closed or the server is shutting down.
      }
    }
  }

  @Override
  public void close() throws IOException {
    socket.close();
  }
}
