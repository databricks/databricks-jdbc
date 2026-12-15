package com.databricks.jdbc.dbclient.impl.thrift;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.util.ValidationUtil;
import com.databricks.jdbc.dbclient.IDatabricksHttpClient;
import com.databricks.jdbc.dbclient.impl.common.TracingUtil;
import com.databricks.jdbc.dbclient.impl.http.DatabricksHttpRetryHandler;
import com.databricks.jdbc.dbclient.impl.retry.SqlRequestType;
import com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy;
import com.databricks.jdbc.exception.DatabricksHttpException;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.sdk.core.DatabricksConfig;
import com.google.common.annotations.VisibleForTesting;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.http.HttpEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.util.EntityUtils;
import org.apache.thrift.TConfiguration;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TMessage;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;

public class DatabricksHttpTTransport extends TTransport {

  private static final JdbcLogger LOGGER =
      JdbcLoggerFactory.getLogger(DatabricksHttpTTransport.class);
  private static final Map<String, String> DEFAULT_HEADERS =
      Map.of(
          "Content-Type", "application/x-thrift",
          "Accept", "application/x-thrift");
  private final IDatabricksHttpClient httpClient;
  private final String url;
  private Map<String, String> customHeaders = Collections.emptyMap();
  private final ByteArrayOutputStream requestBuffer;
  private ByteArrayInputStream responseBuffer;
  private final IDatabricksConnectionContext connectionContext;
  private SqlRequestType requestType;
  DatabricksConfig databricksConfig;

  public DatabricksHttpTTransport(
      IDatabricksHttpClient httpClient,
      String url,
      DatabricksConfig databricksConfig,
      IDatabricksConnectionContext connectionContext) {
    this.httpClient = httpClient;
    this.url = url;
    this.requestBuffer = new ByteArrayOutputStream();
    this.responseBuffer = null;
    this.databricksConfig = databricksConfig;
    this.connectionContext = connectionContext;
  }

  @Override
  public boolean isOpen() {
    // HTTP Client doesn't maintain an open connection.
    return true;
  }

  @Override
  public void open() throws TTransportException {
    // Opening is not required for HTTP transport
  }

  @Override
  public void close() {
    // No-op
  }

  @Override
  public int read(byte[] buf, int off, int len) throws TTransportException {
    if (responseBuffer == null) {
      LOGGER.error("Response buffer is empty, no response.");
      throw new TTransportException("Response buffer is empty, no response.");
    }
    int numBytes = responseBuffer.read(buf, off, len);
    if (numBytes == -1) {
      LOGGER.error("No data available to read.");
      throw new TTransportException("No more data available.");
    }
    return numBytes;
  }

  @Override
  public void write(byte[] buf, int off, int len) {
    synchronized (requestBuffer) {
      requestBuffer.write(buf, off, len);
    }
  }

  @Override
  public void flush() throws TTransportException {
    long refreshHeadersStartTime = System.currentTimeMillis();
    refreshHeadersIfRequired();
    long refreshHeadersEndTime = System.currentTimeMillis();
    long refreshHeadersLatency = refreshHeadersEndTime - refreshHeadersStartTime;
    LOGGER.trace(
        "Connection ["
            + connectionContext.getConnectionUuid()
            + "] Header refresh latency: "
            + refreshHeadersLatency
            + "ms");

    HttpPost request = new HttpPost(this.url);
    DEFAULT_HEADERS.forEach(request::addHeader);
    customHeaders.forEach(request::addHeader);

    // Overriding with URL defined headers
    this.connectionContext.getCustomHeaders().forEach(request::setHeader);

    if (connectionContext.isRequestTracingEnabled()) {
      String traceHeader = TracingUtil.getTraceHeader();
      LOGGER.debug("Thrift tracing header: " + traceHeader);
      request.addHeader(TracingUtil.TRACE_HEADER, traceHeader);
    }
    byte[] requestPayload;
    synchronized (requestBuffer) {
      requestPayload = requestBuffer.toByteArray();
      requestBuffer.reset();
    }
    // Set the request entity
    request.setEntity(new ByteArrayEntity(requestPayload));

    // Execute the request and handle the response
    long httpRequestStartTime = System.currentTimeMillis();
    try (CloseableHttpResponse response = executeRequest(request)) {

      ValidationUtil.checkHTTPError(response);

      // Read the response
      HttpEntity entity = response.getEntity();
      if (entity != null) {
        byte[] responseBytes = EntityUtils.toByteArray(entity);
        responseBuffer = new ByteArrayInputStream(responseBytes);
      }
    } catch (DatabricksHttpException | IOException e) {
      long httpRequestEndTime = System.currentTimeMillis();
      long httpRequestLatency = httpRequestEndTime - httpRequestStartTime;
      LOGGER.debug(
          "Connection ["
              + connectionContext.getConnectionUuid()
              + "] HTTP request latency (with error): "
              + httpRequestLatency
              + "ms");

      String errorMessage = "Failed to flush data to server: " + e.getMessage();
      LOGGER.error(e, errorMessage);
      throw new TTransportException(TTransportException.UNKNOWN, errorMessage, e);
    }
  }

  private CloseableHttpResponse executeRequest(HttpPost request) throws DatabricksHttpException {
    SqlRequestType type = requestType;
    requestType = null;
    if (type == null) {
      return httpClient.execute(request);
    }
    HttpClientContext context = HttpClientContext.create();
    context.setAttribute(
        DatabricksHttpRetryHandler.SQL_RETRY_ATTEMPTS_KEY, SqlRetryPolicy.Attempts.begin(type));
    return httpClient.execute(request, context);
  }

  /** Binary protocol that tags each TCLIService call with its retry classification. */
  public static TProtocol newProtocol(DatabricksHttpTTransport transport) {
    return new TBinaryProtocol(transport) {
      @Override
      public void writeMessageBegin(TMessage message) throws TException {
        transport.requestType = SqlRequestType.fromThriftMethod(message.name);
        super.writeMessageBegin(message);
      }
    };
  }

  @Override
  public TConfiguration getConfiguration() {
    // libthrift >= 0.21 dereferences the return of getConfiguration() when
    // reading messages (e.g. TProtocolUtil reading the recursion limit);
    // returning null causes a NullPointerException in transport code paths
    // that worked under 0.19. Return the framework default instead.
    return TConfiguration.DEFAULT;
  }

  @Override
  public void updateKnownMessageSize(long size) throws TTransportException {}

  @Override
  public void checkReadBytesAvailable(long numBytes) throws TTransportException {}

  /** Refreshes the custom headers by re-authenticating if necessary. */
  private void refreshHeadersIfRequired() {
    Map<String, String> refreshedHeaders = databricksConfig.authenticate();
    customHeaders =
        refreshedHeaders != null ? new HashMap<>(refreshedHeaders) : Collections.emptyMap();
  }

  @VisibleForTesting
  void setResponseBuffer(ByteArrayInputStream responseBuffer) {
    this.responseBuffer = responseBuffer;
  }
}
