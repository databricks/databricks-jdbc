package com.databricks.jdbc.dbclient;

import com.databricks.jdbc.exception.DatabricksHttpException;
import java.util.concurrent.Future;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.nio.AsyncRequestProducer;
import org.apache.hc.core5.http.nio.AsyncResponseConsumer;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.protocol.HttpContext;

/** Http client interface for executing http requests. */
public interface IDatabricksHttpClient {

  /**
   * Executes the given http request and returns the response
   *
   * @param request underlying http request
   * @return http response
   */
  CloseableHttpResponse execute(HttpUriRequest request) throws DatabricksHttpException;

  /**
   * Executes the request with a caller-supplied context, which carries SQL retry state. The default
   * ignores the context; implementations that retry must override it.
   */
  default CloseableHttpResponse execute(HttpUriRequest request, HttpContext context)
      throws DatabricksHttpException {
    return execute(request);
  }

  /**
   * Executes the given http request and returns the response
   *
   * @param request underlying http request
   * @param supportGzipEncoding whether to support gzip encoding header
   * @return http response
   */
  CloseableHttpResponse execute(HttpUriRequest request, boolean supportGzipEncoding)
      throws DatabricksHttpException;

  /**
   * Executes the given http request asynchronously and returns the future
   *
   * @param requestProducer request producer
   * @param responseConsumer response consumer
   * @param callback future callback
   * @return future
   * @param <T> type of the response
   */
  <T> Future<T> executeAsync(
      AsyncRequestProducer requestProducer,
      AsyncResponseConsumer<T> responseConsumer,
      FutureCallback<T> callback);
}
