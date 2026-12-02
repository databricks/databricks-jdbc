package com.databricks.jdbc.dbclient.impl.sqlexec;

import com.databricks.jdbc.dbclient.impl.retry.SqlRequestType;
import com.databricks.jdbc.dbclient.impl.retry.SqlRetryPolicy;
import com.databricks.jdbc.log.JdbcLogger;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.core.DatabricksException;
import com.databricks.sdk.core.error.ApiErrors;
import com.databricks.sdk.core.http.HttpClient;
import com.databricks.sdk.core.http.Request;
import com.databricks.sdk.core.http.Response;
import com.databricks.sdk.core.retry.NoRetryStrategy;
import com.databricks.sdk.core.retry.RequestBasedRetryStrategyPicker;
import com.databricks.sdk.core.retry.RetryStrategy;
import com.databricks.sdk.core.retry.RetryStrategyPicker;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.InputStream;

/**
 * SEA hook for {@link SqlRetryPolicy}: retries {@link SqlRequest}s below the SDK ApiClient, whose
 * own retries are disabled for them by {@link #retryStrategyPicker}.
 */
final class SeaRetryingHttpClient implements HttpClient {
  private static final JdbcLogger LOGGER = JdbcLoggerFactory.getLogger(SeaRetryingHttpClient.class);
  private static final RetryStrategy NO_RETRY = new NoRetryStrategy();

  /** SDK request tagged with its retry classification. */
  static class SqlRequest extends Request {
    final SqlRequestType type;

    SqlRequest(SqlRequestType type, String method, String url) {
      super(method, url);
      this.type = type;
    }

    SqlRequest(SqlRequestType type, String method, String url, String body) {
      super(method, url, body);
      this.type = type;
    }
  }

  @FunctionalInterface
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  private final HttpClient delegate;
  private final SqlRetryPolicy policy;
  private final DatabricksConfig config;
  private final RetryStrategyPicker sdkPicker;
  private final Sleeper sleeper;

  SeaRetryingHttpClient(HttpClient delegate, SqlRetryPolicy policy, DatabricksConfig config) {
    this(delegate, policy, config, Thread::sleep);
  }

  @VisibleForTesting
  SeaRetryingHttpClient(
      HttpClient delegate, SqlRetryPolicy policy, DatabricksConfig config, Sleeper sleeper) {
    this.delegate = delegate;
    this.policy = policy;
    this.config = config;
    this.sdkPicker = new RequestBasedRetryStrategyPicker(config.getHost());
    this.sleeper = sleeper;
  }

  /** SDK picker that leaves {@link SqlRequest}s to this client and keeps SDK retries otherwise. */
  static RetryStrategyPicker retryStrategyPicker(DatabricksConfig config) {
    RetryStrategyPicker sdkPicker = new RequestBasedRetryStrategyPicker(config.getHost());
    return request ->
        request instanceof SqlRequest ? NO_RETRY : sdkPicker.getRetryStrategy(request);
  }

  @Override
  public Response execute(Request request) throws IOException {
    if (!(request instanceof SqlRequest) || config.getDisableRetries()) {
      return delegate.execute(request);
    }
    SqlRetryPolicy.Attempts attempts = policy.start(((SqlRequest) request).type);
    while (true) {
      Response response;
      try {
        response = delegate.execute(request);
      } catch (IOException e) {
        long delay = policy.delayAfterException(attempts, e);
        if (delay == SqlRetryPolicy.STOP) {
          DatabricksError error = new DatabricksError("IO_ERROR", 523, e);
          if (sdkWouldRetry(request, error)) {
            throw exhausted(request, attempts, error);
          }
          throw e;
        }
        pause(request, delay);
        continue;
      }
      int status = response.getStatusCode();
      if (status < 400) {
        return response;
      }
      String retryAfter = response.getFirstHeader(SqlRetryPolicy.RETRY_AFTER_HEADER);
      long delay = policy.delayAfterStatus(attempts, status, retryAfter);
      if (delay == SqlRetryPolicy.STOP) {
        // Keep main's error type: the SDK raised DatabricksException after exhausting retries.
        if (sdkWouldRetry(request, new DatabricksError("", "", status))) {
          throw exhausted(request, attempts, ApiErrors.getDatabricksError(response));
        }
        return response;
      }
      closeBody(response);
      pause(request, delay);
    }
  }

  private boolean sdkWouldRetry(Request request, DatabricksError error) {
    return sdkPicker.getRetryStrategy(request).isRetriable(error);
  }

  private static DatabricksException exhausted(
      Request request, SqlRetryPolicy.Attempts attempts, DatabricksError cause) {
    return new DatabricksException(
        String.format("Request %s failed after %d attempts", request, attempts.retries() + 1),
        cause);
  }

  private void pause(Request request, long delayMillis) {
    try {
      sleeper.sleep(delayMillis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new DatabricksException("Current thread was interrupted", e);
    }
    // ApiClient authenticates once per its own attempt; refresh for each retry here.
    request.withHeaders(config.authenticate());
  }

  private static void closeBody(Response response) {
    InputStream body = response.getBody();
    if (body == null) {
      return;
    }
    try {
      body.close();
    } catch (IOException e) {
      LOGGER.debug("Unable to close retried response body: {}", e.getClass().getSimpleName());
    }
  }
}
