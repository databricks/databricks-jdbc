# SQL API retry policy

Thrift and SEA retry every SQL API request with one policy, `SqlRetryPolicy`, which follows
the DBSQL connector retry spec as databricks-sql-kernel implements it
(`src/client/retry.rs`, `src/client/http.rs`). It fixes #1571 and #1573.

## Classification

Each request has a `SqlRequestType`. Its retry class (`SqlRetryPolicy.RetryClass`) selects the
strategy and limits.

| Backend | Idempotent | Cleanup (idempotent, short budget) | Non-idempotent |
|---|---|---|---|
| SEA | CreateSession, ExecuteMetadataQuery (driver metadata SQL, `StatementType.METADATA`), GetStatementStatus, GetResultChunks | CloseSession, CloseStatement, CancelStatement | ExecuteStatement |
| Thrift | OpenSession, GetOperationStatus, GetResultSetMetadata, GetCatalogs/Schemas/Tables/Columns/Functions/PrimaryKeys/CrossReference/TypeInfo/TableTypes | CloseSession, CloseOperation, CancelOperation | ExecuteStatement, FetchResults |

All-purpose-cluster (APC) SEA requests use the same types:

| APC request | Type |
|---|---|
| CreateSession with `backend_compute` | CreateSession |
| DeleteSession with a `backend_compute` query | CloseSession |
| ExecuteStatement, sync | ExecuteStatement, or ExecuteMetadataQuery for metadata SQL |
| ExecuteStatement, async (always user SQL) | ExecuteStatement |
| GetStatement with `backend_compute` and `row_offset=0` | GetStatementStatus |
| result fetch by chunk index with `GetResultDataQuery` (`backend_compute`, `row_offset`) | GetResultChunks |
| CloseStatement with a `backend_compute` query | CloseStatement |
| CancelStatement with `backend_compute` in the body | CancelStatement |

Every APC page fetch names its chunk index and row offset, so none moves a server cursor.

FetchResults is non-idempotent because FETCH_NEXT moves the server cursor: a retry after a lost
response would skip a batch. Cleanup requests use the idempotent strategy, but they make at most
2 retries within 5 s in total, so closing during an outage fails within seconds. Waits without
`Retry-After` are capped at 2 s before jitter. A valid `Retry-After` is waited out in full when
it fits the 5 s budget; otherwise the request fails at once rather than resending early. On main,
close and cancel waited out `Retry-After` on 429 and 503; now they give up when it exceeds the
cleanup budget.

## Strategies

| | Idempotent | Non-idempotent |
|---|---|---|
| HTTP status | every status >= 400 except 400, 401, 403, 404, 405, 409–416 | 429; 503 only with a valid `Retry-After` |
| Network error | connect, timeout and other request I/O errors | connect failures only (the request never reached the server) |
| Never | certificate verification failures and other TLS errors the server did not cause by closing the connection, unknown host, interrupted or aborted I/O | same |

Connect failures are `ConnectException`, `NoRouteToHostException`, `PortUnreachableException`,
Apache `ConnectTimeoutException` (including pool lease timeouts), an `SSLHandshakeException`
where the server closed the connection ("Remote host terminated the handshake", "Remote host
closed connection during handshake", or an `EOFException` cause), and an `UnknownHostException`
whose message reports a temporary resolver failure ("Temporary failure in name resolution", "try
again"). Any other `UnknownHostException` is permanent, including the JDK negative-cache form
that carries only the host name and musl's "Name does not resolve". Certificate failures are any
cause that is a `CertificateException`,
`CertPathValidatorException`, `CertPathBuilderException` or `SSLPeerUnverifiedException`.

Any other `SSLException` in the cause chain fails at once unless the server closed the
connection. Permanent examples are a fatal `handshake_failure` or `protocol_version` alert, "No
appropriate protocol", "Unsupported or unrecognized SSL message" (TLS to a plaintext port or
proxy) and "bad record MAC"; Thrift on main failed at once too, while main's SDK retried them for
idempotent SEA requests. The server closed the connection when the message is a handshake marker
above, "Connection reset" or "Broken pipe", or the cause is an `EOFException` or
`SocketException`. Idempotent requests retry such a failure like any other I/O error.
Non-idempotent requests retry only the handshake connect failure above (a handshake marker or an
`EOFException` cause), not a TLS reset.

A valid `Retry-After` is one that parses as delta seconds or an HTTP-date. An empty or malformed
header counts as absent.

## Backoff and budgets

The wait before retry *n* is `Retry-After` (seconds or HTTP-date) clamped to [1 s, 60 s], or
`1 s * 2^n` capped at 60 s, plus 5–25% jitter (at least 50 ms). Each failure class has its own
budget. A class is charged the duration of the attempts that failed with it and the waits after
them. Main also kept one accumulator per class, but charged it only the waits. So with the
default `socketTimeout` (900 s), equal to the 900 s `TemporarilyUnavailableRetryTimeout`, a
request whose read times out at that limit is not retried; a lower `socketTimeout` leaves room
for retries. A retry happens only if the class's charged time plus the next wait fits its budget,
so a 429 after long 503 waits still has its full 120 s:

| Failure class | Budget | Retry count limit |
|---|---|---|
| 429 | `RateLimitRetryTimeout` (120 s) | 5, unless the response has a valid `Retry-After` |
| status in `ApiRetriableHttpCodes` | `ApiRetryTimeout` (300 s) | none |
| any other retryable status or network error | `TemporarilyUnavailableRetryTimeout` (900 s) | 5, unless the response is a 503 with a valid `Retry-After` |

Cleanup requests are also bounded by their class limits: 2 retries in all, 2 s per wait before
jitter unless `Retry-After` asks for longer, and 5 s of attempts and waits in total.

`RateLimitRetry=0` and `TemporarilyUnavailableRetry=0` turn off 429 and 503 retries.
`ApiRetriableHttpCodes` makes its codes retryable for every request type.

The Thrift retry handler builds its policy in its constructor. `DatabricksSdkClient` builds the SEA
`ApiClient` with a policy in its constructor and again in `resetAccessToken`. The connection URL is
validated when it is parsed: a malformed timeout, or an `ApiRetriableHttpCodes` code too large for
an integer, fails the connection with `INPUT_VALIDATION_ERROR` naming the parameter. Non-numeric
`ApiRetriableHttpCodes` entries are still ignored, as on main, but now log a warning. As in #1847,
timeouts of disabled retries (`RateLimitRetryTimeout` with `RateLimitRetry=0`, `ApiRetryTimeout`
without `ApiRetriableHttpCodes`) are not read.

## Differences from the kernel

- **Budgets.** The kernel has one 900 s overall timeout from the first attempt. JDBC keeps its
  existing per-status parameters, each counting only time spent on its class.
  `TemporarilyUnavailableRetryTimeout` (default 900 s) covers 502/503/504, as ERRORRECOV-012
  expects, and every other transient failure.
- **Retry count.** The kernel caps every request at 5 retries. JDBC exempts 429 and 503
  responses with a valid `Retry-After`, and `ApiRetriableHttpCodes`, which stay bounded by time
  alone, as on main. Otherwise a 900 s warehouse-start wait would end after about 5 retries.
  Other statuses count toward the cap even with `Retry-After`.
- **Cleanup budget.** The kernel gives close and cancel the full idempotent policy. JDBC caps them
  at 2 retries within about 5 s, because a full budget would hold `Connection.close()` or
  `Statement.close()` for over a minute per request during an outage. A `Retry-After` longer
  than the budget ends the request; main waited it out, and so does the kernel, up to 60 s.
- **Custom codes.** The kernel's override codes replace the defaults. `ApiRetriableHttpCodes`
  adds to them, as it always has.
- **Thrift metadata SQL.** Thrift classifies by message name, so driver metadata SQL sent as
  ExecuteStatement is non-idempotent. SEA tags it as ExecuteMetadataQuery, as the kernel does.
- **SDK transient messages.** On main the SDK also retried any SEA response whose message names a
  transient error, such as `ClusterNotReadyException` or "Unknown worker environment". Tagged SEA
  requests follow the policy instead, as the kernel does. It's unverified that SEA sends these.
- **Waits and retry count are not configurable**, because no URL parameters exist for them.

## Hooks

- **Thrift.** `DatabricksHttpTTransport.newProtocol` records the TCLIService message name in
  `writeMessageBegin`. The transport passes a `SqlRetryPolicy.Attempts` in the HTTP context, and
  `DatabricksHttpRetryHandler` uses the policy for requests that carry one.
- **SEA.** `DatabricksSdkClient` tags each request with its type (`SeaRetryingHttpClient.SqlRequest`).
  `SeaRetryingHttpClient` retries tagged requests below the SDK `ApiClient` and re-authenticates
  each retry. Its picker turns SDK retries off for tagged requests. `DisableRetries` on the SDK
  config turns both off.

When retries run out, the final error has main's type for that failure. On Thrift, 429, 503 and
custom codes still raise `Retry failure` (`INVALID_STATE`), and other statuses reach the
transport's HTTP status check. On SEA, a failure the SDK would have retried raises
`DatabricksException` with the `DatabricksError` as its cause. Any other failure surfaces as the
`DatabricksError` itself. An interrupted backoff raises `InterruptedIOException`. The Thrift
transport turns it into a `THREAD_INTERRUPTED_ERROR` exception, which callers receive as the cause
of the accessor's usual `SQLException`. In the Thrift status poll loops it takes the existing
interrupt path instead: the operation is cancelled and `THREAD_INTERRUPTED_ERROR` is raised. SEA
keeps the SDK's `DatabricksException`.

## Unchanged paths

Requests without a SQL request type keep their current retry code, even when they share the
Apache client and `DatabricksHttpRetryHandler`. These include CloudFetch presigned-URL downloads,
OAuth, token federation and Azure MSI token requests, feature-flag fetches, and telemetry. UC
Volume operations keep `UCVolumeHttpRetryHandler`. Untagged SDK requests keep the SDK picker.

The SDK's `CommonsHttpClient` installs no retry handler of its own, so Apache's default I/O retry
runs under each SEA policy attempt. With every send answered by an empty response, a status poll is
sent up to 24 times (6 policy attempts, 4 sends each; main: 16) and a close up to 12 times (3
policy attempts, 4 sends each; main: 16). The Apache retry stays because SDK token, OIDC discovery
and Azure MSI requests call the client directly, and it is their only retry.

## Limitations

Neither limitation is a regression. Main's Thrift handler retried neither failure, and main's
SDK retries of a temporary DNS failure for idempotent SEA requests also failed while the
negative cache held.

- **Thrift response bodies.** The transport reads the response body after the HTTP client
  returns, outside the retry handler. A connection reset, premature EOF or read timeout while
  reading the body of an idempotent response is not retried.
- **Temporary DNS failures.** These effectively get one retry, and it fails. The retry runs about
  2 s later, while the JDK negative cache (10 s by default) still holds the failed lookup. The
  cache rethrows the failure with only the host name, which counts as permanent.

## Follow-ups

- Move CloudFetch downloads, UC Volume, telemetry, auth/token and feature-flag requests to the
  policy, each with its own category, as the kernel does.
- Add URL parameters for min/max wait and the retry count.
- Treat FETCH_ABSOLUTE FetchResults and Thrift metadata ExecuteStatement as idempotent.
- The legacy handler parses `Retry-After` with `Integer.parseInt`, so an HTTP-date value throws
  on unclassified requests.
- Thrift retries resend the auth headers of the first attempt; SEA re-authenticates each retry.
  This was already so on main for 503/429 retries.
