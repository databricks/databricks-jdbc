# SQL API retry policy

Thrift and SEA retry every SQL API request with one policy, `SqlRetryPolicy`, which follows
the DBSQL connector retry spec as databricks-sql-kernel implements it
(`src/client/retry.rs`, `src/client/http.rs`). It fixes #1571 and #1573.

## Classification

Each request has a `SqlRequestType`. Its idempotency selects the strategy.

| Backend | Idempotent | Non-idempotent |
|---|---|---|
| SEA | CreateSession, CloseSession, ExecuteMetadataQuery (driver metadata SQL, `StatementType.METADATA`), GetStatementStatus, CancelStatement, CloseStatement, GetResultChunks | ExecuteStatement |
| Thrift | OpenSession, CloseSession, GetOperationStatus, GetResultSetMetadata, CancelOperation, CloseOperation, GetCatalogs/Schemas/Tables/Columns/Functions/PrimaryKeys/CrossReference/TypeInfo/TableTypes | ExecuteStatement, FetchResults |

FetchResults is non-idempotent because FETCH_NEXT moves the server cursor: a retry after a lost
response would skip a batch.

## Strategies

| | Idempotent | Non-idempotent |
|---|---|---|
| HTTP status | every status >= 400 except 400, 401, 403, 404, 405, 409–416 | 429; 503 only with `Retry-After` |
| Network error | connect, timeout and other request I/O errors | connect failures only (the request never reached the server) |
| Never | certificate verification failures, unknown host (NXDOMAIN), interrupted or aborted I/O | same |

Connect failures are `ConnectException`, `NoRouteToHostException`, `PortUnreachableException`,
Apache `ConnectTimeoutException` (including pool lease timeouts), temporary `UnknownHostException`
and non-certificate `SSLHandshakeException`. Certificate failures are any cause that is a
`CertificateException`, `CertPathValidatorException`, `CertPathBuilderException` or
`SSLPeerUnverifiedException`.

## Backoff and budgets

The wait before retry *n* is `Retry-After` (seconds or HTTP-date) clamped to [1 s, 60 s], or
`1 s * 2^n` capped at 60 s, plus 5–25% jitter (at least 50 ms). A retry happens only if
`elapsed since the first attempt + wait` fits the budget of the failure:

| Failure | Budget | Retry count limit |
|---|---|---|
| 429 | `RateLimitRetryTimeout` (120 s) | 5, unless the response has `Retry-After` |
| status in `ApiRetriableHttpCodes` | `ApiRetryTimeout` (300 s) | none |
| any other retryable status or network error | `TemporarilyUnavailableRetryTimeout` (900 s) | 5, unless the response has `Retry-After` |

`RateLimitRetry=0` and `TemporarilyUnavailableRetry=0` turn off 429 and 503 retries.
`ApiRetriableHttpCodes` makes its codes retryable for every request type.

## Differences from the kernel

- **Budgets.** The kernel has one 900 s overall timeout. JDBC keeps its existing per-status
  parameters. `TemporarilyUnavailableRetryTimeout` (default 900 s) acts as the overall timeout,
  which ERRORRECOV-012 expects for 502/503/504.
- **Retry count.** The kernel caps every request at 5 retries. JDBC applies the cap only to
  retries without `Retry-After`. Server-directed 429/503 retries and `ApiRetriableHttpCodes` stay
  bounded by time alone, as on main. Otherwise a 900 s warehouse-start wait would end after
  about 5 retries.
- **Custom codes.** The kernel's override codes replace the defaults. `ApiRetriableHttpCodes`
  adds to them, as it always has.
- **Thrift metadata SQL.** Thrift classifies by message name, so driver metadata SQL sent as
  ExecuteStatement is non-idempotent. SEA tags it as ExecuteMetadataQuery, as the kernel does.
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
`DatabricksError` itself.

## Unchanged paths

Requests without a SQL request type keep their current retry code, even when they share the
Apache client and `DatabricksHttpRetryHandler`. These include CloudFetch presigned-URL downloads,
OAuth, token federation and Azure MSI token requests, feature-flag fetches, and telemetry. UC
Volume operations keep `UCVolumeHttpRetryHandler`. Untagged SDK requests keep the SDK picker. The
Apache default I/O retry inside the SDK's `CommonsHttpClient` is pre-existing and stays as is: it
retries only requests that are idempotent or not yet sent.

## Follow-ups

- Move CloudFetch downloads, UC Volume, telemetry, auth/token and feature-flag requests to the
  policy, each with its own category, as the kernel does.
- Add URL parameters for min/max wait and the retry count.
- Treat FETCH_ABSOLUTE FetchResults and Thrift metadata ExecuteStatement as idempotent.
- The legacy handler parses `Retry-After` with `Integer.parseInt`, so an HTTP-date value throws
  on unclassified requests.
