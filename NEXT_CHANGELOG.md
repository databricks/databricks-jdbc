# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated

### Fixed
- `RateLimitRetry`, `RateLimitRetryTimeout`, `TemporarilyUnavailableRetry`, `TemporarilyUnavailableRetryTimeout`, `ApiRetriableHttpCodes` and `ApiRetryTimeout` now apply to SQL Execution API (`UseThriftClient=0`) session and statement requests, using the same retry rules as Thrift. Shared retry handling now waits at least one second for `Retry-After` values of zero or less and charges it against the timeout; built-in SDK retries on HTTP errors are removed, while pre-send connection failures still retry.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
