# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated
- Updated bundled Netty to 4.2.22.Final to address CVE-2026-147424, CVE-2026-147409, CVE-2026-147416, and CVE-2026-147413.
- Updated bundled Jackson to 2.21.10 to address CVE-2026-142548, CVE-2026-142547, CVE-2026-150521, and CVE-2026-142546.

### Fixed
- `RateLimitRetry`, `RateLimitRetryTimeout`, `TemporarilyUnavailableRetry`, `TemporarilyUnavailableRetryTimeout`, `ApiRetriableHttpCodes` and `ApiRetryTimeout` now apply to SQL Execution API (`UseThriftClient=0`) session and statement requests, using the same retry rules as Thrift. Shared retry handling now waits at least one second for `Retry-After` values of zero or less and charges it against the timeout; built-in SDK retries on HTTP errors are removed, while pre-send connection failures still retry.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
