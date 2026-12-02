# NEXT CHANGELOG

## [Unreleased]

### Added

- Support binding `OffsetDateTime` values as TIMESTAMP parameters, preserving their instant at microsecond precision.

### Updated
- Updated bundled lz4-java to 1.12.1 to address GHSA-48mj-8f7c-7qfm.
- Updated bundled Commons Codec to 1.23.0 to address CVE-2026-119078.
- Updated bundled Guava to 33.8.0-jre to address CVE-2026-118042.
- Updated bundled Jackson to 2.18.12 to address CVE-2026-110879.
- Quote `OffsetDateTime` leaves in the text views of `DatabricksArray`, `DatabricksStruct`, and `DatabricksMap`.

### Fixed
- Preserve String/Number digits for native scale-less DECIMAL/NUMERIC binds using inferred DECIMAL(p,s), rejecting invalid or unrepresentable values at bind time with SQLState INPUT_VALIDATION_ERROR (1015). With native parameters, bounded BigDecimals now use plain wire text and support negative scales (including setBigDecimal and batches); explicit-scale Number conversion preserves float and large-integer digits before rounding and rejects results exceeding 38 digits after rounding.
- Preserve explicit-scale DECIMAL/NUMERIC rounding with `supportManyParameters=1` without native wire limits, while rejecting nonzero decimal expansion beyond 10,000 rounded coefficient digits.

- Fixed revoked server certificates being accepted when `CheckCertRevocation=1` or `AcceptUndeterminedRevocation=0` was set with the default Java trust store. These connections now fail if the certificate's revocation server can't be reached, for example when outbound traffic only goes through `UseProxy`; set `AcceptUndeterminedRevocation=1` to allow them.
- `getBigDecimal(String, int)` now applies its scale argument like `getBigDecimal(int, int)`: values are rounded HALF_UP or zero-padded to the requested scale. Previously it returned the column's declared scale whatever scale was passed.
- DECIMAL `getString()`, `getCharacterStream()`, `getAsciiStream()`/`getUnicodeStream()`, `getObject(..., String.class)` and String type-map conversions now return plain text (`0.0000001`/`0.0000000` instead of `1E-7`/`0E-7`), as does `getObject`'s String fallback for unsupported target classes (#1613). This also affects DECIMAL VALUE columns from `Array.getResultSet()`.
- Derive the workspace routing header from numeric all-purpose cluster HTTP paths when no explicit header or `?o=` value is present. Respect caller org-ID headers regardless of casing.
- String keys and values in MAP values returned by `getString()`/`getObject()` when complex datatype support is disabled (the default) are now JSON-escaped (for example `\"` and `\n`), and collated strings (`STRING COLLATE ...`) are quoted like `STRING`.
- Honor JDBC escapes consistently in metadata schema, table, column and function search patterns on Thrift and SEA, preserving literal backslashes before ordinary characters and at the end of patterns (#1598).
- Server cleanup failures are recorded without escaping `Statement.close()`, `ResultSet.close()` with `closeOnCompletion`, or `Connection.close()`, allowing remaining local resources and the session to be released. Local cleanup errors can still throw `SQLException`.
- Preserve signed years in exact JDK `java.sql.Date` and `Timestamp` parameter text for every native target type and DATE/TIMESTAMP interpolation, including `setTimestamp(int, Timestamp, Calendar)`. Extended positive years keep their unsigned text. Subclasses retain their own text, including batch snapshots.
- Bind region-based `ZonedDateTime` values as TIMESTAMP using their offset without the unsupported region suffix; other target types retain their original text.
- Include zero seconds in whole-minute `OffsetDateTime` and `ZonedDateTime` TIMESTAMP binds so midnight and truncated values round-trip.
- Escape quotes in non-String values interpolated as DATE or TIMESTAMP parameters.
- Preserve the exact value and declared scale of DECIMAL values nested in ARRAY, STRUCT and MAP results, returning BigDecimal objects and JSON numbers instead of rounded strings.
- Nested DECIMAL JSON numbers and DECIMAL MAP keys now use plain fixed-point spelling at the declared scale; string-key lookups must use that exact spelling.
- Accept zero-field `STRUCT<>` values (`{}`) in complex results with complex datatype support enabled.
- SEA connections now retry CreateSession HTTP 503 until `TemporarilyUnavailableRetryTimeout` (default 900 s) and HTTP 429 until `RateLimitRetryTimeout` (default 120 s) of elapsed time from the first response of each status, including responses without `Retry-After`, instead of stopping after four SDK attempts. During an outage, `getConnection` can block that long; `loginTimeout` does not bound this wait. Disable these retries with `TemporarilyUnavailableRetry=0` / `RateLimitRetry=0`, or choose smaller timeouts. Malformed timeouts for enabled retries fail validation before CreateSession is sent. Exhausted CreateSession retries now produce `DatabricksSQLException` (`CONNECTION_ERROR`) for 503 or `DatabricksRateLimitException` (`RATE_LIMIT_EXCEEDED`) for 429 in the connection failure's cause chain instead of the raw SDK `DatabricksException`.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
