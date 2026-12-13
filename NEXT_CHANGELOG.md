# NEXT CHANGELOG

## [Unreleased]

### Added
- Added native server-side batching (supported on DBR 18.2 and later) for parameterized `INSERT INTO ... VALUES (?, ...)` statements executed with `PreparedStatement`. The driver sends all parameter sets in one request instead of rewriting INSERT statements on the client. Each batch is limited to 10,000 parameters or 1 MB of parameter data, whichever limit is reached first. Native batching is enabled by default; set `EnableNativeBatching=0` to use legacy batching. `EnableBatchedInserts` now defaults to `1`, enabling client-side batching for compute running DBR versions earlier than 18.2. The `BINARY` data type is not supported in native batching; to batch binary values, set `EnableNativeBatching=0` and `supportManyParameters=1` to use legacy client-side batching.

- Support TIME decoding and ResultSetMetaData on Thrift and SEA, including nested TIME values and precision up to nanoseconds.
- Support binding `OffsetDateTime` values as TIMESTAMP parameters, preserving their instant at microsecond precision.
- All-purpose cluster sessions can now use the SQL Execution API when enabled by the dedicated APC rollout flag; `UseThriftClient=1` keeps Thrift, and `UseThriftClient=0` lets the rollout flag apply even when `TreatMetadataCatalogNameAsPattern=1` is set. Native `ARROW_BATCH` responses support inline single-batch and paginated results, plus external-link results. Known limitation: on all-purpose clusters `EnableQueryResultDownload=0` does not yet prevent external-link results.
- `DatabaseMetaData` methods `getCatalogs`, `getSchemas`, `getTables`, `getColumns`, `getFunctions`, `getPrimaryKeys` and `getCrossReference` now work on all-purpose cluster SQL Execution API sessions.
- APC SQL Execution API sessions now honor the negotiated protocol version: native parameters require V8, native parameter batches require V10, and older or missing versions omit native bindings to match Thrift behavior.

### Updated
- TIME columns on Thrift and SEA now report `Types.TIME` and return `java.sql.Time` from `getObject()` (use `getObject(column, LocalTime.class)` for exact fractions) instead of raw nanosecond counts on Thrift. Numeric getters on TIME, and `getString()` on complex values with invalid TIME data, now throw. ([#1831](https://github.com/databricks/databricks-jdbc/issues/1831))
- Updated bundled lz4-java to 1.12.1 to address GHSA-48mj-8f7c-7qfm.
- Updated bundled Commons Codec to 1.23.0 to address CVE-2026-119078.
- Updated bundled Guava to 33.8.0-jre to address CVE-2026-118042.
- Updated bundled Jackson to 2.18.12 to address CVE-2026-110879.
- Quote `OffsetDateTime` leaves in the text views of `DatabricksArray`, `DatabricksStruct`, and `DatabricksMap`.
- Paginated inline APC `ARROW_BATCH` results now use bounded background prefetching to reduce wait time while limiting batches held in memory.

### Fixed
- Fixed JDBC cursor state at the end of SQL Execution API Arrow and columnar results: after `next()` returns `false`, `isFirst()` and `isLast()` return `false` and `getRow()` returns `0`, and an empty result never reports `isAfterLast()` as `true`.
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
- `getTime(column, Calendar)` no longer returns some TIMESTAMP and TIMESTAMP_NTZ values with fractional seconds one second early when the JVM time zone is ahead of UTC.
- Preserve the exact value and declared scale of DECIMAL values nested in ARRAY, STRUCT and MAP results, returning BigDecimal objects and JSON numbers instead of rounded strings.
- Nested DECIMAL JSON numbers and DECIMAL MAP keys now use plain fixed-point spelling at the declared scale; string-key lookups must use that exact spelling.
- Accept zero-field `STRUCT<>` values (`{}`) in complex results with complex datatype support enabled.
- `getConnectionId()` for Thrift sessions on SQL warehouses now returns a Thrift (`t|...`) connection ID instead of a SQL Execution API (`s|...`) ID, so `Driver.closeConnection` closes the session through the Thrift client that created it.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
