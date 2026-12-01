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
- DECIMAL `getString()`, `getCharacterStream()`, `getAsciiStream()`/`getUnicodeStream()`, `getObject(..., String.class)` and String type-map conversions now return plain text (`0.0000001`/`0.0000000` instead of `1E-7`/`0E-7`), as does `getObject`'s String fallback for unsupported target classes (#1613). This also affects DECIMAL VALUE columns from `Array.getResultSet()`; exact nested scale, including Arrow's double-derived scale, remains tracked in #1854.
- Derive the workspace routing header from numeric all-purpose cluster HTTP paths when no explicit header or `?o=` value is present. Respect caller org-ID headers regardless of casing.
- String keys and values in MAP values returned by `getString()`/`getObject()` when complex datatype support is disabled (the default) are now JSON-escaped (for example `\"` and `\n`), and collated strings (`STRING COLLATE ...`) are quoted like `STRING`.
- Server cleanup failures are recorded without escaping `Statement.close()`, `ResultSet.close()` with `closeOnCompletion`, or `Connection.close()`, allowing remaining local resources and the session to be released. Local cleanup errors can still throw `SQLException`.
- Preserve signed years in exact JDK `java.sql.Date` and `Timestamp` parameter text for every native target type and DATE/TIMESTAMP interpolation, including `setTimestamp(int, Timestamp, Calendar)`. Extended positive years keep their unsigned text. Subclasses retain their own text, including batch snapshots.
- Bind region-based `ZonedDateTime` values as TIMESTAMP using their offset without the unsupported region suffix; other target types retain their original text.
- Include zero seconds in whole-minute `OffsetDateTime` and `ZonedDateTime` TIMESTAMP binds so midnight and truncated values round-trip.
- Escape quotes in non-String values interpolated as DATE or TIMESTAMP parameters.
- Decode TIME columns and nested TIME values on Thrift and SEA with exact clock text and JDBC TIME metadata. Thrift TIME columns now report Types.TIME and clock values instead of strings containing raw nanosecond counts, so numeric getters no longer return those counts.
- SEA JSON-inline TIME columns now return `java.sql.Time` instead of `String` from `getObject` and report `Types.TIME` instead of `Types.OTHER`; use `getObject(column, LocalTime.class)` for exact fractions.
- Report TIME fractional precision up to nanoseconds consistently with exact clock text and Arrow metadata.
- The legacy `ComplexDataTypeParser.formatComplexTypeString` helper raises `DatabricksDriverException` for invalid TIME data.
- Reuse parsed MAP metadata across rows and skip TIME classification for non-TIME keys and values.
- Avoid TIME-sidecar allocation for non-TIME map values, preserve explicit null TIME keys, and retain JSON parsing error codes in the legacy complex-type formatter.
- Preserve fractional milliseconds in `getTime(column, Calendar)` in JVM time zones ahead of UTC, including when reading TIMESTAMP columns.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
