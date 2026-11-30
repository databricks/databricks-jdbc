# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated
- Updated bundled lz4-java to 1.12.1 to address GHSA-48mj-8f7c-7qfm.
- Updated bundled Commons Codec to 1.23.0 to address CVE-2026-119078.
- Updated bundled Guava to 33.8.0-jre to address CVE-2026-118042.
- Updated bundled Jackson to 2.18.12 to address CVE-2026-110879.
- **Compatibility:** Metadata search patterns now treat a raw backslash as the JDBC escape character on Thrift as well as SEA. Escape a literal backslash as `\\`: for example, the pattern `a\\b` matches the name `a\b` (`"a\\\\b"` in Java). Patterns without backslashes or single quotes are unchanged.

### Fixed
- Preserve String/Number digits for native scale-less DECIMAL/NUMERIC binds using inferred DECIMAL(p,s), rejecting invalid or unrepresentable values at bind time with SQLState INPUT_VALIDATION_ERROR (1015). With native parameters, bounded BigDecimals now use plain wire text and support negative scales (including setBigDecimal and batches); explicit-scale Number conversion preserves float and large-integer digits before rounding and rejects results exceeding 38 digits after rounding.
- Preserve explicit-scale DECIMAL/NUMERIC rounding with `supportManyParameters=1` without native wire limits, while rejecting nonzero decimal expansion beyond 10,000 rounded coefficient digits.

- `getBigDecimal(String, int)` now applies its scale argument like `getBigDecimal(int, int)`: values are rounded HALF_UP or zero-padded to the requested scale. Previously it returned the column's declared scale whatever scale was passed.
- Derive the workspace routing header from numeric all-purpose cluster HTTP paths when no explicit header or `?o=` value is present. Respect caller org-ID headers regardless of casing.
- String keys and values in MAP values returned by `getString()`/`getObject()` when complex datatype support is disabled (the default) are now JSON-escaped (for example `\"` and `\n`), and collated strings (`STRING COLLATE ...`) are quoted like `STRING`.
- Match literal backslashes and single quotes consistently in metadata schema, table, column and function search patterns on Thrift and SEA (#1598).

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
