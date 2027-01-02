# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated
- Updated bundled Netty to 4.2.22.Final to address CVE-2026-147424, CVE-2026-147409, CVE-2026-147416, and CVE-2026-147413.
- Updated bundled Jackson to 2.21.10 to address CVE-2026-142548, CVE-2026-142547, CVE-2026-150521, and CVE-2026-142546.
- Removed unused Findbugs annotations dependency and scoped `jakarta.annotation-api` to `provided`.

### Fixed
- `setLargeMaxRows()` values above `Integer.MAX_VALUE` now return up to the requested number of rows on Thrift and SEA instead of a wrapped smaller limit. `getMaxRows()` returns `Integer.MAX_VALUE` for such values.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
