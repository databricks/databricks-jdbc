# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated
- Updated bundled Netty to 4.2.22.Final to address CVE-2026-147424, CVE-2026-147409, CVE-2026-147416, and CVE-2026-147413.
- Updated bundled Jackson to 2.21.10 to address CVE-2026-142548, CVE-2026-142547, CVE-2026-150521, and CVE-2026-142546.
- Improved Arrow result read performance: STRING, DECIMAL, DATE, integer, floating-point and BOOLEAN column values are now read directly from Arrow buffers with a column reader resolved once per record batch. Returned values are unchanged.
- Improved time to first row for CloudFetch results read through the streaming chunk provider: record batches of a downloaded chunk are returned as soon as they are parsed instead of after the whole chunk, and are freed once the cursor moves past them.

### Fixed

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
