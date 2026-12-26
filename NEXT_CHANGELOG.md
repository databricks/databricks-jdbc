# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated
- Updated bundled Netty to 4.2.22.Final to address CVE-2026-147424, CVE-2026-147409, CVE-2026-147416, and CVE-2026-147413.
- Updated bundled Jackson to 2.21.10 to address CVE-2026-142548, CVE-2026-142547, CVE-2026-150521, and CVE-2026-142546.
- Reduced time to first row for CloudFetch results: rows of a chunk's first Arrow record batch are returned as soon as that batch is parsed, instead of after the whole chunk is downloaded and parsed.

### Fixed

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
