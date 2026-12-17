# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated

### Fixed
- `setLargeMaxRows()` values above `Integer.MAX_VALUE` now return up to the requested number of rows on Thrift and SEA instead of a wrapped smaller limit. `getMaxRows()` returns `Integer.MAX_VALUE` for such values.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
