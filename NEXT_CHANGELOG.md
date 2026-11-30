# NEXT CHANGELOG

## [Unreleased]

### Added

### Updated
- Updated bundled lz4-java to 1.12.1 to address GHSA-48mj-8f7c-7qfm.
- Updated bundled Commons Codec to 1.23.0 to address CVE-2026-119078.
- Updated bundled Guava to 33.8.0-jre to address CVE-2026-118042.
- Updated bundled Jackson to 2.18.12 to address CVE-2026-110879.

### Fixed

- Fixed revoked server certificates being accepted when `CheckCertRevocation=1` or `AcceptUndeterminedRevocation=0` was set and the connection used the default Java trust store (no `SSLTrustStore`, `UseSystemTrustStore` or `AllowSelfSignedCerts`). These connections now check revocation for queries (Thrift and SEA), CloudFetch downloads, telemetry and authentication. If the driver cannot reach the certificate's OCSP or CRL server, the connection now fails. This includes networks where outbound traffic only goes through `UseProxy`, because Java's revocation checks do not use the driver's proxy. To keep these connections working, set `AcceptUndeterminedRevocation=1`, allow direct access to the revocation servers, or set the JVM `http.proxyHost` property. Connections that set neither property, or that set `AcceptUndeterminedRevocation=1`, behave as before. Asynchronous volume uploads still do not check revocation.
- Derive the workspace routing header from numeric all-purpose cluster HTTP paths when no explicit header or `?o=` value is present. Respect caller org-ID headers regardless of casing.
- String keys and values in MAP values returned by `getString()`/`getObject()` when complex datatype support is disabled (the default) are now JSON-escaped (for example `\"` and `\n`), and collated strings (`STRING COLLATE ...`) are quoted like `STRING`.

---
*Note: When making changes, please add your change under the appropriate section
with a brief description.*
