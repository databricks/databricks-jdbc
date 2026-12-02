# APC SEA live validation update, AC1–AC29 (2026-12-02)

Sanitized latest-stack retest evidence, incorporating the 2026-11-23 baseline, for the cumulative
JDBC stack through PR #1835. No credential, raw session ID, statement ID, cluster ID, or workspace
ID is recorded.

**Skip policy:** a live run may be marked **SKIP** only when blocked by an SC ticket under
[SC-256186](https://databricks.atlassian.net/browse/SC-256186). Other gaps are **PASS**,
**PARTIAL**, **FAIL**, or **BLOCKED**.

## Target

| Field | Value |
| --- | --- |
| Profile | `benchmarking-staging-aws-us-west-2` |
| Region | AWS us-west-2 staging |
| Runtime | `19.x-photon-scala2.13` |
| APC cluster | `RUNNING` |
| Warehouse | Temporary standard and Real-Time warehouses deleted; dogfood AC20 warehouse retained |
| Driver under test | `a06d222f7cb9aa43c7f66c72158ee353c06460b8` |

## AC1–AC29 matrix

| AC | Live outcome | Evidence / gate |
| --- | --- | --- |
| AC1 | **PASS** | Staging flag-OFF routed Thrift even with `UseThriftClient=0`; dogfood flag-ON routed SEA APC. Both passed `SELECT 1`. |
| AC2 | **PASS** | On flag-ON dogfood, APC SEA opened a session and `SELECT 1` passed; explicit Thrift control passed. |
| AC3 | **PASS** | Latest-stack retest: SEA execute and `Connection.getConnectionId()` passed with the required `a\|orgId\|clusterId\|sessionId` shape, and `Driver.closeConnection` closed that serialized session successfully. |
| AC4 | **PASS** | Ten JDBC values and classes matched Thrift exactly. |
| AC5 | **PASS** | After fixing APC metadata to use `INLINE_OR_EXTERNAL_LINKS`, the latest-stack retest returned catalogs/schemas/tables/columns successfully using `ARROW_STREAM` attachments and the expected metadata headers. |
| AC6 | **PASS** | Prepared scalar BIGINT and STRING binds returned expected values on SEA and Thrift. |
| AC7 | **BLOCKED** | Arrow-unavailable routing requires an AIX/PowerPC host and cannot be injected from this client. |
| AC8 | **PARTIAL** | With cloud download disabled, `UseBoundedSeaApi=0/1` selected SEA with `cloud_fetch=false` and bounded mode false/true respectively; `SELECT 1` passed. Inline-only multi-page validation remains gated by SC-258787. |
| AC9 | **BLOCKED** | Server APC-unsupported/KP001 responses cannot be injected from this client. |
| AC10 | **FAIL** | Latest-stack retest: diagnostics did not contain the token or cluster ID and connection/context strings were clean, but `DatabricksSession.toString()` still exposed the raw workspace ID. |
| AC11 | **PASS** | Dedicated standard and Real-Time warehouses each opened with the expected session mode, returned 100,000 ordered rows with checksum `4,999,950,000`, cancelled a running statement, reused the session, and closed cleanly. The six standard/Real-Time bounded/unbounded lifecycle wire-fixture cases passed with exact methods, URLs, bodies, and headers. Both temporary warehouses were deleted. |
| AC12 | **PASS** | SEA and Thrift each returned 100,000 ordered rows with identical checksum when direct results were disabled. |
| AC13 | **PASS** | SEA and Thrift returned identical type codes and classes for BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, DECIMAL, DATE, and TIMESTAMP. |
| AC14 | **PASS** | SEA and Thrift each returned 100,000 ordered rows with identical checksum, with direct results both enabled and disabled. |
| AC15 | **PASS** | One-row and empty-result schema passed; `SET spark.sql.ansi.enabled` returned a two-column row on both SEA and Thrift. |
| AC16 | **PASS** | The latest DBR 19 retest returned `ARROW_STREAM` attachments for all four metadata operations; the prior DBR 18 run returned `COLUMN_BASED_SET` with `columnar_data`. Both layouts produced the expected JDBC results. |
| AC17 | **PASS** | `EnableNativeBatching=1` inserted three parameter sets, returned three count entries, and persisted three rows. Scratch schema cleanup passed. |
| AC18 | **PASS** | `setQueryTimeout(1)` raised `DatabricksTimeoutException` on both routes. SEA reported `STATEMENT_EXECUTION_TIMEOUT`; Thrift reported `OPERATION_TIMEOUT_ERROR`. |
| AC19 | **PASS** | `UseThriftClient=0` deferred APC routing to the server flag: staging flag-OFF selected Thrift and dogfood flag-ON selected SEA. `UseThriftClient=1` selected Thrift; all probes passed `SELECT 1`. |
| AC20 | **PASS** | Warehouse routing followed only `enableSqlExecForJdbc`: staging evaluated APC=false/warehouse=true and selected `SEA_WAREHOUSE`; dogfood evaluated APC=true/warehouse=false and selected Thrift. Both passed `SELECT 1`. The dogfood connection required the warehouse-advertised host and a token minted for that host; the shared SPOG token had the wrong audience. |
| AC21 | **PASS** | `TreatMetadataCatalogNameAsPattern=1` selected Thrift on both flag-OFF staging and flag-ON dogfood, while dogfood without that option selected SEA. All probes passed `SELECT 1`. |
| AC22 | **PASS** | The first statement committed, the intentionally invalid second statement failed, and the third did not execute. The DDL vehicle also passed over APC SEA and Thrift; SC-258842 is closed. |
| AC23 | **BLOCKED** | A CreateSession response without `negotiated_protocol_version` cannot be injected from this client. |
| AC24 | **PASS** | With heartbeat enabled at a 10-second interval, a completed APC result remained open for 35 seconds and emitted zero statement GET/status requests. |
| AC25 | **PASS** | Latest-stack retest produced the required round-trippable compound session ID and `Driver.closeConnection` successfully closed through the APC backend-compute target. |
| AC26 | **PASS** | An ordinary non-metadata `SELECT 1` sent `format=ARROW_BATCH`; the returned manifest was also `ARROW_BATCH`, and the row passed. Nineteen focused wire-model and result-factory format cases passed. JDBC metadata operations remain intentionally `ARROW_STREAM`. |
| AC27 | **PASS** | The original sustained run produced seven RUNNING polls and one terminal poll with zero RUNNING result-payload bytes. Latest-stack direct-results enabled/disabled runs each returned 100,000 ordered rows with checksum `4,999,950,000`; the dogfood runtime lacks the probe's `sleep` function, so the sustained wire fixture was not repeated there. |
| AC28 | **PASS** | Live SAFE config is default OFF with a dogfood override ON. Driver evaluation selected Thrift by default on staging and SEA APC by default on dogfood. |
| AC29 | **FAIL** | Retest unchanged: scalar/native-batch behavior passed, but an ARRAY supplied through `setObject` produced generic `DatabricksSQLFeatureNotSupportedException` / `UNSUPPORTED_OPERATION` / vendor code 0 instead of `UNSUPPORTED_APC_PARAMETER` / code 1045. No query executed. |

## SC follow-up

| AC | Ticket | Summary | Status |
| --- | --- | --- | --- |
| AC5, AC16 | [SC-256188](https://databricks.atlassian.net/browse/SC-256188) | Reyder metadata formats | Done; Arrow attachments verified on DBR 19 and `columnar_data` verified on DBR 18 |
| AC8 inline-only paging | [SC-258787](https://databricks.atlassian.net/browse/SC-258787) | Honor APC cloud-download setting | Verify live |
| AC22 DDL vehicle | [SC-258842](https://databricks.atlassian.net/browse/SC-258842) | APC DDL result manifest has no schema | Done; APC SEA and Thrift DDL retests passed |

## Finding: APC SEA connection lifecycle

| Route | Operation | Outcome |
| --- | --- | --- |
| APC SEA | Open, then `SELECT 1` | Pass |
| APC SEA | `Connection.getConnectionId()` | Pass: required four-part compound ID shape |
| APC SEA | `Driver.closeConnection()` with that ID | Pass |
| APC Thrift | Same operations | Pass |

The compound ID now carries the APC compute target through the complete close-by-ID lifecycle.

## Finding: APC metadata disposition retest

The fixed cumulative stack uses `INLINE_OR_EXTERNAL_LINKS` for APC metadata. All four targeted
metadata operations passed against dogfood with `ARROW_STREAM` attachments: catalogs returned
5,171 rows, schemas and tables returned one row each, and columns returned eight rows.

## Finding: APC session diagnostics expose workspace ID

| Surface | Token | Workspace ID | Cluster ID |
| --- | --- | --- | --- |
| INFO telemetry output | Not present | Not present | Not present |
| Connection/context `toString()` | Not present | Not present | Not present |
| Session `toString()` | Not present | **Present** | Not present |

This violates AC10's requirement that session stringification not expose the raw APC org/workspace ID.

## Finding: APC complex-parameter error contract

| Route | Operation | Outcome |
| --- | --- | --- |
| APC SEA | `PreparedStatement.setObject` with ARRAY | Rejected locally with `UNSUPPORTED_OPERATION`, vendor code 0 |
| APC SEA expected | Same | `UNSUPPORTED_APC_PARAMETER`, vendor code 1045, with no execute request |

The rejection is local and prevents execution, but it does not meet the APC-specific error contract.

## Counts

| Outcome | Count |
| --- | ---: |
| PASS | 23 |
| PARTIAL | 1 |
| FAIL | 2 |
| SKIP | 0 |
| BLOCKED | 3 |
| NOT RUN | 0 |

## Dogfood flag-ON run

| Mode | Option | Observed protocol | Route reason | `SELECT 1` |
| --- | --- | --- | --- | --- |
| flag-default | none | SEA_APC (`DatabricksSdkClient`) | Not exposed by current build | pass |
| thrift-override | `UseThriftClient=1` | THRIFT (`DatabricksThriftServiceClient`) | Not exposed by current build | pass |
| sea-override | `UseThriftClient=0` | SEA_APC (`DatabricksSdkClient`) | Not exposed by current build | pass |
| sea-pattern | `TreatMetadataCatalogNameAsPattern=1` | THRIFT (`DatabricksThriftServiceClient`) | Not exposed by current build | pass |

## Parity

| Probe | APC Thrift | APC SEA | Verdict |
| --- | --- | --- | --- |
| Routing and `SELECT 1` | Pass | Pass | Parity for query execution and close-by-ID lifecycle |
| Query execution and paging | 100k rows pass, direct results on/off | 100k rows pass, direct results on/off | Ordered row count and checksum match |
| Types and values | Pass | Pass | Full parity for the ten-type live probe |
| Parameters and batches | Scalar pass | Scalar and native batch pass | Complex rejection occurs locally but returns the wrong error contract |
| Metadata | Prior 51/1/1/8 rows for catalogs/schemas/tables/columns | Latest retest returned 5,171/1/1/8 rows with `ARROW_STREAM`; prior DBR 18 returned `columnar_data` | JDBC-visible parity and both response layouts pass |
| Timeout and lifecycle | Timeout exception pass (`OPERATION_TIMEOUT_ERROR`) | Timeout exception pass (`STATEMENT_EXECUTION_TIMEOUT`) | Exception class parity; SQL state differs |
