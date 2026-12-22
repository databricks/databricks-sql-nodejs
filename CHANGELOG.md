# Release History

## Unreleased

- Kernel backend: `persistence` (custom OAuth token store) is supported for U2M. The kernel calls it in place of its disk cache. M2M and Azure service principal still reject it. This needs a kernel native binding that includes the U2M token-store surface; the currently pinned native packages do not, so installs on them fail with a clear error when `persistence` is set. Customer npm installs need a follow-up bump to a published native package.
  With `persistence` set, the kernel disk cache (`tokenCacheEnabled`) is not used. On Azure hosts that Thrift authenticates with Microsoft Entra (`useDatabricksOAuthInAzure` unset), the kernel ignores `persistence` and logs a warning; tokens are then cached as without `persistence` (in memory, or on disk with `tokenCacheEnabled`). A token refreshed in the background is saved asynchronously, so it can be lost if the process exits right after the last query.

- Upgrade `open` (the OAuth browser opener) from 8.4.2 to 11.0.4 to clear CVE-2026-119025 (PowerShell command injection on Windows and WSL). `open` 11 is ESM-only, so the driver loads it only when the default browser opener first runs; `require('@databricks/sql')` keeps working in CommonJS environments without require(esm), such as Jest. Opening the browser for OAuth U2M needs require(esm), which every supported Node.js version enables by default. If the browser cannot be launched, the OAuth callback server now stops before the error is re-thrown.

- Kernel backend: support Volume `PUT`, `GET` and `REMOVE` when `stagingAllowedLocalPath` is set.

## 3.2.0

- Upgrade the kernel backend to [kernel 1.7.0](https://github.com/databricks/databricks-sql-kernel/releases/tag/v1.7.0). TLS connections offer post-quantum key exchange by default; set `DATABRICKS_KERNEL_DISABLE_PQC=1` to disable it.
- Kernel metadata preserves null or empty table types instead of defaulting them to `TABLE`; kernel errors and logs redact credentials in proxy URLs.
- Kernel backend: `authType: 'custom'`, `'token-provider'` and `'external-token'` now work, including `enableTokenFederation`; the deprecated second-argument provider also takes precedence over `authType`.
- Preserve wide negative DECIMAL values exactly with `preserveBigNumericPrecision: true`, including nested arrays and structs, on both backends. The default number conversion is unchanged.
- Kernel backend: `port` is passed to the kernel as is, so a custom port works over HTTPS as on Thrift. IPv6 hosts need brackets; an invalid port or host fails with a `ParameterError`.
- Honor client and per-statement `useLZ4Compression` in the kernel backend.
- Release completed Thrift CloudFetch body-reader listeners so idle connections do not retain downloaded result buffers.
- **Behavior change:** Thrift `getSchema()` and `getResultMetadata().schema` return `{ columns: [] }` for statements without output columns when Arrow metadata has no fields. Check `columns.length` before indexing. `getMetadata()` and responses without Arrow metadata (including `arrowEnabled: false` and older protocols) retain the `Result STRING` placeholder. (#651)
- Fix `fetchAll()` and `fetchChunk()` hanging on column-based results with an empty or missing schema. (#651)
- Kernel backend: support SOCKS proxies through the `proxy` option.

## 3.1.0

- Upgrade to [kernel 1.5.0](https://github.com/databricks/databricks-sql-kernel/releases/tag/v1.5.0): fix CloudFetch pagination, ordering and cancellation, paged inline Arrow results with CloudFetch disabled, and affected-row counts.
- Kernel: release statement/connection resources promptly on close, avoid duplicate OAuth requests after failure and redundant status/telemetry work, fail fast on TLS certificate errors, and redact CloudFetch URL query strings from errors/logs. Includes Arrow and Quinn dependency security updates.
- Add `rowMode: 'array'` to retain columns with duplicate names; object mode now warns about duplicates.
- Add `Symbol.asyncDispose` and the `asyncDisposable()` helper for clients, sessions and operations.
- Add `https: false` for plain HTTP connections over trusted local/private links.
- Speed up Arrow row conversion and large-result fetching by reducing copying, intermediate decimal strings and batch-processing overhead.
- Thrift OAuth now honors `oauthScopes` for M2M (instead of `all-apis`) and U2M (instead of `sql offline_access`). Persisted tokens with different recorded scopes are replaced; U2M requires a new browser login. Token federation now honors proxy/TLS options.
- **Proxy TLS compatibility:** honor custom CAs, mTLS and certificate verification on Thrift proxy connections, including HTTPS proxies. Disable verification explicitly with `checkServerCertificate: false`; `NODE_TLS_REJECT_UNAUTHORIZED=0` no longer disables it.
- Send `customHeaders` on all Thrift requests; reject invalid headers and prevent overrides of driver-managed headers.
- Bound Thrift CloudFetch downloads and retry backoff by `retriesTimeout` (default 15 minutes). Abort timed-out downloads with `RetryError` / `TIMEOUT_EXCEEDED`; retry errors now include the last HTTP/network failure.
- Honor `useCloudFetch: false` and `cloudFetchConcurrentDownloads` in kernel sessions. Concurrency defaults to 16, requires a positive safe integer, and can be overridden by explicit chunk settings.
- Retry Thrift `ExecuteStatement` connection failures only when the request has not been sent, within the existing retry budget.
- Preserve typed kernel polling/fetch errors and expose server details/kernel causes. Closing finished operations is now best effort; closing unfinished operations still reports failures.
- Preserve `DECIMAL` parameter precision/scale, including exponent forms and large `Int64` values; reject invalid or non-scalar parameters with `ParameterError`.
- Kernel: report untyped NULL columns as STRING and reject `getPrimaryKeys()` calls without a `tableName` with `ParameterError`.
- Write `databricks-sql-nodejs.log` when `DBSQLLogger`'s `filepath` is a directory; fall back to console with `DBSQL_LOG_FILE_UNAVAILABLE` if file logging fails.
- Limit error telemetry to error class and SQLSTATE; add result-delivery and compression metadata to statement telemetry.
- **Thrift compatibility:** upgrade to 0.25 to restore CommonJS/Jest loading. Callback-less `thrift.TCLIService` client calls and promise-returning processor handlers now use native Promises. Replace Q-only methods such as `.fail()` / `.fin()` with `.catch()` / `.finally()`, and handle rejections, which now follow Node's default crash behavior. The Promise migration leaves `DBSQLClient` unchanged.

## 3.0.0

- Upgrade the native kernel backend to 1.4.0.
- **Breaking:** require Node.js versions containing the CVE-2026-111497 Brotli decoder fix: 22.23.4+, 24.22.1+, or 26.12.1+. Node.js 20, 23, and 25 are no longer supported because those end-of-life lines have no fix.
- Return empty results with the standard schema from Thrift `getPrimaryKeys()` when a catalog, schema, or table is missing, instead of throwing. (#553)
- Update locked `follow-redirects` and `serialize-javascript` versions to remediate security findings.

## 2.4.0

- Upgrade the native kernel backend to 1.3.0, including security fixes in the SQL kernel bindings.
- Update locked `follow-redirects` and `ip-address` versions to remediate security findings.

## 2.3.0

- Upgrade the native kernel backend to 1.2.0.
- Add the `enableGeoSpatialSupport` option (default `false`): kernel GEOMETRY / GEOGRAPHY results return WKT / EWKT by default, or `{ srid, wkb }` when enabled.
- Preserve DECIMAL precision and scale in kernel result metadata.
- Add `escapeMetadataCatalogName` (default `false`) to escape catalog underscores in metadata requests.
- Fix `getFunctions()` catalog metadata and required-name validation; accept omitted or empty namespaces in kernel `getPrimaryKeys()`.
- Generalize the driver feature-flag cache and initialize it independently of telemetry.
- Update security overrides for `brace-expansion` and `ip-address`.

## 2.2.0

- Upgrade the kernel backend native packages to 1.1.0; the kernel dependency is now stable and no longer experimental.
- Automatically recover default Thrift connections to Reyden/Real-Time SQL warehouses onto the kernel backend while preserving structured SQL errors. (#523)

## 2.1.0

- **Security behavior change:** verify Thrift TLS certificates by default; add custom CA and mTLS options. (#463)
- Upgrade the kernel backend to native package 1.0.0, including `getTypeInfo()` parity and interval-type fixes. (#512, #514, #516)
- Add kernel Azure Entra authentication, static-token federation, and optional U2M token caching. (#501, #505, #509, #513)
- Forward telemetry options to the kernel backend. (#506)
- Add `disableRowMaterialization` for fetch-throughput benchmarks. (#465)
- Add a connection-parameter reference comparing Thrift and SEA/kernel. (#457)

## 2.0.0

**Breaking changes — completes the security cleanup that 1.17.0 could not do without breaking changes.**

- **`engines.node` raised to `>=20.0.0`** (was `>=14`). Node 14/16/18 are dropped. Node 14 (EOL 2023-04), 16 (EOL 2023-09), and 18 (EOL 2025-04) are all past upstream end-of-life. The `>=20` floor is also the minimum for the patched `serialize-javascript` (dev) — see below — and comfortably clears the kernel backend's own Node 18 requirement.
- **`thrift` `^0.16.0` → `^0.23.0`** — clears GHSA-r67j-r569-jrwp (HIGH) and GHSA-526f-jxpj-jmg2. A direct runtime dep whose fix is a major bump.
- **`uuid` `^9.0.0` → `^11.1.1`** — clears GHSA-w5hq-g745-h8pq (HIGH 7.5). uuid 11 dual-publishes ESM+CJS; the driver's CJS `dist/` continues to `require('uuid')` unchanged. An `overrides` pin holds thrift's transitive uuid at 11 (uuid 13 is ESM-only and would break `require()`).

**Security:** with the above plus the `overrides` block carried from 1.17.0 (and `serialize-javascript` pinned to the patched `^7.0.5`, which requires Node ≥20), OSV-Scanner reports **zero findings** — 0 CRITICAL / 0 HIGH / 0 MED / 0 LOW.

Closes #370.

## 1.17.0

**Security (non-breaking):** clears the non-breaking OSV-Scanner findings via a `package.json` `overrides` block plus a coherent dev-toolchain bump (`mocha`, `eslint`) — **2 CRITICAL** (`basic-ftp`, `form-data`) plus the transitively-fixable HIGH/MED/LOW (`ws`, `@75lb/deep-merge`, `ip-address`, and the mocha-tree deps `braces`/`micromatch`/`cross-spawn`/`minimatch`/`glob`/`@babel/*`/`js-yaml`/`path-to-regexp`). No engine or runtime-API changes — a drop-in patch so consumers can clear critical/high scanner alerts without adopting the breaking `2.0.0` bump.

Known residual findings, all deferred because they can't be fixed without a breaking change (addressed in `2.0.0`, databricks/databricks-sql-nodejs#390):

- `thrift` and `uuid` (HIGH) — direct runtime deps whose fixes are SemVer-major bumps (thrift 0.16→0.23, uuid 9→11).
- `serialize-javascript` (dev-only) — its only patched versions (7.0.3+) require Node ≥20, which this release's non-breaking `>=14` floor can't adopt. Dev-only: it's a test-reporter dependency, never present in the published tarball, never runs on a consumer machine.

Closes #386, #263.

## 1.16.0

- **New: optional kernel backend (`useKernel: true`).** Adds an alternative connection path backed by the native `@databricks/databricks-sql-kernel` client (a Rust core exposed via napi-rs), shipped as prebuilt per-platform packages (linux x64/arm64 gnu+musl, macOS x64/arm64, Windows x64/arm64) pulled in automatically as optional dependencies. The kernel talks to Databricks over the **SEA (Statement Execution API) HTTP transport** — not Thrift — with CloudFetch and inline-Arrow result fetching, through the same `DBSQLClient` surface. Supports PAT and OAuth (M2M/U2M) auth. Requires Node >= 18; on older Node the binding is not loaded and `useKernel: true` raises a clear error directing you to the Thrift backend. The default backend remains Thrift — opt in per connection. (databricks/databricks-sql-nodejs#378, #380, #409, #410, #411, #412, #416, #428, #434 by @msrathore-db)
- Kernel backend behavior is aligned with Thrift so application code works the same either way: named/positional query parameters, metadata calls, TLS/mTLS with a custom CA, custom headers and user-agent, HTTP/SOCKS proxy and socket timeout, configurable retry/backoff, session query tags, async submit + `cancel()`, operation id/schema, and INTERVAL/type parity. Kernel logs surface through the same `DBSQLLogger` sink. (databricks/databricks-sql-nodejs#417, #420, #421, #426, #430, #431 by @msrathore-db)
- Make retry-policy knobs (max attempts, min/max backoff, overall timeout) configurable via `connect()` for both backends (databricks/databricks-sql-nodejs#433 by @msrathore-db)
- Retry transient network errors and fix a CloudFetch prefetch promise-rejection leak (databricks/databricks-sql-nodejs#424 by @msrathore-db)
- Telemetry: emit `sql_operation`, `auth_type`, and `driver_connection_params` (databricks/databricks-sql-nodejs#396 by @samikshya-db)

## 1.15.0

- Add SPOG routing support: parse `?o=<workspaceId>` from `httpPath` and inject `x-databricks-org-id` on Thrift, telemetry, and feature-flag requests. Expose `customHeaders` on `ConnectionOptions` for caller-supplied headers (databricks/databricks-sql-nodejs#391 by @samikshya-db)
- Telemetry: enable by default with feature-flag-controlled priority, and fix final-flush dropping on `client.close()` due to a close-ordering bug (databricks/databricks-sql-nodejs#327, #391 by @samikshya-db)
- Fix Azure AD OAuth: tenant-aware discovery URL and correct scope resource (databricks/databricks-sql-nodejs#363 by @msrathore-db)
- Fix: use a valid SPDX license identifier in `package.json` (databricks/databricks-sql-nodejs#389 by @sreekanth-db)

## 1.14.0

- Add statement-level query tag support (databricks/databricks-sql-nodejs#366 by @sreekanth-db)
- Add AI coding agent detection to User-Agent header (databricks/databricks-sql-nodejs#333 by @vikrantpuppala)
- Internal: telemetry infrastructure improvements — circuit breaker, feature flag cache, telemetry client management (off by default) (databricks/databricks-sql-nodejs#325, #326, #362)

## 1.13.0

- Add token federation support with custom token providers (databricks/databricks-sql-nodejs#318, databricks/databricks-sql-nodejs#319, databricks/databricks-sql-nodejs#320 by @madhav-db)
- Add metric view metadata support (databricks/databricks-sql-nodejs#312 by @shivam2680)
- Fix: Avoid calling require('lz4') if it's really not required (databricks/databricks-sql-nodejs#316 by @ikkala)
- Add telemetry foundation (off by default) (databricks/databricks-sql-nodejs#324 by @samikshya-db)
- Telemetry event emission and per-host aggregation (databricks/databricks-sql-nodejs#327 by @samikshya-db).
  **Default change:** `telemetryEnabled` now defaults to `true` (gated by a remote feature flag).
  To opt out programmatically, pass `telemetryEnabled: false` to `connect()`.
  To disable globally without code changes, set the environment variable
  `DATABRICKS_TELEMETRY_DISABLED` to one of `1`, `true`, `yes`, or `on`
  (case-insensitive). Other values (empty, `0`, `false`, etc.) are ignored
  — the runtime config takes precedence.

## 1.12.0

- Support for session parameters (databricks/databricks-sql-nodejs#307 by @sreekanth-db)
- Add metric logging for cloud fetch (databricks/databricks-sql-nodejs#305 by @shivam2680)

## 1.11.0

- Enable cloud fetch by default (databricks/databricks-sql-nodejs#287)
- Added `useLZ4Compression` in `ExecuteStatementOptions` making compression configurable (databricks/databricks-sql-nodejs#288)
- Improve handling of extra `/` in URLs. Fixes [#284](https://github.com/databricks/databricks-sql-nodejs/issues/284) (databricks/databricks-sql-nodejs#290)
- Add thrift protocol version handling for driver features (databricks/databricks-sql-nodejs#292)
- Cleanup thrift fields that might be deprecated/removed in the future (databricks/databricks-sql-nodejs#295)
- Add lenient LZ4 check to handle dependecy errors gracefully. Fixes [#289](https://github.com/databricks/databricks-sql-nodejs/issues/289) [#275](https://github.com/databricks/databricks-sql-nodejs/issues/275) [#266](https://github.com/databricks/databricks-sql-nodejs/issues/266) [#270](https://github.com/databricks/databricks-sql-nodejs/issues/270) (databricks/databricks-sql-nodejs#298)

## 1.10.0

- Rename `clientId` parameter to `userAgentEntry` in connect call to standardize across sql drivers (databricks/databricks-sql-nodejs#281)

## 1.9.0

- Support iterable interface for IOperation (databricks/databricks-sql-nodejs#252)
- Allow any number type (number, bigint, Int64) for `maxRows` and `queryTimeout` (databricks/databricks-sql-nodejs#255)
- Support streaming query results via Node.js streams (databricks/databricks-sql-nodejs#262)
- Add custom auth headers into cloud fetch request (databricks/databricks-sql-nodejs#267)
- Support OAuth on databricks.azure.cn (databricks/databricks-sql-nodejs#271)
- Fix: Fix the type check in polyfills.ts (databricks/databricks-sql-nodejs#254)

## 1.8.4

- Fix: proxy agent unintentionally overwrites protocol in URL (databricks/databricks-sql-nodejs#241)
- Improve `Array.at`/`TypedArray.at` polyfill (databricks/databricks-sql-nodejs#242 by @barelyhuman)
- UC Volume ingestion: stream files instead of loading them into memory (databricks/databricks-sql-nodejs#247)
- UC Volume ingestion: improve behavior on SQL `REMOVE` (databricks/databricks-sql-nodejs#249)
- Expose session and query ID (databricks/databricks-sql-nodejs#250)
- Make `lz4` module optional so package manager can skip it when cannot install (databricks/databricks-sql-nodejs#246)

## 1.8.3

- Improved retry behavior (databricks/databricks-sql-nodejs#230)
- Fix: in some cases library returned too many results (databricks/databricks-sql-nodejs#239)

## 1.8.2

Improved results handling when running queries against older DBR versions (databricks/databricks-sql-nodejs#232)

## 1.8.1

Security fixes:

> An issue in all published versions of the NPM package ip allows an attacker to execute arbitrary code and
> obtain sensitive information via the isPublic() function. This can lead to potential Server-Side Request
> Forgery (SSRF) attacks. The core issue is the function's failure to accurately distinguish between
> public and private IP addresses.

## 1.8.0

### Highlights

- Retry failed CloudFetch requests (databricks/databricks-sql-nodejs#211)
- Fixed compatibility issues with Node@14 (databricks/databricks-sql-nodejs#219)
- Support Databricks OAuth on Azure (databricks/databricks-sql-nodejs#223)
- Support Databricks OAuth on GCP (databricks/databricks-sql-nodejs#224)
- Support LZ4 compression for Arrow and CloudFetch results (databricks/databricks-sql-nodejs#216)
- Fix OAuth M2M flow on Azure (databricks/databricks-sql-nodejs#228)

### OAuth on Azure

Some Azure instances now support Databricks native OAuth flow (in addition to AAD OAuth). For a backward
compatibility, library will continue using AAD OAuth flow by default. To use Databricks native OAuth,
pass `useDatabricksOAuthInAzure: true` to `client.connect()`:

```ts
client.connect({
  // other options - host, port, etc.
  authType: 'databricks-oauth',
  useDatabricksOAuthInAzure: true,
  // other OAuth options if needed
});
```

Also, we fixed issue with AAD OAuth when wrong scopes were passed for M2M flow.

### OAuth on GCP

We enabled OAuth support on GCP instances. Since it uses Databricks native OAuth,
all the options are the same as for OAuth on AWS instances.

### CloudFetch improvements

Now library will automatically attempt to retry failed CloudFetch requests. Currently, the retry strategy
is quite basic, but it is going to be improved in the future.

Also, we implemented a support for LZ4-compressed results (Arrow- and CloudFetch-based). It is enabled by default,
and compression will be used if server supports it.

## 1.7.1

- Fix "Premature close" error which happened due to socket limit when intensively using library
  (databricks/databricks-sql-nodejs#217)

## 1.7.0

- Fixed behavior of `maxRows` option of `IOperation.fetchChunk()`. Now it will return chunks
  of requested size (databricks/databricks-sql-nodejs#200)
- Improved CloudFetch memory usage and overall performance (databricks/databricks-sql-nodejs#204,
  databricks/databricks-sql-nodejs#207, databricks/databricks-sql-nodejs#209)
- Remove protocol version check when using query parameters (databricks/databricks-sql-nodejs#213)
- Fix `IOperation.hasMoreRows()` behavior to avoid fetching data beyond the end of dataset.
  Also, now it will work properly prior to fetching first chunk (databricks/databricks-sql-nodejs#205)

## 1.6.1

- Make default logger singleton (databricks/databricks-sql-nodejs#199)
- Enable `canUseMultipleCatalogs` option when creating session (databricks/databricks-sql-nodejs#203)

## 1.6.0

### Highlights

- Added proxy support (databricks/databricks-sql-nodejs#193)
- Added support for inferring NULL values passed as query parameters (databricks/databricks-sql-nodejs#189)
- Fixed bug with NULL handling for Arrow results (databricks/databricks-sql-nodejs#195)

### Proxy support

This feature allows to pass through proxy all the requests library makes. By default, proxy is disabled.
To enable proxy, pass a configuration object to `DBSQLClient.connect`:

```ts
client.connect({
    // pass host, path, auth options as usual
    proxy: {
      protocol: 'http',  // supported protocols: 'http', 'https', 'socks', 'socks4', 'socks4a', 'socks5', 'socks5h'
      host: 'localhost', // proxy host (string)
      port: 8070,        // proxy port (number)
      auth: {            // optional proxy basic auth config
        username: ...
        password: ...
      },
    },
  })
```

**Note**: using proxy settings from environment variables is currently not supported

## 1.5.0

### Highlights

- Added OAuth M2M support (databricks/databricks-sql-nodejs#168, databricks/databricks-sql-nodejs#177)
- Added named query parameters support (databricks/databricks-sql-nodejs#162, databricks/databricks-sql-nodejs#175)
- `runAsync` options is now deprecated (databricks/databricks-sql-nodejs#176)
- Added staging ingestion support (databricks/databricks-sql-nodejs#164)

### Databricks OAuth support

Databricks OAuth support added in v1.4.0 is now extended with M2M flow. To use OAuth instead of PAT, pass
a corresponding auth provider type and options to `DBSQLClient.connect`:

```ts
// instantiate DBSQLClient as usual

client.connect({
  // provide other mandatory options as usual - e.g. host, path, etc.
  authType: 'databricks-oauth',
  oauthClientId: '...', // optional - overwrite default OAuth client ID
  azureTenantId: '...', // optional - provide custom Azure tenant ID
  persistence: ...,     // optional - user-provided storage for OAuth tokens, should implement OAuthPersistence interface
})
```

U2M flow involves user interaction - the library will open a browser tab asking user to log in. To use this flow,
no other options are required except for `authType`.

M2M flow does not require any user interaction, and therefore is a good option, say, for scripting. To use this
flow, two extra options are required for `DBSQLClient.connect`: `oauthClientId` and `oauthClientSecret`.

Also see [Databricks docs](https://docs.databricks.com/en/dev-tools/auth.html#oauth-machine-to-machine-m2m-authentication)
for more details about Databricks OAuth.

### Named query parameters

v1.5.0 adds a support for [query parameters](https://docs.databricks.com/en/sql/language-manual/sql-ref-parameter-marker.html).
Currently only named parameters are supported.

Basic usage example:

```ts
// obtain session object as usual

const operation = session.executeStatement('SELECT :p1 AS "str_param", :p2 AS "number_param"', {
  namedParameters: {
    p1: 'Hello, World',
    p2: 3.14,
  },
});
```

The library will infer parameter types from passed primitive objects. Supported data types include booleans, various
numeric types (including native `BigInt` and `Int64` from `node-int64`), native `Date` type, and string.

It's also possible to explicitly specify the parameter type by passing `DBSQLParameter` instances instead of primitive
values. It also allows one to use values that don't have a corresponding primitive representation:

```ts
import { ..., DBSQLParameter, DBSQLParameterType } from '@databricks/sql';

// obtain session object as usual

const operation = session.executeStatement('SELECT :p1 AS "date_param", :p2 AS "interval_type"', {
  namedParameters: {
    p1: new DBSQLParameter({
      value: new Date('2023-09-06T03:14:27.843Z'),
      type: DBSQLParameterType.DATE, // by default, Date objects are inferred as TIMESTAMP, this allows to override the type
    }),
    p2: new DBSQLParameter({
      value: 5, // INTERVAL '5' DAY
      type: DBSQLParameterType.INTERVALDAY
    }),
  },
});
```

Of course, you can mix primitive values and `DBSQLParameter` instances.

### `runAsync` deprecation

Starting with this release, the library will execute all queries asynchronously, so we have deprecated
the `runAsync` option. It will be completely removed in v2. So you should not use it going forward and remove all
the usages from your code before version 2 is released. From user's perspective the library behaviour won't change.

### Data ingestion support

This feature allows you to upload, retrieve, and remove unity catalog volume files using SQL `PUT`, `GET` and `REMOVE` commands.

## 1.4.0

- Added Cloud Fetch support (databricks/databricks-sql-nodejs#158)
- Improved handling of closed sessions and operations (databricks/databricks-sql-nodejs#129).
  Now, when session gets closed, all operations associated with it are immediately closed.
  Similarly, if client gets closed - all associated sessions (and their operations) are closed as well.

**Notes**:

Cloud Fetch is disabled by default. To use it, pass `useCloudFetch: true`
to `IDBSQLSession.executeStatement()`. For example:

```ts
// obtain session object as usual
const operation = session.executeStatement(query, {
  runAsync: true,
  useCloudFetch: true,
});
```

Note that Cloud Fetch is effectively enabled only for really large datasets, so if
the query returns only few thousands records, Cloud Fetch won't be enabled no matter
what `useCloudFetch` setting is. Also gentle reminder that for large datasets
it's better to use `fetchChunk` instead of `fetchAll` to avoid OOM errors:

```ts
do {
  const chunk = await operation.fetchChunk({ maxRows: 100000 });
  // process chunk here
} while (await operation.hasMoreRows());
```

## 1.3.0

- Implemented automatic retry for some HTTP errors (429, 503) (databricks/databricks-sql-nodejs#127)
- Implemented request timeout + added option to configure it (databricks/databricks-sql-nodejs#148)
- Added OAuth (U2M) support for AWS and Azure (databricks/databricks-sql-nodejs#147 and databricks/databricks-sql-nodejs#154)
- Fixed bug: for Arrow results, `null` values were ignored (@ivan-parada databricks/databricks-sql-nodejs#151)

## 1.2.1

- Added Azure AD support (databricks/databricks-sql-nodejs#126)
- Improved direct results handling (databricks/databricks-sql-nodejs#134)
- Updated API endpoint references in docs and samples (databricks/databricks-sql-nodejs#137)
- Code refactoring to improve maintainability

## 1.2.0

- Added Apache Arrow support (databricks/databricks-sql-nodejs#94)
- Auth provider is now configurable (databricks/databricks-sql-nodejs#120)

## 1.1.1

- Fix: patch needed for improved error handling wasn't applied when installing 1.1.0

## 1.1.0

- Fix: now library will not attempt to parse column names and will use ones provided by server
  (databricks/databricks-sql-nodejs#84)
- Better error handling: more errors can now be handled in specific `.catch()` handlers instead of being
  emitted as a generic `error` event (databricks/databricks-sql-nodejs#99)
- Fixed error logging bug (attempt to serialize circular structures) (databricks/databricks-sql-nodejs#89)
- Fixed some minor bugs and regressions

## 1.0.0

- `DBSQLClient.openSession` now takes a limited set of options (`OpenSessionRequest` instead of Thrift's `TOpenSessionReq`)
- `DBSQLClient.openSession` now uses the latest protocol version by default
- Direct results feature is now available for all IOperation methods which support it. To enable direct results feature,
  `maxRows` option should be used
- Direct results became enabled by default. If `maxRows` is omitted - it will default to `100000`. To disable direct
  results, set `maxRows` to `null`
- `FunctionNameRequest` type renamed to `FunctionsRequest`
- `IDBSQLConnectionOptions` type renamed to `ConnectionOptions`
- `IFetchOptions` renamed to `FetchOptions`
- `DBSQLOperation.getSchema` will wait for operation completion, like `DBSQLOperation.fetchChunk`/`DBSQLOperation.fetchAll`.
  It also supports the same progress reporting options
- `runAsync` option is now available for all operations that support it
- Added logging functionality for logging on client side and added new optional logger param for DBSQLClient constructor
- Turned on Direct results feature by default
- Removed legacy Kerberos auth APIs

## 0.1.8-beta.2 (2022-09-08)

- Operations will wait for cluster to start instead of failing
- Added support for DirectResults, which speeds up data fetches by reducing the number of server roundtrips when possible
- `DBSQLOperation` interface simplified: `HiveUtils` were removed and replaced with new methods
  `DBSQLOperation.fetchChunk`/`DBSQLOperation.fetchAll`. New API implements all necessary waiting
  and data conversion routines internally
- Better TypeScript support
- Thrift definitions updated to support additional Databricks features
- User-agent string updated; a part of user-agent string is configurable through `DBSQLClient`'s `clientId` option
- Connection now uses keep-alive (not configurable at this moment)
- `DBSQLClient` now prepends slash to path when needed
- `DBSQLOperation`: default chunk size for data fetching increased from 100 to 100.000

### Upgrading

`DBSQLClient.utils` was permanently removed. Code which used `utils.waitUntilReady`, `utils.fetchAll`
and `utils.getResult` to get data should now be replaced with the single `DBSQLOperation.fetchAll` method.
Progress reporting, previously supported by `utils.waitUntilReady`, is now configurable via
`DBSQLOperation.fetchChunk`/`DBSQLOperation.fetchAll` options. `DBSQLOperation.setMaxRows` also became
an option of methods mentioned above.

## 0.1.8-beta.1 (2022-06-24)

- Initial release
