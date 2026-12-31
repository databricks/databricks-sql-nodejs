# Connection parameter reference

This document lists every typed public parameter accepted by
`DBSQLClient.connect`, `DBSQLClient.openSession`, and
`DBSQLSession.executeStatement`, plus the internal or deprecated connection
inputs that the runtime still recognizes. Because the driver ships two
backends, each table states whether the parameter is honored by the **Thrift**
backend (the default), the **SEA / Kernel** backend, or both.

> **Backend selection.** The connector defaults to Thrift. Pass the internal,
> unstable `useKernel: true` option to select Kernel. It is intentionally absent
> from the published `.d.ts` and may be removed without notice.

## Legend

| Symbol | Meaning                                                          |
| ------ | ---------------------------------------------------------------- |
| ✅     | Honored by the backend.                                          |
| ❌     | Ignored, rejected, or unsupported by the backend.                |
| ⚠️     | Honored only for some values, flows, or requests; read the note. |
| —      | Not applicable or no default on this backend.                    |

## Sources of truth

- Public option shapes: `lib/contracts/IDBSQLClient.ts` and
  `lib/contracts/IDBSQLSession.ts`.
- Internal Kernel options: `lib/contracts/InternalConnectionOptions.ts` and
  the runtime-only casts in `lib/kernel/KernelAuth.ts`.
- Defaults: `DBSQLClient.getDefaultConfig`, `DEFAULT_TELEMETRY_CONFIG`, and
  `native/kernel/index.d.ts`.
- Thrift wiring: `lib/DBSQLClient.ts`, `lib/thrift-backend/ThriftBackend.ts`,
  `lib/thrift-backend/ThriftSessionBackend.ts`, and
  `lib/connection/connections/HttpConnection.ts`.
- Kernel wiring: `lib/kernel/KernelAuth.ts`, `lib/kernel/KernelBackend.ts`, and
  `lib/kernel/KernelSessionBackend.ts`.

---

## Connection identity and backend selection

| Option                  | Type      | Thrift | Kernel | Default Value | Note                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ----------------------- | --------- | :----: | :----: | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `host`                  | `string`  |   ✅   |   ✅   | — (required)  | Required on both.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `path`                  | `string`  |   ✅   |   ✅   | — (required)  | Kernel also derives `x-databricks-org-id` from a `?o=<id>` query parameter.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `port`                  | `number`  |   ✅   |   ✅   | `443` / —     | Passed to the kernel as is, and the kernel folds it into `host`: a port other than the scheme default (443 over HTTPS, 80 with `https: false`) connects to `host:port`, while the default and `0` change nothing. An IPv6 `host` needs brackets (`[::1]`). A non-default port already in `host` wins over `port`, and a default port in `host` counts as none. The kernel rejects an invalid `port` (not an integer in `0..65535`) or `host` (credentials, a path, a query or a fragment) with a `ParameterError` when the session opens. Error messages never include the host. With OAuth, the kernel uses the same `host:port` for its OAuth endpoints; Thrift keeps OAuth on the bare `host` (port 443). |
| `https`                 | `boolean` |   ✅   |   ✅   | `true`        | `false` selects plain HTTP; see [Plain HTTP transport](#plain-http-transport).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `userAgentEntry`        | `string`  |   ✅   |   ✅   | —             | Folded into the connector `User-Agent` on both.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `useKernel` (internal)  | `boolean` |   —    |   —    | `false`       | Selects the backend: `false`/omitted → Thrift, `true` → Kernel.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `clientId` (deprecated) | `string`  |   ✅   |   ✅   | —             | Runtime-only alias for `userAgentEntry`. `userAgentEntry` wins when both are supplied.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |

Set `client.getConfig().useCloudFetch = false` (default `true`) before opening a session to fetch
complete results without cloud-storage downloads. On the kernel backend this
connection setting takes precedence over conflicting session configuration.
Per-statement `useCloudFetch` overrides remain unsupported on the kernel backend.

## Authentication

| Option                                        | Type                                                         | Thrift | Kernel | Default Value                 | Note                                                                                                                                                                                                                       |
| --------------------------------------------- | ------------------------------------------------------------ | :----: | :----: | ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `authType` — common modes                     | `'access-token'` \| `'databricks-oauth'` \| `'static-token'` |   ✅   |   ✅   | `'access-token'`              | `access-token` uses `token`; `static-token` uses `staticToken`. OAuth supports U2M and M2M, with the Kernel qualifications below.                                                                                          |
| `authType` — provider modes                   | `'custom'` \| `'token-provider'` \| `'external-token'`       |   ✅   |   ✅   | —                             | Kernel calls the provider for the headers of every request, retries included. Kernel ignores a provider `User-Agent` and fails the request on a CR, LF or NUL in a header value.                                           |
| `token`                                       | `string`                                                     |   ✅   |   ✅   | required for `access-token`   | Thrift sends the PAT as a Bearer token (`Authorization: Bearer <token>`); Kernel uses native PAT auth. Kernel rejects blank/reserved values client-side.                                                                   |
| `staticToken`                                 | `string`                                                     |   ✅   |   ✅   | required for `static-token`   | Thrift optionally wraps it in federation. Kernel uses native bearer-token auth with federation always enabled.                                                                                                             |
| `provider`                                    | `IAuthentication`                                            |   ✅   |   ✅   | required for `custom`         | Custom authentication provider. Thrift calls `authenticate()` per RPC; Kernel calls it per HTTP request.                                                                                                                   |
| `tokenProvider`                               | `ITokenProvider`                                             |   ✅   |   ✅   | required for `token-provider` | Both backends wrap it with caching and optional federation.                                                                                                                                                                |
| `getToken`                                    | `TokenCallback`                                              |   ✅   |   ✅   | required for `external-token` | Callback used by the external-token provider, with the same caching and optional federation.                                                                                                                               |
| `oauthScopes`                                 | `Array<string>`                                              |   ⚠️   |   ⚠️   | flow-dependent                | Honored for U2M and workspace-OIDC M2M; entries are split on whitespace and blank values use the default (M2M `all-apis`, U2M `sql offline_access`). Azure Entra-direct uses its fixed resource scope.                     |
| `oauthClientId`                               | `string`                                                     |   ✅   |   ✅   | flow- and cloud-dependent     | In-house OAuth defaults to `databricks-sql-connector`. Thrift Entra-direct defaults to its Azure application id; Kernel Entra-direct M2M requires an explicit id.                                                          |
| `oauthClientSecret`                           | `string`                                                     |   ✅   |   ✅   | —                             | Presence selects M2M; absence selects U2M on both. Kernel forwards blank values for workspace-OIDC parity, but rejects them in the Azure Entra-direct arm.                                                                 |
| `azureTenantId` / `useDatabricksOAuthInAzure` | `string` / `boolean`                                         |   ✅   |   ⚠️   | —                             | Kernel ignores both for U2M. On Azure M2M, `useDatabricksOAuthInAzure: false`/omitted selects Entra-direct and `true` selects workspace OIDC; `azureTenantId` applies only to Entra-direct.                                |
| `persistence`                                 | `OAuthPersistence`                                           |   ✅   |   ❌   | in-memory store / —           | Custom OAuth persistence hook. Kernel rejects it; use `tokenCacheEnabled` for the Kernel U2M cache.                                                                                                                        |
| `tokenCacheEnabled`                           | `boolean`                                                    |   ❌   |   ✅   | — / `false`                   | Kernel U2M only. Enables its encrypted on-disk refresh-token cache; it has no effect on M2M or other auth types.                                                                                                           |
| `enableTokenFederation`                       | `boolean`                                                    |   ✅   |   ⚠️   | `false` / —                   | Federation opt-in for `token-provider`, `external-token` and (Thrift) `static-token`. Kernel ignores it for `static-token`, where federation is always enabled.                                                            |
| `federationClientId`                          | `string`                                                     |   ✅   |   ⚠️   | —                             | Both backends use it when federation is enabled for token-provider, external-token, or static-token auth. For Kernel's `static-token` (always federated), a non-empty value selects SP-wide and omission account-wide WIF. |
| `authProvider` second argument (deprecated)   | `IAuthentication`                                            |   ✅   |   ✅   | —                             | Deprecated second argument to `DBSQLClient.connect`. It overrides the authentication selected by `ConnectionOptions` on both backends.                                                                                     |

## HTTP client, proxy, and retries

| Option                      | Type                     | Thrift | Kernel | Default Value       | Note                                                                                                                                                                                                                                            |
| --------------------------- | ------------------------ | :----: | :----: | ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `socketTimeout`             | `number` (ms)            |   ✅   |   ⚠️   | `900000` / `120000` | Kernel forwards only positive values. `0` means no timeout on Thrift but is omitted on Kernel, which then keeps its 120-second default. For a Volume transfer, the kernel uses it as an idle limit.                                             |
| `proxy`                     | `ProxyOptions`           |   ✅   |   ⚠️   | —                   | `{protocol, host, port, auth}`. Kernel maps `socks` to `socks5h` (DNS at the proxy, as on Thrift) and doesn't send a SOCKS4 user ID yet. Without `proxy`, it honors `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` (SOCKS too); Thrift ignores them. |
| `noProxy` (internal)        | `string`                 |   ❌   |   ⚠️   | —                   | Runtime-only Kernel bypass list, forwarded as `bypassHosts` only when an explicit `proxy` is also supplied.                                                                                                                                     |
| `customHeaders`             | `Record<string, string>` |   ✅   |   ✅   | —                   | Sent on workspace, telemetry and feature-flag requests, not OAuth. Workspace calls ignore caller `Authorization`, `User-Agent`, `Content-Type`, `Content-Length`, `Transfer-Encoding`, `Connection`; Kernel also ignores `x-databricks-org-id`. |
| `retryMaxAttempts`          | `number`                 |   ✅   |   ✅   | `5`                 | Total attempts, including the initial request. Kernel converts this to its retries-after-first representation internally.                                                                                                                       |
| `retriesTimeout`            | `number` (ms)            |   ✅   |   ✅   | `900000`            | Kernel converts milliseconds to whole seconds.                                                                                                                                                                                                  |
| `retryDelayMin`             | `number` (ms)            |   ✅   |   ✅   | `1000`              | Kernel converts milliseconds to whole seconds.                                                                                                                                                                                                  |
| `retryDelayMax`             | `number` (ms)            |   ✅   |   ✅   | `60000`             | Kernel converts milliseconds to whole seconds.                                                                                                                                                                                                  |
| `maxConnections` (internal) | `number`                 |   ❌   |   ✅   | — / Kernel default  | Kernel connection-pool size. Must be a positive integer within the napi `u32` range.                                                                                                                                                            |

## TLS / SSL

Both backends verify server certificates by default. Prefer `customCaCert` to
disabling verification.

| Option                                      | Type               | Thrift | Kernel | Default Value | Note                                                                                                                                          |
| ------------------------------------------- | ------------------ | :----: | :----: | ------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `checkServerCertificate`                    | `boolean`          |   ✅   |   ✅   | `true`        | Master verification toggle. `false` disables chain and hostname verification.                                                                 |
| `checkServerCertificateHostname` (internal) | `boolean`          |   ❌   |   ✅   | — / `true`    | Independent Kernel hostname-vs-SNI check; no-op when `checkServerCertificate` is `false`.                                                     |
| `customCaCert`                              | `Buffer \| string` |   ✅   |   ✅   | —             | Additional PEM CA. Thrift uses Node bundled roots plus `NODE_EXTRA_CA_CERTS`, then appends this CA; Kernel adds it to its normal trust roots. |
| `clientCert`                                | `Buffer \| string` |   ✅   |   ✅   | —             | Public mTLS client certificate. Must be paired with `clientKey`.                                                                              |
| `clientKey`                                 | `Buffer \| string` |   ✅   |   ✅   | —             | Public mTLS private key. Must be paired with `clientCert`; PKCS#8 is recommended for Kernel portability.                                      |
| `clientCertPem` / `clientKeyPem` (internal) | `Buffer \| string` |   ❌   |   ✅   | —             | Runtime-only Kernel aliases for the public mTLS pair. They take precedence over `clientCert`/`clientKey` when both pairs are supplied.        |

## Plain HTTP transport

Set `https: false` to connect to `host` over plain HTTP, for example through a
trusted local reverse proxy that forwards to Databricks over HTTPS (and may
inject credentials, with `authType: 'custom'` returning no headers):

```ts
await client.connect({
  host: 'localhost',
  port: 3015,
  path: '/sql/1.0/warehouses/<warehouse-id>',
  https: false,
  authType: 'custom',
  provider: { authenticate: async () => ({}) },
});
```

Plain HTTP is unencrypted: SQL text, results, and any credentials the driver
sends can be read or altered on the network. Use it only on a trusted local or
private link. With `https: false`, `port` defaults to `80`, the TLS options
above have no effect, and `clientCert`/`clientKey` are rejected.

On Thrift, `https: false` applies to the SQL connection only. OAuth
(`databricks-oauth`), token federation, telemetry, and feature-flag requests
still use HTTPS to `host`. Kernel uses `http://host[:port]` for all of its
requests, including its own OAuth and telemetry calls. CloudFetch downloads use
the presigned URLs returned by the server on both backends.

## CloudFetch download window

Set `client.getConfig().cloudFetchConcurrentDownloads` before `openSession()`
to tune downloads on either backend (default 16 on the kernel, 10 on Thrift). Kernel sessions snapshot this
value at open; changes apply to subsequent sessions. Thrift reads it on each
fetch. Kernel mode requires a positive safe integer and rejects invalid values
at session open. Values above 256 are clamped by the kernel.

Before connecting, an unset value reads as 10; it reads as 16 while connected
through the kernel. Explicit assignments, including 10 before connecting, are retained.

The kernel bounds downloading and queued chunks ahead of consumption, excluding
consumer buffers. This is not a byte limit. An explicit
`cloudfetch_max_chunks_in_memory` in `openSession({ configuration: ... })` wins
case-insensitively. Invalid raw overrides warn and retain the kernel default 16.

## Results and type rendering

| Option                        | Type      | Thrift | Kernel | Default Value | Note                                                                                                                                                                               |
| ----------------------------- | --------- | :----: | :----: | ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `preserveBigNumericPrecision` | `boolean` |   ✅   |   ✅   | `false`       | Returns DECIMAL as an exact string and BIGINT as `bigint` on both.                                                                                                                 |
| `disableRowMaterialization`   | `boolean` |   ✅   |   ✅   | `false`       | Fetches and parses Arrow batches but returns `null` row placeholders instead of converting cells. Intended for fetch-throughput tests.                                             |
| `failOnRowCountMismatch`      | `boolean` |   ✅   |   ✅   | `false`       | Fail on Arrow results with fewer rows than declared. By default, warn and return the available rows, which may be incomplete. Extra rows are still trimmed.                        |
| `enableGeoSpatialSupport`     | `boolean` |   ❌   |   ✅   | `false`       | Returns GEOMETRY / GEOGRAPHY as canonical `{ srid: number, wkb: Buffer }` values when `true`, or WKT / EWKT strings when `false`. The choice is local and is not forwarded to SEA. |
| `enableMetricViewMetadata`    | `boolean` |   ✅   |   ⚠️   | `false`       | Injected into session configuration on both paths. Kernel may drop its non-allowlisted configuration key.                                                                          |

Set `failOnRowCountMismatch: true` in `client.connect(...)` to make a row-count
shortfall an error. It covers inline and CloudFetch Arrow results. The kernel
backend derives the converter's row counts from the Arrow data, so this option
does not validate the server's result manifest. Decompression and Arrow decoding
errors fail regardless of this setting.

## Metadata catalog filters

| Option                      | Type      | Thrift | Kernel | Default Value | Note                                                                                                            |
| --------------------------- | --------- | :----: | :----: | ------------- | --------------------------------------------------------------------------------------------------------------- |
| `escapeMetadataCatalogName` | `boolean` |   ✅   |   ✅   | `false`       | Escapes unescaped `_` in catalog filters; existing `\_` escapes and `%` wildcards are preserved, matching JDBC. |

Set `escapeMetadataCatalogName: true` in `client.connect(...)` to treat catalog
underscores literally in metadata requests. For example, `comparator_tests`
matches that catalog rather than also matching `comparatorXtests`. Schema,
table, column, and function name patterns are unaffected.

Thrift applies this to `getSchemas`, `getTables`, `getColumns`, and
`getFunctions`. Kernel applies it to `getTables`, avoiding catalog enumeration
for names without `%` wildcards; its other methods already use exact catalog
identifiers. `getPrimaryKeys` and `getCrossReference` use exact catalog
identifiers on both backends.

## Session defaults (`openSession(request)`)

| Option           | Type                                          | Thrift | Kernel | Default Value | Note                                                                                                                                            |
| ---------------- | --------------------------------------------- | :----: | :----: | ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `initialCatalog` | `string`                                      |   ✅   |   ✅   | —             | Initial catalog for the session.                                                                                                                |
| `initialSchema`  | `string`                                      |   ✅   |   ✅   | —             | Initial schema for the session.                                                                                                                 |
| `configuration`  | `{ [key: string]: string }`                   |   ✅   |   ⚠️   | —             | Kernel matches keys case-insensitively against an allowlist and drops non-allowlisted keys with a warning. Thrift forwards the map more freely. |
| `queryTags`      | `Record<string, string \| null \| undefined>` |   ✅   |   ✅   | —             | Both serialize this into the reserved `QUERY_TAGS` session conf. It takes precedence over `configuration.QUERY_TAGS`.                           |

## Telemetry

Thrift uses the driver-layer telemetry implementation. Kernel uses its native
telemetry implementation, so only the options explicitly forwarded by
`buildKernelTelemetryOptions` apply to Kernel.

| Option                             | Type          | Thrift | Kernel | Default Value    | Note                                                                                                                                                         |
| ---------------------------------- | ------------- | :----: | :----: | ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `telemetryEnabled`                 | `boolean`     |   ✅   |   ✅   | `true` / `false` | Thrift is enabled by default but gated by a workspace feature flag. Kernel is opt-in: pass `true` explicitly. `DATABRICKS_TELEMETRY_DISABLED` disables both. |
| `telemetryBatchSize`               | `number`      |   ✅   |   ✅   | `100`            | Events per export batch.                                                                                                                                     |
| `telemetryFlushIntervalMs`         | `number` (ms) |   ✅   |   ✅   | `5000`           | Periodic flush interval.                                                                                                                                     |
| `telemetryMaxRetries`              | `number`      |   ✅   |   ✅   | `3`              | Export retry attempts after the initial request.                                                                                                             |
| `telemetryAuthenticatedExport`     | `boolean`     |   ✅   |   ❌   | `true` / —       | Selects the authenticated endpoint only in the Thrift driver-layer exporter. It is not forwarded to Kernel.                                                  |
| `telemetryCircuitBreakerThreshold` | `number`      |   ✅   |   ⚠️   | `5`              | Forwarded to Kernel, but effective there only when the native telemetry circuit breaker is enabled.                                                          |
| `telemetryCircuitBreakerTimeout`   | `number` (ms) |   ✅   |   ⚠️   | `60000`          | Forwarded to Kernel, but effective there only when the native telemetry circuit breaker is enabled.                                                          |
| `telemetryCloseTimeoutMs`          | `number` (ms) |   ✅   |   ✅   | `2000`           | Maximum wait for the final telemetry flush.                                                                                                                  |
| `telemetryMaxStatementMetrics`     | `number`      |   ✅   |   ❌   | `5000` / —       | Thrift driver-layer aggregation-map cap. It is not forwarded to Kernel.                                                                                      |
| `telemetryMaxPendingMetrics`       | `number`      |   ✅   |   ❌   | `500` / —        | Thrift driver-layer pending-buffer cap. It is not forwarded to Kernel.                                                                                       |

> Telemetry events also differ by backend. Kernel owns execution and result
> fetching below the TypeScript layer, so its event set is not identical to the
> Thrift driver-layer event set.

## Per-statement options (`session.executeStatement(sql, options)`)

| Option                    | Type                                                    | Thrift | Kernel | Default Value  | Note                                                                                                                                                                      |
| ------------------------- | ------------------------------------------------------- | :----: | :----: | -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `queryTimeout`            | `number \| bigint \| Int64`                             |   ✅   |   ❌   | —              | Thrift sends this server-side timeout for Compute clusters. Kernel ignores it; SQL Warehouses use `STATEMENT_TIMEOUT`.                                                    |
| `runAsync`                | `boolean`                                               |   ❌   |   ✅   | — / `false`    | Thrift always sends asynchronously and ignores the option. Kernel `false`/omitted uses direct execution; `true` submits and polls. This execute option is not deprecated. |
| `maxRows`                 | `number \| bigint \| Int64 \| null`                     |   ✅   |   ❌   | `100000` / —   | Thrift uses it for the initial Direct Results row count; `null` disables Direct Results. Kernel does not retain or forward the supplied value.                            |
| `useCloudFetch`           | `boolean`                                               |   ✅   |   ❌   | `true` / —     | Kernel logs and ignores this per-statement hint; Kernel result fetching owns its CloudFetch behavior.                                                                     |
| `useLZ4Compression`       | `boolean`                                               |   ✅   |   ✅   | Client setting | Override the client setting for this statement, for both inline and CloudFetch results.                                                                                   |
| `stagingAllowedLocalPath` | `string \| string[]`                                    |   ✅   |   ✅   | —              | Local allowlist for Volume operations. The kernel also checks resolved symlink targets.                                                                                   |
| `namedParameters`         | `Record<string, DBSQLParameter \| DBSQLParameterValue>` |   ✅   |   ✅   | —              | Named SQL parameters. Cannot be combined with non-empty `ordinalParameters`. Thrift requires a protocol that supports parameterized queries.                              |
| `ordinalParameters`       | `Array<DBSQLParameter \| DBSQLParameterValue>`          |   ✅   |   ✅   | —              | Positional SQL parameters. Cannot be combined with non-empty `namedParameters`.                                                                                           |
| `queryTags`               | `Record<string, string \| null \| undefined>`           |   ✅   |   ✅   | —              | Serialized into the per-statement `query_tags` conf overlay on both.                                                                                                      |
| `rowLimit`                | `number`                                                |   ❌   |   ✅   | —              | Kernel-only server-side row cap. Thrift logs and ignores it.                                                                                                              |
| `statementConf`           | `Record<string, string>`                                |   ❌   |   ✅   | —              | Kernel-only per-statement Spark conf overlay. Structured `queryTags` overwrite its `query_tags` key when non-empty.                                                       |

## Metadata-operation request parameters

The public session metadata methods also accept request objects. These are not
connection options, but are included so the reference covers the complete
session parameter surface.

| Methods                         | Option(s)                                                                                                                 | Thrift | Kernel | Note                                                                                                                               |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------- | :----: | :----: | ---------------------------------------------------------------------------------------------------------------------------------- |
| Request-object metadata methods | `maxRows`                                                                                                                 |   ✅   |   ❌   | Thrift uses it for Direct Results. Kernel currently drops it rather than applying it at fetch time.                                |
| Request-object metadata methods | `runAsync` (deprecated)                                                                                                   |   ❌   |   ❌   | The caller value is ignored. Thrift derives wire async behavior from protocol support; Kernel metadata calls are already terminal. |
| `getSchemas`                    | `catalogName`, `schemaName`                                                                                               |   ✅   |   ✅   | Optional filters.                                                                                                                  |
| `getTables`                     | `catalogName`, `schemaName`, `tableName`, `tableTypes`                                                                    |   ✅   |   ✅   | Optional filters.                                                                                                                  |
| `getColumns`                    | `catalogName`, `schemaName`, `tableName`, `columnName`                                                                    |   ✅   |   ✅   | Optional filters.                                                                                                                  |
| `getFunctions`                  | `catalogName`, `schemaName`, `functionName`                                                                               |   ✅   |   ✅   | `functionName` is required.                                                                                                        |
| `getPrimaryKeys`                | `catalogName`, `schemaName`, `tableName`                                                                                  |   ✅   |   ⚠️   | Schema and table are required. Kernel additionally requires a non-empty `catalogName`; Thrift can resolve an omitted catalog.      |
| `getCrossReference`             | `parentCatalogName`, `parentSchemaName`, `parentTableName`, `foreignCatalogName`, `foreignSchemaName`, `foreignTableName` |   ✅   |   ✅   | All six fields are required.                                                                                                       |
| `getInfo`                       | `infoType`                                                                                                                |   ⚠️   |   ⚠️   | Both effectively support the three values the Databricks server answers: server name, DBMS name, and DBMS version.                 |

---

## Main backend gaps

Thrift-only capabilities include custom OAuth persistence, SOCKS4 user IDs,
authenticated/driver-buffer telemetry knobs, query timeout, Direct Results
`maxRows`, and per-statement CloudFetch hints.

On Kernel, a Volume statement run with `stagingAllowedLocalPath` keeps its
instruction row readable after the transfer, a storage network or idle-limit
failure raises `StagingError`, and error messages come from the kernel.

Kernel-only capabilities include connection-pool sizing, proxy bypass hosts,
independent TLS hostname verification, optional U2M disk caching, and
per-statement `rowLimit`/`statementConf`.

The Kernel path remains internal and unstable; its behavior may change.
