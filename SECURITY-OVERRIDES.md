# Security Overrides

The `overrides` block in `package.json` pins transitive dependencies to versions that clear known CVEs. Each entry is debt — when the underlying ecosystem moves on, the corresponding entry should be removed.

This file documents the provenance and exit condition for each override. **When adding or removing an override, update this file in the same commit.**

## Conventions

- **Class**: `runtime` if the package ends up in the published `dist/` runtime path; `dev` if it's used only by tooling (eslint, mocha, nyc, prettier, etc.). The published tarball excludes everything except `dist/`, `thrift/`, `native/`, `LICENSE`, `NOTICE`, `package.json`, `README.md` — so dev-tooling overrides do not ship to consumers but DO surface in customer-side scanners (Dependabot, Snyk, OSV) that read our lockfile.
- **Exit condition**: the smallest change that would let us drop the override entry. Usually "upstream bump", sometimes "upstream widens the patched version into its dep range".

---

## Entries

### `basic-ftp: ^6.2.8`

- **Class**: runtime
- **Path**: `proxy-agent → pac-proxy-agent → get-uri → basic-ftp`
- **CVEs cleared**: GHSA-5rq4-664w-9x2c, GHSA-6v7q-wjvx-w8wg, GHSA-rp42-5vxx-qpwr, GHSA-rpmf-866q-6p89, GHSA-c475-qrg2-pj4r, GHSA-8w82-5r8f-qp2m (CVE-2026-152866, fixed in 6.2.7), GHSA-pc2x-w5vw-m98c (fixed in 6.2.8)
- **Why an override is needed**: `get-uri` (through 8.0.1) caps `basic-ftp` at `^5.3.1`, below the 6.2.1 fix. The `Client` API get-uri uses is unchanged in 6.x; the 6.0 major only defaults `allowSeparateTransferHost` to `false`, so a PASV reply naming a different host is rejected.
- **Exit**: `get-uri` widens its `basic-ftp` range to include `^6.2.8`.

### `@75lb/deep-merge: ^1.1.2`

- **Class**: dev (apache-arrow's CLI tooling — not in runtime path)
- **Path**: `apache-arrow → command-line-usage → table-layout → @75lb/deep-merge`
- **CVEs cleared**: GHSA-28mc-g557-92m7
- **Exit**: `table-layout` bumps its dep. Note `apache-arrow@13` ships unused CLI tooling — bumping arrow to `15.x+` drops this dep entirely.

### `ip-address: ^10.1.1`

- **Class**: runtime
- **Path**: `proxy-agent → socks-proxy-agent → socks → ip-address`
- **CVEs cleared**: GHSA-v2v4-37r5-5v8g (IPv6 parsing DoS)
- **Why an override is needed**: `socks` caps its `ip-address` dependency below the patched `^10.1.1`, so a plain bump of the parent can't reach the fix — the override is required to force the patched version.
- **Exit**: `socks` widens its `ip-address` range to include `^10.x`. Note: `ip-address@10` is CommonJS with conditional exports — verify any future bump retains CJS compat for our `dist/`.

### `form-data: ^4.0.4`

- **Class**: runtime
- **Path**: `node-fetch → form-data` (multipart bodies)
- **CVEs cleared**: GHSA-fjxv-7rqg-78g4 (unsafe random boundary generation)
- **Exit**: `node-fetch` bumps its `form-data` dep range to include the patched line.

### `glob: ^14.0.9`

- **Class**: dev (mocha, nyc, eslint)
- **Path**: `mocha → glob`, `nyc → glob`, `nyc → test-exclude → glob`, `eslint → file-entry-cache → flat-cache → rimraf@3 → glob`
- **CVEs cleared**: GHSA-c6wh-w8c3-cv3g (absolute `ignore` pattern bypassed when `root`/`cwd` contains braces, fixed in 14.0.6), GHSA-hp5p-9wvv-f553 (CVE-2026-162277, fixed in 14.0.8), GHSA-c2rc-mfgr-7g6v (CVE-2026-162274, fixed in 14.0.9)
- **Still open**: GHSA-ph72-6qx5-m2gq, GHSA-w4g8-mp59-hhc3 and GHSA-c239-qjhw-c3qg are fixed only on the 15.x line, which needs its own compatibility check against `rimraf@3`.
- **Why an override is needed**: the fix shipped only in 14.0.6. mocha 12, nyc 18 and `test-exclude` 8 declare `glob ^13`, and `rimraf@3` declares `glob ^7`. `flat-cache` calls only `rimraf.sync`, which uses `glob.sync` and `glob.hasMagic`. glob 14 still exports both.
- **Exit**: mocha, nyc and `test-exclude` widen to `glob ^14.0.9`, and eslint 9+ replaces `flat-cache@3` with a version that has no `rimraf` dependency.

### `mocha` and `test-exclude` → `minimatch: ^11.0.22`

- **Class**: dev (mocha, nyc)
- **Path**: `mocha → minimatch`, `nyc → test-exclude → minimatch`
- **CVEs cleared**: GHSA-c859-jr93-m5j4 (`minimatch.escape()` output matches more or less than the literal input), GHSA-g3hv-75wg-m249 (DoS via globparts amplification), GHSA-3924-r96c-gp9w (proto key bypasses cache-key weighting in the shared matcher cache), GHSA-2mvf-44v5-7m6v (CVE-2026-162249, fixed in 11.0.11), GHSA-49wm-jrhm-7jr8 (CVE-2026-162211, fixed in 11.0.12), GHSA-x3pc-7mcg-p4r2 (CVE-2026-162209, fixed in 11.0.14)
- **Still open**: GHSA-69rp-mmxg-f33g (11.0.23), GHSA-p9q2-3w37-w9wr (11.0.25) and GHSA-j45f-28x4-x885 (11.0.31). Those releases are less than 7 days old, the minimum age for a dependency bump here.
- **Why an override is needed**: mocha 12 and `test-exclude` 8 declare `minimatch ^10.2.2`, and all three fixes shipped only in 11.x. Scoping the override to these two parents leaves the `minimatch@3` copies under eslint alone. Those are outside all three advisory ranges. Keep it nested: npm 10 (CI's Node 22 job) rejects the lockfile in `npm ci` when a `minimatch@10` key overrides to 11.x.
- **Exit**: mocha and `test-exclude` widen to `minimatch ^11.0.22`.

---

## How to audit

```bash
# Show what depends on a specific override target:
npm ls <package-name>

# Re-run the lockfile against OSV-Scanner to verify findings are still cleared:
osv-scanner scan source --lockfile=package-lock.json
```

When all entries' exit conditions are met, this file should be deleted along with the corresponding `overrides` block.
