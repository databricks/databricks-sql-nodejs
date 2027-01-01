// Copyright (c) 2026 Databricks, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { expect } from 'chai';
import expectNativeConnectionOptions from './_helpers/nativeOptions';
import KernelBackend from '../../../lib/kernel/KernelBackend';
import { buildKernelConnectionOptions } from '../../../lib/kernel/KernelAuth';
import { ConnectionOptions } from '../../../lib/contracts/IDBSQLClient';
import HiveDriverError from '../../../lib/errors/HiveDriverError';
import { makeFakeBinding, makeFakeContext } from './_helpers/fakeBinding';

describe('KernelAuth + KernelBackend — OAuth M2M auth flow', () => {
  describe('buildKernelConnectionOptions', () => {
    it('accepts databricks-oauth + oauthClientId + oauthClientSecret', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'example.cloud.databricks.com',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'OAuthM2m',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        oauthScopes: ['all-apis'],
      });
    });

    it('defaults M2M oauthScopes to all-apis (Thrift + kernel parity)', () => {
      const native = buildKernelConnectionOptions({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
      });
      expect(native.authMode).to.equal('OAuthM2m');
      expect((native as { oauthScopes?: string[] }).oauthScopes).to.deep.equal(['all-apis']);
    });

    it('honors a caller-supplied M2M oauthScopes override (parity with pyo3)', () => {
      const native = buildKernelConnectionOptions({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        oauthScopes: ['sql', 'offline_access'],
      } as ConnectionOptions);
      expect((native as { oauthScopes?: string[] }).oauthScopes).to.deep.equal(['sql', 'offline_access']);
    });

    it('normalizes a space-separated M2M oauthScopes value (AUTH-017)', () => {
      const native = buildKernelConnectionOptions({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        oauthScopes: [' sql   offline_access '],
      });
      expect((native as { oauthScopes?: string[] }).oauthScopes).to.deep.equal(['sql', 'offline_access']);
    });

    it('falls back to all-apis when M2M oauthScopes is blank (AUTH-017)', () => {
      for (const oauthScopes of [[], ['   '], ['', ' ']]) {
        const native = buildKernelConnectionOptions({
          host: 'example.cloud.databricks.com',
          path: '/sql/1.0/warehouses/abc',
          authType: 'databricks-oauth',
          oauthClientId: 'client-uuid',
          oauthClientSecret: 'dose-fake-secret',
          oauthScopes,
        });
        expect((native as { oauthScopes?: string[] }).oauthScopes, JSON.stringify(oauthScopes)).to.deep.equal([
          'all-apis',
        ]);
      }
    });

    it('prepends `/` to the path on the M2M branch too', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: 'sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.httpPath).to.equal('/sql/1.0/warehouses/abc');
    });

    it('defaults a missing oauthClientId to the default client on M2M (Thrift `?? default`)', () => {
      const opts = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientSecret: 'dose-fake-secret',
      } as unknown as ConnectionOptions;

      // Secret present ⇒ M2M; `oauthClientId ?? defaultClientId`, exactly like
      // Thrift's getClientId(). (No upfront "id required" throw.)
      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthM2m');
      expect((native as { oauthClientId?: string }).oauthClientId).to.equal('databricks-sql-connector');
    });

    it('forwards an empty oauthClientId verbatim on M2M (Thrift `??` keeps "")', () => {
      const opts = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: '',
        oauthClientSecret: 'dose-fake-secret',
      } as unknown as ConnectionOptions;

      // `'' ?? default` === '' (nullish coalescing only guards null/undefined),
      // so Thrift forwards the empty id; we match it verbatim — no normalization.
      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthM2m');
      expect((native as { oauthClientId?: string }).oauthClientId).to.equal('');
    });

    it('routes id + empty secret to M2M (strict Thrift parity: secret !== undefined ⇒ M2M)', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: '',
      };

      // Routing is strict `oauthClientSecret === undefined ? U2M : M2M`, byte-for-
      // byte with Thrift: a present-but-empty secret counts as a secret ⇒ M2M.
      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthM2m');
      expect((native as { oauthClientId?: string }).oauthClientId).to.equal('client-uuid');
    });

    it('routes Azure host + secret (Entra-direct default) to azure-sp-m2m, forwarding the tenant', () => {
      // On an Azure host with no `useDatabricksOAuthInAzure`, the default is the
      // Entra-direct flow — for M2M that is the kernel's azure-sp-m2m. The Entra
      // SP creds ride oauthClientId/oauthClientSecret; azureTenantId is forwarded
      // (optional — the kernel auto-discovers it when omitted).
      const opts: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'entra-app-id',
        oauthClientSecret: 'entra-secret',
        azureTenantId: 'tenant-uuid',
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'adb-12345.0.azuredatabricks.net',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'AzureSpM2m',
        azureClientId: 'entra-app-id',
        azureClientSecret: 'entra-secret',
        azureTenantId: 'tenant-uuid',
      });
    });

    it('routes Azure host + secret without a tenant to azure-sp-m2m (kernel auto-discovers)', () => {
      const opts: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'entra-app-id',
        oauthClientSecret: 'entra-secret',
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'adb-12345.0.azuredatabricks.net',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'AzureSpM2m',
        azureClientId: 'entra-app-id',
        azureClientSecret: 'entra-secret',
      });
    });

    it('normalizes the host before Azure suffix matching (scheme, port, path, padding, case)', () => {
      // `isAzureHost` strips a `http(s)://` scheme, drops any path and explicit
      // `:port`, trims surrounding whitespace, and lowercases before matching the
      // Azure suffixes. Feed each of those non-normalized shapes and assert the
      // connection still routes to the Entra-direct `AzureSpM2m` path — a
      // regression in the normalization would silently misroute to the in-house
      // `OAuthM2m` and go uncaught otherwise.
      const azureHostVariants = [
        'https://adb-12345.0.azuredatabricks.net:443/sql/1.0/warehouses/abc',
        'http://adb-12345.0.azuredatabricks.net:8443',
        '  ADB-12345.0.AzureDatabricks.NET  ',
        'adb-12345.0.databricks.azure.us',
      ];

      for (const host of azureHostVariants) {
        const opts: ConnectionOptions = {
          host,
          path: '/sql/1.0/warehouses/abc',
          authType: 'databricks-oauth',
          oauthClientId: 'entra-app-id',
          oauthClientSecret: 'entra-secret',
        };

        const native = buildKernelConnectionOptions(opts);
        expect(native.authMode, `for host=${JSON.stringify(host)}`).to.equal('AzureSpM2m');
      }
    });

    it('treats a blank/reserved azureTenantId as omitted (kernel auto-discovers)', () => {
      // A tenant that resolves to `''`, whitespace, or the `'undefined'`/`'null'`
      // shell-export artifacts is degenerate: forwarding it verbatim would
      // suppress the kernel's `/aad/auth` auto-discovery and yield a malformed
      // AAD URL. It must fall back to auto-discovery, matching this arm's
      // oauthClientId/oauthClientSecret hygiene and the Thrift empty-tenant guard.
      for (const badTenant of ['', '   ', 'undefined', 'NULL']) {
        const opts: ConnectionOptions = {
          host: 'adb-12345.0.azuredatabricks.net',
          path: '/sql/1.0/warehouses/abc',
          authType: 'databricks-oauth',
          oauthClientId: 'entra-app-id',
          oauthClientSecret: 'entra-secret',
          azureTenantId: badTenant,
        };

        const native = buildKernelConnectionOptions(opts);
        expectNativeConnectionOptions(native, {
          hostName: 'adb-12345.0.azuredatabricks.net',
          httpPath: '/sql/1.0/warehouses/abc',
          intervalsAsString: true,
          authMode: 'AzureSpM2m',
          azureClientId: 'entra-app-id',
          azureClientSecret: 'entra-secret',
        });
      }
    });

    it('rejects Azure host + secret without an oauthClientId (Entra app has no default)', () => {
      // Divergence from the regular M2M path (which defaults a missing
      // oauthClientId to the built-in client): the Entra-direct azure-sp-m2m
      // branch requires an explicit `oauthClientId` (the Entra app-registration
      // client id has no sensible default) and rejects rather than silently
      // defaulting on the Azure path.
      const opts: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        oauthClientSecret: 'entra-secret',
      } as any;

      expect(() => buildKernelConnectionOptions(opts)).to.throw(
        HiveDriverError,
        /Azure service-principal M2M requires `oauthClientId`/,
      );
    });

    it('rejects Azure host + secret with a blank/reserved oauthClientId (as unusable as missing)', () => {
      // Unlike the generic M2M arm (which forwards `''` verbatim for Thrift
      // parity), the Entra-direct azure-sp-m2m branch has no parity contract and
      // rejects a missing id outright — so a blank/reserved id is treated the same
      // rather than reaching the kernel as an opaque `invalid_client`.
      for (const badId of ['', '   ', 'undefined', 'NULL']) {
        const opts: ConnectionOptions = {
          host: 'adb-12345.0.azuredatabricks.net',
          path: '/sql/1.0/warehouses/abc',
          authType: 'databricks-oauth',
          oauthClientId: badId,
          oauthClientSecret: 'entra-secret',
        };

        expect(() => buildKernelConnectionOptions(opts), `for oauthClientId=${JSON.stringify(badId)}`).to.throw(
          HiveDriverError,
          /Azure service-principal M2M requires `oauthClientId`/,
        );
      }
    });

    it('rejects Azure host + a blank/reserved oauthClientSecret (as unusable as missing)', () => {
      for (const badSecret of ['   ', 'undefined', 'NULL']) {
        const opts: ConnectionOptions = {
          host: 'adb-12345.0.azuredatabricks.net',
          path: '/sql/1.0/warehouses/abc',
          authType: 'databricks-oauth',
          oauthClientId: 'entra-app-id',
          oauthClientSecret: badSecret,
        };

        expect(() => buildKernelConnectionOptions(opts), `for oauthClientSecret=${JSON.stringify(badSecret)}`).to.throw(
          HiveDriverError,
          /Azure service-principal M2M requires a non-blank `oauthClientSecret`/,
        );
      }
    });

    it('routes Azure host + useDatabricksOAuthInAzure:true + secret to in-house OAuthM2m', () => {
      // `useDatabricksOAuthInAzure: true` opts into the in-house
      // (workspace-federated) flow — for M2M that is the kernel's generic
      // workspace-OIDC client-credentials (OAuthM2m), which works on Azure hosts.
      const opts: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        useDatabricksOAuthInAzure: true,
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'adb-12345.0.azuredatabricks.net',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'OAuthM2m',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        oauthScopes: ['all-apis'],
      });
    });

    it('rejects a `persistence` hook on M2M (no cache needed)', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        persistence: {
          read: async () => undefined,
          persist: async () => undefined,
        },
      };

      expect(() => buildKernelConnectionOptions(opts)).to.throw(
        HiveDriverError,
        /`persistence` is not supported on OAuth M2M/,
      );
    });

    it('accepts `persistence: null` on M2M and Azure SP, as no persistence', () => {
      const m2m: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        persistence: null as never,
      };
      const azureSp: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'entra-app-id',
        oauthClientSecret: 'entra-secret',
        persistence: null as never,
      };

      expect(buildKernelConnectionOptions(m2m).authMode).to.equal('OAuthM2m');
      expect(buildKernelConnectionOptions(azureSp).authMode).to.equal('AzureSpM2m');
    });

    it('rejects a `persistence` hook on Azure SP', () => {
      const opts: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'entra-app-id',
        oauthClientSecret: 'entra-secret',
        persistence: {
          read: async () => undefined,
          persist: async () => undefined,
        },
      };

      expect(() => buildKernelConnectionOptions(opts)).to.throw(
        HiveDriverError,
        /`persistence` is not supported on Azure service-principal M2M/,
      );
    });
  });

  describe('KernelBackend.connect + openSession (M2M)', () => {
    it('round-trips M2M options through to the napi binding', async () => {
      const { binding, calls } = makeFakeBinding();
      const backend = new KernelBackend({ nativeBinding: binding, context: makeFakeContext() });

      await backend.connect({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
      });

      const session = await backend.openSession({});
      // Post-integration: KernelSessionBackend generates UUIDv4 ids; the
      // earlier auth-only counter-id scheme was superseded.
      expect(session.id).to.match(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i);

      expect(calls).to.have.lengthOf(1);
      expect(calls[0].method).to.equal('openSession');
      expectNativeConnectionOptions(calls[0].args[0], {
        sessionConf: { cloudfetch_max_chunks_in_memory: '16' },
        hostName: 'example.cloud.databricks.com',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'OAuthM2m',
        oauthClientId: 'client-uuid',
        oauthClientSecret: 'dose-fake-secret',
        oauthScopes: ['all-apis'],
      });

      await session.close();
      await backend.close();
    });

    it('connect() with an M2M secret but no oauthClientId proceeds with the default client (Thrift parity)', async () => {
      const { binding, calls } = makeFakeBinding();
      const backend = new KernelBackend({ nativeBinding: binding, context: makeFakeContext() });

      // Strict Thrift parity: secret present + no id ⇒ M2M with the default
      // client (`oauthClientId ?? default`), not an upfront rejection.
      await backend.connect({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        oauthClientSecret: 'dose-fake-secret',
      } as any);
      await backend.openSession({});

      expect(calls).to.have.lengthOf(1);
      expect((calls[0].args[0] as { authMode?: string; oauthClientId?: string }).authMode).to.equal('OAuthM2m');
      expect((calls[0].args[0] as { oauthClientId?: string }).oauthClientId).to.equal('databricks-sql-connector');
    });
  });
});
