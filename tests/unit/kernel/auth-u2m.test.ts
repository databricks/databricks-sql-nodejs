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
import sinon from 'sinon';
import expectNativeConnectionOptions from './_helpers/nativeOptions';
import KernelBackend from '../../../lib/kernel/KernelBackend';
import { buildKernelConnectionOptions } from '../../../lib/kernel/KernelAuth';
import { ConnectionOptions } from '../../../lib/contracts/IDBSQLClient';
import HiveDriverError from '../../../lib/errors/HiveDriverError';
import IClientContext from '../../../lib/contracts/IClientContext';
import OAuthToken from '../../../lib/connection/auth/DatabricksOAuth/OAuthToken';
import { makeFakeBinding, makeFakeContext } from './_helpers/fakeBinding';

describe('KernelAuth + KernelBackend — OAuth U2M auth flow', () => {
  describe('buildKernelConnectionOptions', () => {
    it('accepts databricks-oauth with no clientSecret as the U2M happy path (hardcoded port 8030)', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'example.cloud.databricks.com',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'OAuthU2m',
        oauthRedirectPort: 8030,
        oauthScopes: ['sql', 'offline_access'],
        tokenCacheEnabled: false,
      });
    });

    it('defaults U2M oauthScopes to Thrift parity (sql offline_access)', () => {
      const native = buildKernelConnectionOptions({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
      });
      expect(native.authMode).to.equal('OAuthU2m');
      // Matches the standalone Thrift driver's defaultOAuthScopes, NOT the
      // kernel's bare `all-apis offline_access` default.
      expect((native as { oauthScopes?: string[] }).oauthScopes).to.deep.equal(['sql', 'offline_access']);
    });

    it('honors a caller-supplied U2M oauthScopes override', () => {
      const native = buildKernelConnectionOptions({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthScopes: ['all-apis'],
      } as ConnectionOptions);
      expect((native as { oauthScopes?: string[] }).oauthScopes).to.deep.equal(['all-apis']);
    });

    it('falls back to the default U2M scopes when oauthScopes is an empty array', () => {
      const native = buildKernelConnectionOptions({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthScopes: [],
      } as ConnectionOptions);
      expect((native as { oauthScopes?: string[] }).oauthScopes).to.deep.equal(['sql', 'offline_access']);
    });

    it('normalizes U2M oauthScopes and falls back to the default when blank (AUTH-017)', () => {
      const build = (oauthScopes: string[]) =>
        (
          buildKernelConnectionOptions({
            host: 'example.cloud.databricks.com',
            path: '/sql/1.0/warehouses/abc',
            authType: 'databricks-oauth',
            oauthScopes,
          }) as { oauthScopes?: string[] }
        ).oauthScopes;
      expect(build([' sql   all-apis '])).to.deep.equal(['sql', 'all-apis']);
      expect(build(['   '])).to.deep.equal(['sql', 'offline_access']);
    });

    it('routes oauthClientId + no secret to U2M with that id as a custom client (secret-based routing, Thrift parity)', () => {
      // Routing keys off the SECRET (matching Thrift): no usable secret ⇒ U2M,
      // regardless of the id. A non-blank `oauthClientId` is then honoured as a
      // custom U2M client (Thrift forwards `options.oauthClientId` to its U2M
      // flow too). (Old id-presence routing rejected this as M2M-missing-secret.)
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        oauthClientId: 'custom-client',
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthU2m');
      expect((native as { oauthClientId?: string }).oauthClientId).to.equal('custom-client');
    });

    it('prepends `/` to the path on the U2M branch too', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: 'sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.httpPath).to.equal('/sql/1.0/warehouses/abc');
    });

    it('routes Azure U2M (no secret, no useDatabricksOAuthInAzure) to in-house OAuthU2m', () => {
      // Azure U2M is NOT rejected and NOT special-cased: the kernel runs a single
      // cloud-blind in-house workspace-federated U2M flow (it uses the workspace's
      // OIDC-discovered authorize endpoint verbatim), which works against Azure
      // workspaces. So it routes to OAuthU2m with the in-house app +
      // sql/offline_access regardless of useDatabricksOAuthInAzure. azureTenantId
      // is inert on the kernel U2M path.
      const opts: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        azureTenantId: 'tenant-uuid',
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'adb-12345.0.azuredatabricks.net',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'OAuthU2m',
        oauthRedirectPort: 8030,
        oauthScopes: ['sql', 'offline_access'],
        tokenCacheEnabled: false,
      });
    });

    it('routes Azure host + useDatabricksOAuthInAzure:true (no secret) to in-house OAuthU2m', () => {
      // `useDatabricksOAuthInAzure: true` opts into the in-house
      // (workspace-federated) browser flow, which the kernel runs against Azure
      // Databricks workspaces — so this is the U2M happy path, not a rejection.
      const opts: ConnectionOptions = {
        host: 'adb-12345.0.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        useDatabricksOAuthInAzure: true,
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'adb-12345.0.azuredatabricks.net',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'OAuthU2m',
        oauthRedirectPort: 8030,
        oauthScopes: ['sql', 'offline_access'],
        tokenCacheEnabled: false,
      });
    });

    it('disables tokenCacheEnabled by default (silent-no-persist parity)', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthU2m');
      expect((native as { tokenCacheEnabled?: boolean }).tokenCacheEnabled).to.equal(false);
    });

    it('honors tokenCacheEnabled: true to enable the kernel on-disk token cache', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        tokenCacheEnabled: true,
      } as ConnectionOptions;

      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthU2m');
      expect((native as { tokenCacheEnabled?: boolean }).tokenCacheEnabled).to.equal(true);
    });

    it('accepts a `persistence` hook on U2M without forwarding it in the napi options', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        persistence: {
          read: async () => undefined,
          persist: async () => undefined,
        },
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthU2m');
      expect(native).not.to.have.property('persistence');
    });
  });

  describe('KernelBackend.connect + openSession (U2M)', () => {
    it('round-trips U2M options through to the napi binding', async () => {
      const { binding, calls } = makeFakeBinding();
      const backend = new KernelBackend({ nativeBinding: binding, context: makeFakeContext() });

      await backend.connect({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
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
        authMode: 'OAuthU2m',
        oauthRedirectPort: 8030,
        oauthScopes: ['sql', 'offline_access'],
        tokenCacheEnabled: false,
      });

      await session.close();
      await backend.close();
    });

    it('hands U2M persistence to openSession as the tokenLoad / tokenSave callbacks', async () => {
      const { binding, calls } = makeFakeBinding();
      const stored = new OAuthToken('access-1', 'refresh-1', ['sql', 'offline_access']);
      const persistence = {
        read: sinon.stub().resolves(stored),
        persist: sinon.stub().resolves(),
      };
      const backend = new KernelBackend({ nativeBinding: binding, context: makeFakeContext() });

      await backend.connect({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        persistence,
      });
      const session = await backend.openSession({});

      // openSession(options, headerProvider, tokenLoad, tokenSave): the header slot stays undefined.
      expect(calls[0].args).to.have.lengthOf(4);
      expect(calls[0].args[1]).to.be.undefined;
      const [, , tokenLoad, tokenSave] = calls[0].args as [
        unknown,
        unknown,
        (key: unknown) => Promise<string | null>,
        (entry: unknown) => Promise<void>,
      ];
      const loaded = await tokenLoad({
        host: 'https://example.cloud.databricks.com',
        clientId: 'databricks-sql-connector',
        scopes: ['sql', 'offline_access'],
      });
      expect(JSON.parse(loaded as string)).to.deep.equal({
        access_token: 'access-1',
        refresh_token: 'refresh-1',
        scopes: ['sql', 'offline_access'],
      });
      expect(persistence.read.calledWith('example.cloud.databricks.com')).to.be.true;

      await tokenSave({
        host: 'https://example.cloud.databricks.com',
        clientId: 'databricks-sql-connector',
        scopes: ['sql', 'offline_access'],
        token: JSON.stringify({ access_token: 'access-2', refresh_token: 'refresh-2', scopes: ['sql'] }),
      });
      expect(persistence.persist.calledOnce).to.be.true;
      expect(persistence.persist.firstCall.args[0]).to.equal('example.cloud.databricks.com');
      expect(persistence.persist.firstCall.args[1].accessToken).to.equal('access-2');

      await session.close();
      await backend.close();
    });

    it('does not pass token-store callbacks when no persistence is configured', async () => {
      const { binding, calls } = makeFakeBinding();
      const backend = new KernelBackend({ nativeBinding: binding, context: makeFakeContext() });

      await backend.connect({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
      });
      const session = await backend.openSession({});

      expect(calls[0].args).to.have.lengthOf(1);
      await session.close();
      await backend.close();
    });

    it('does not pass persistence on an Azure Entra host and warns, keeping tokens in memory', async () => {
      const { binding, calls } = makeFakeBinding();
      const logs: Array<string> = [];
      const context = {
        ...makeFakeContext(),
        getLogger: () => ({ log: (_level: unknown, message: string) => logs.push(message) }),
      } as unknown as IClientContext;
      const persistence = { read: sinon.stub().resolves(undefined), persist: sinon.stub().resolves() };
      const backend = new KernelBackend({ nativeBinding: binding, context });

      await backend.connect({
        host: 'adb-123.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        persistence,
      });
      const session = await backend.openSession({});

      expect(calls[0].args).to.have.lengthOf(1);
      expect(persistence.read.called).to.be.false;
      expect(logs.join('\n')).to.match(/`persistence` is not used with Azure Entra OAuth/);
      await session.close();
      await backend.close();
    });

    it('passes persistence on an Azure host when useDatabricksOAuthInAzure is set', async () => {
      const { binding, calls } = makeFakeBinding();
      const logs: Array<string> = [];
      const context = {
        ...makeFakeContext(),
        getLogger: () => ({ log: (_level: unknown, message: string) => logs.push(message) }),
      } as unknown as IClientContext;
      const persistence = { read: sinon.stub().resolves(undefined), persist: sinon.stub().resolves() };
      const backend = new KernelBackend({ nativeBinding: binding, context });

      await backend.connect({
        host: 'adb-123.azuredatabricks.net',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        useDatabricksOAuthInAzure: true,
        persistence,
      } as unknown as ConnectionOptions);
      const session = await backend.openSession({});

      expect(calls[0].args).to.have.lengthOf(4);
      expect(logs.join('\n')).not.to.match(/Azure Entra/);
      await session.close();
      await backend.close();
    });

    it('treats `persistence: null` as no persistence', async () => {
      const { binding, calls } = makeFakeBinding();
      const backend = new KernelBackend({ nativeBinding: binding, context: makeFakeContext() });

      await backend.connect({
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
        persistence: null,
      } as unknown as ConnectionOptions);
      const session = await backend.openSession({});

      expect(calls[0].args).to.have.lengthOf(1);
      await session.close();
      await backend.close();
    });

    it('fails before opening a session when the loaded binding predates the token store', async () => {
      const { binding, calls } = makeFakeBinding();
      delete (binding as { supportsU2MTokenStore?: unknown }).supportsU2MTokenStore;
      const backend = new KernelBackend({ nativeBinding: binding, context: makeFakeContext() });

      let caught: unknown;
      try {
        await backend.connect({
          host: 'example.cloud.databricks.com',
          path: '/sql/1.0/warehouses/abc',
          authType: 'databricks-oauth',
          persistence: { read: async () => undefined, persist: async () => undefined },
        });
      } catch (err) {
        caught = err;
      }
      expect(caught).to.be.instanceOf(HiveDriverError);
      expect((caught as Error).message).to.match(/predates it/);
      expect(calls).to.have.lengthOf(0);
      await backend.close();
    });
  });
});
