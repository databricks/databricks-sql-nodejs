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
import { buildKernelConnectionOptions } from '../../../lib/kernel/KernelAuth';
import { ConnectionOptions } from '../../../lib/contracts/IDBSQLClient';
import AuthenticationError from '../../../lib/errors/AuthenticationError';
import HiveDriverError from '../../../lib/errors/HiveDriverError';

describe('KernelAuth — PAT auth options builder', () => {
  describe('buildKernelConnectionOptions', () => {
    it('accepts a bare access-token PAT (undefined authType)', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        token: 'dapi-fake-pat',
      };

      const native = buildKernelConnectionOptions(opts);
      expectNativeConnectionOptions(native, {
        hostName: 'example.cloud.databricks.com',
        httpPath: '/sql/1.0/warehouses/abc',
        intervalsAsString: true,
        authMode: 'Pat',
        token: 'dapi-fake-pat',
      });
    });

    it('accepts an explicit access-token PAT', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'access-token',
        token: 'dapi-fake-pat',
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('Pat');
      if (native.authMode === 'Pat') {
        expect(native.token).to.equal('dapi-fake-pat');
      }
    });

    it('prepends `/` to a path missing the leading slash', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: 'sql/1.0/warehouses/abc',
        token: 'dapi-fake-pat',
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.httpPath).to.equal('/sql/1.0/warehouses/abc');
    });

    it('throws AuthenticationError when token is missing', () => {
      const opts = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'access-token',
        // no token
      } as unknown as ConnectionOptions;

      expect(() => buildKernelConnectionOptions(opts)).to.throw(AuthenticationError, /non-empty PAT/);
    });

    it('throws AuthenticationError when token is an empty string', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        token: '',
      };

      expect(() => buildKernelConnectionOptions(opts)).to.throw(AuthenticationError, /non-empty PAT/);
    });

    it('accepts databricks-oauth without oauthClientSecret as the U2M happy path', () => {
      const opts: ConnectionOptions = {
        host: 'example.cloud.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        authType: 'databricks-oauth',
      };

      const native = buildKernelConnectionOptions(opts);
      expect(native.authMode).to.equal('OAuthU2m');
    });

    it('maps custom, token-provider and external-token to External without a token or federation id', () => {
      for (const authType of ['custom', 'token-provider', 'external-token'] as const) {
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        const opts = {
          host: 'h',
          path: '/p',
          authType,
          enableTokenFederation: true,
          federationClientId: 'fed-client',
        } as any;
        const native = buildKernelConnectionOptions(opts);
        expect(native.authMode, authType).to.equal('External');
        expect(native, authType).to.not.have.any.keys('token', 'identityFederationClientId');
      }
    });

    it('rejects an unknown auth mode with a clear unsupported-mode error', () => {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const opts = { host: 'h', path: '/p', authType: 'bogus' } as any;
      expect(() => buildKernelConnectionOptions(opts)).to.throw(HiveDriverError, /unsupported auth mode 'bogus'/);
    });
  });

  // Note: KernelBackend.connect/openSession round-trip + error-path coverage
  // moved to tests/unit/kernel/execution.test.ts during the kernel-integration
  // merge (the execution branch's KernelBackend constructor signature
  // {context, nativeBinding} supersedes the auth-only (binding) shape).
  // OAuth-specific flow-dispatch tests live in auth-m2m.test.ts and
  // auth-u2m.test.ts; M2M end-to-end against a live workspace lives in
  // tests/integration/kernel/auth-m2m-e2e.test.ts.
});
