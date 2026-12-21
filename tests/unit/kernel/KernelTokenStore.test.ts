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
import OAuthPersistence, { OAuthPersistenceCache } from '../../../lib/connection/auth/DatabricksOAuth/OAuthPersistence';
import OAuthToken from '../../../lib/connection/auth/DatabricksOAuth/OAuthToken';
import HiveDriverError from '../../../lib/errors/HiveDriverError';
import {
  assertU2mTokenStoreSupported,
  KernelTokenStoreKey,
  toKernelTokenStore,
} from '../../../lib/kernel/KernelTokenStore';

// The configured host, as `options.host` carries it (what Thrift keys on).
const HOST = 'example.cloud.databricks.com';

// The key the napi binding passes: the kernel's normalised host, not the configured one.
const KEY: KernelTokenStoreKey = {
  host: `https://${HOST}`,
  clientId: 'databricks-sql-connector',
  scopes: ['sql', 'offline_access'],
};

describe('toKernelTokenStore', () => {
  it('round-trips a saved token through the kernel store JSON', async () => {
    const store = toKernelTokenStore(new OAuthPersistenceCache(), HOST);

    expect(await store.tokenLoad(KEY)).to.equal(null);

    await store.tokenSave({
      ...KEY,
      token: JSON.stringify({
        access_token: 'access-1',
        token_type: 'Bearer',
        refresh_token: 'refresh-1',
        expires_at: '2100-01-01T00:00:00Z',
        scopes: ['sql', 'offline_access'],
        stale_threshold_seconds: 60,
      }),
    });

    const loaded = JSON.parse((await store.tokenLoad(KEY)) as string);
    expect(loaded).to.deep.equal({
      access_token: 'access-1',
      refresh_token: 'refresh-1',
      scopes: ['sql', 'offline_access'],
    });
  });

  it('persists the requested scopes, not the scopes the IdP granted', async () => {
    const persist = sinon.stub().resolves();
    const store = toKernelTokenStore({ read: sinon.stub().resolves(undefined), persist }, HOST);

    await store.tokenSave({
      ...KEY,
      token: JSON.stringify({ access_token: 'a', refresh_token: 'r', scopes: ['sql'] }),
    });

    const saved = persist.firstCall.args[1] as OAuthToken;
    expect(saved.scopes).to.deep.equal(['sql', 'offline_access']);
  });

  it('reads back a token saved with requested scopes even when the grant differed', async () => {
    const stored = new Map<string, OAuthToken>();
    const store = toKernelTokenStore(
      {
        read: async (host: string) => stored.get(host),
        persist: async (host: string, token: OAuthToken) => {
          stored.set(host, token);
        },
      },
      HOST,
    );

    await store.tokenSave({
      ...KEY,
      token: JSON.stringify({ access_token: 'a', refresh_token: 'r', scopes: ['sql'] }),
    });

    expect(await store.tokenLoad(KEY)).to.not.equal(null);
  });

  it('treats a token issued for other scopes as a miss, as the Thrift backend does', async () => {
    const persistence: OAuthPersistence = {
      read: sinon.stub().resolves(new OAuthToken('access-1', 'refresh-1', ['all-apis', 'offline_access'])),
      persist: sinon.stub().resolves(),
    };
    expect(await toKernelTokenStore(persistence, HOST).tokenLoad(KEY)).to.equal(null);
  });

  it('accepts a token that records no scopes', async () => {
    const persistence: OAuthPersistence = {
      read: sinon.stub().resolves(new OAuthToken('access-1', 'refresh-1')),
      persist: sinon.stub().resolves(),
    };

    const loaded = JSON.parse((await toKernelTokenStore(persistence, HOST).tokenLoad(KEY)) as string);
    expect(loaded.access_token).to.equal('access-1');
    expect(loaded.scopes).to.deep.equal(KEY.scopes);
  });

  it('returns a miss when the store has no token for the host', async () => {
    const persistence: OAuthPersistence = {
      read: sinon.stub().resolves(undefined),
      persist: sinon.stub().resolves(),
    };
    expect(await toKernelTokenStore(persistence, HOST).tokenLoad(KEY)).to.equal(null);
  });

  it('keys the persistence by the configured host, ignoring the kernel-normalised host', async () => {
    const read = sinon.stub().resolves(undefined);
    const persist = sinon.stub().resolves();
    const store = toKernelTokenStore({ read, persist }, HOST);

    await store.tokenLoad({ ...KEY, host: 'http://example.cloud.databricks.com:8443/' });
    await store.tokenSave({ ...KEY, token: JSON.stringify({ access_token: 'a' }) });

    expect(read.firstCall.args[0]).to.equal(HOST);
    expect(persist.firstCall.args[0]).to.equal(HOST);
  });

  it('propagates a failed read as a rejection', async () => {
    const store = toKernelTokenStore(
      { read: sinon.stub().rejects(new Error('keychain locked')), persist: sinon.stub().resolves() },
      HOST,
    );

    let caught: unknown;
    try {
      await store.tokenLoad(KEY);
    } catch (err) {
      caught = err;
    }
    expect((caught as Error).message).to.equal('keychain locked');
  });

  it('propagates a failed persist as a rejection', async () => {
    const store = toKernelTokenStore(
      { read: sinon.stub().resolves(undefined), persist: sinon.stub().rejects(new Error('disk full')) },
      HOST,
    );

    let caught: unknown;
    try {
      await store.tokenSave({ ...KEY, token: JSON.stringify({ access_token: 'a' }) });
    } catch (err) {
      caught = err;
    }
    expect((caught as Error).message).to.equal('disk full');
  });

  it('rejects a persistence object that lacks read or persist', () => {
    expect(() => toKernelTokenStore({ read: sinon.stub() } as unknown as OAuthPersistence, HOST)).to.throw(
      HiveDriverError,
      /must implement `read\(host\)` and `persist\(host, token\)`/,
    );
  });
});

describe('assertU2mTokenStoreSupported', () => {
  it('passes when the binding reports token-store support', () => {
    expect(() => assertU2mTokenStoreSupported({ supportsU2MTokenStore: () => true })).not.to.throw();
  });

  it('fails clearly when the binding does not export the probe', () => {
    expect(() => assertU2mTokenStoreSupported({})).to.throw(HiveDriverError, /predates it/);
  });

  it('fails when the binding reports no token-store support', () => {
    expect(() => assertU2mTokenStoreSupported({ supportsU2MTokenStore: () => false })).to.throw(
      HiveDriverError,
      /predates it/,
    );
  });
});
