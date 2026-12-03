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

/* eslint-disable no-await-in-loop */
import { expect } from 'chai';
import { Headers, HeadersInit } from 'node-fetch';
import sinon from 'sinon';
import DBSQLClient from '../../../lib/DBSQLClient';
import ThriftBackend from '../../../lib/thrift-backend/ThriftBackend';
import StatusError from '../../../lib/errors/StatusError';
import reydenCache from '../../../lib/ReydenWarehouseCache';
import { TStatusCode } from '../../../thrift/TCLIService_types';
import * as KernelNativeLoader from '../../../lib/kernel/KernelNativeLoader';
import KernelBackend from '../../../lib/kernel/KernelBackend';
import { toKernelHeaderEntries } from '../../../lib/kernel/KernelAuth';
import { KernelNativeBinding } from '../../../lib/kernel/KernelNativeLoader';
import IAuthentication from '../../../lib/connection/contracts/IAuthentication';
import IClientContext from '../../../lib/contracts/IClientContext';
import AuthenticationError from '../../../lib/errors/AuthenticationError';
import TokenProviderAuthenticator from '../../../lib/connection/auth/tokenProvider/TokenProviderAuthenticator';
import CachedTokenProvider from '../../../lib/connection/auth/tokenProvider/CachedTokenProvider';
import ExternalTokenProvider from '../../../lib/connection/auth/tokenProvider/ExternalTokenProvider';
import { makeFakeContext } from './_helpers/fakeBinding';

type HeaderProvider = () => Promise<Array<{ name: string; value: string }>>;

function makeBinding() {
  const calls: Array<{ options: Record<string, unknown>; headerProvider?: HeaderProvider; argCount: number }> = [];
  const binding = {
    version: () => 'fake-binding',
    async openSession(...args: [Record<string, unknown>, HeaderProvider?]) {
      calls.push({ options: args[0], headerProvider: args[1], argCount: args.length });
      return { sessionId: 'sess', close: async () => {} };
    },
  } as unknown as KernelNativeBinding;
  return { binding, calls };
}

function contextWith(authProvider?: IAuthentication): IClientContext {
  return { ...makeFakeContext(), getAuthProvider: () => authProvider } as IClientContext;
}

const connection = { host: 'example.cloud.databricks.com', path: '/sql/1.0/warehouses/abc' };

describe('KernelBackend — External auth (custom, token-provider, external-token)', () => {
  it('passes the client provider to openSession and calls it on every request', async () => {
    let calls = 0;
    const provider: IAuthentication = {
      authenticate: async () => {
        calls += 1;
        return { Authorization: `Bearer tok-${calls}`, 'X-Probe': 'p' };
      },
    };
    for (const authType of ['custom', 'token-provider', 'external-token'] as const) {
      calls = 0;
      const { binding, calls: opens } = makeBinding();
      const backend = new KernelBackend({ context: contextWith(provider), nativeBinding: binding });
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      await backend.connect({ ...connection, authType } as any);
      await backend.openSession({});

      expect(opens[0].options.authMode, authType).to.equal('External');
      expect(calls, 'not called before the kernel asks').to.equal(0);
      const headerProvider = opens[0].headerProvider as HeaderProvider;
      expect(await headerProvider()).to.deep.equal([
        { name: 'Authorization', value: 'Bearer tok-1' },
        { name: 'X-Probe', value: 'p' },
      ]);
      expect((await headerProvider())[0].value).to.equal('Bearer tok-2');
    }
  });

  it('keeps the token-provider cache: getToken() runs once while the token is valid', async () => {
    let getTokenCalls = 0;
    const chain = new TokenProviderAuthenticator(
      new CachedTokenProvider(
        new ExternalTokenProvider(async () => {
          getTokenCalls += 1;
          return 'opaque-token';
        }),
      ),
      makeFakeContext(),
    );
    const { binding, calls: opens } = makeBinding();
    const backend = new KernelBackend({ context: contextWith(chain), nativeBinding: binding });
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    await backend.connect({ ...connection, authType: 'external-token', getToken: async () => 'unused' } as any);
    await backend.openSession({});

    const headerProvider = opens[0].headerProvider as HeaderProvider;
    for (let i = 0; i < 3; i += 1) {
      expect(await headerProvider()).to.deep.equal([{ name: 'Authorization', value: 'Bearer opaque-token' }]);
    }
    expect(getTokenCalls).to.equal(1);
  });

  it('surfaces a provider rejection unchanged to the kernel', async () => {
    const failure = new Error('provider is down');
    const { binding, calls: opens } = makeBinding();
    const backend = new KernelBackend({
      context: contextWith({ authenticate: () => Promise.reject(failure) }),
      nativeBinding: binding,
    });
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    await backend.connect({ ...connection, authType: 'custom', provider: {} } as any);
    await backend.openSession({});

    let thrown: unknown;
    try {
      await (opens[0].headerProvider as HeaderProvider)();
    } catch (error) {
      thrown = error;
    }
    expect(thrown).to.equal(failure);
  });

  it('passes an array-valued Authorization from a custom provider to the kernel', async () => {
    const { binding, calls: opens } = makeBinding();
    const provider: IAuthentication = { authenticate: async () => ({ Authorization: ['Bearer fake-token'] }) };
    const backend = new KernelBackend({ context: contextWith(provider), nativeBinding: binding });
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    await backend.connect({ ...connection, authType: 'custom', provider } as any);
    await backend.openSession({});

    expect(await (opens[0].headerProvider as HeaderProvider)()).to.deep.equal([
      { name: 'Authorization', value: 'Bearer fake-token' },
    ]);
  });

  it('rejects at connect when the client has no provider', async () => {
    const { binding } = makeBinding();
    const backend = new KernelBackend({ context: contextWith(undefined), nativeBinding: binding });
    let thrown: unknown;
    try {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      await backend.connect({ ...connection, authType: 'custom' } as any);
    } catch (error) {
      thrown = error;
    }
    expect(thrown).to.be.instanceOf(AuthenticationError);
    expect((thrown as Error).message).to.match(/authType 'custom' requires its provider/);
  });

  it('opens other auth modes without a header provider', async () => {
    const { binding, calls: opens } = makeBinding();
    const provider: IAuthentication = { authenticate: async () => ({}) };
    const backend = new KernelBackend({ context: contextWith(provider), nativeBinding: binding });
    await backend.connect({ ...connection, token: 'dapi-fake' });
    await backend.openSession({});

    expect(opens[0].options.authMode).to.equal('Pat');
    expect(opens[0].argCount).to.equal(1);
  });
});

describe('DBSQLClient — injected authentication provider on the kernel', () => {
  for (const fallback of [false, true]) {
    for (const withPat of [false, true]) {
      it(`uses the injected provider with ${withPat ? 'a PAT' : 'no authType'}${
        fallback ? ' after KP001' : ''
      }`, async () => {
        const { binding, calls: opens } = makeBinding();
        const sandbox = sinon.createSandbox();
        const client = new DBSQLClient();
        const authenticate = sandbox.stub().resolves({ Authorization: 'Bearer injected' });
        const provider: IAuthentication = { authenticate };
        const options = {
          ...connection,
          ...(withPat ? { authType: 'access-token' as const, token: 'dapi-other-principal' } : {}),
          telemetryEnabled: false,
          useKernel: !fallback,
        };
        sandbox.stub(KernelNativeLoader, 'getKernelNative').returns(binding);
        if (fallback) {
          // Stub Thrift I/O but exercise real fallback and kernel auth routing.
          sandbox.stub(client as any, 'createConnectionProvider').returns({
            getThriftConnection: async () => ({ on: () => {} }),
          });
          sandbox.stub(ThriftBackend.prototype as any, 'openSessionWithThrift').rejects(
            new StatusError({
              statusCode: TStatusCode.ERROR_STATUS,
              errorMessage: 'Thrift rejected',
              sqlState: 'KP001',
            }),
          );
        }
        try {
          await client.connect(options as any, provider);
          await client.openSession();
          expect(opens).to.have.length(1);
          expect(opens[0].options.authMode).to.equal('External');
          expect(opens[0].options).not.to.have.property('token');
          expect(authenticate.called).to.be.false;
          expect(await (opens[0].headerProvider as HeaderProvider)()).to.deep.equal([
            { name: 'Authorization', value: 'Bearer injected' },
          ]);
          expect(authenticate.calledOnce).to.be.true;
          expect(options).not.to.have.property('provider');
        } finally {
          await client.close();
          sandbox.restore();
          reydenCache.clear();
        }
      });
    }
  }
});

describe('toKernelHeaderEntries', () => {
  it('accepts every HeadersInit shape', () => {
    const expected = [
      { name: 'authorization', value: 'Bearer t' },
      { name: 'x-probe', value: 'p' },
    ];
    const shapes = [
      { authorization: 'Bearer t', 'x-probe': 'p' },
      [
        ['authorization', 'Bearer t'],
        ['x-probe', 'p'],
      ],
      new Headers({ authorization: 'Bearer t', 'x-probe': 'p' }),
    ];
    for (const shape of shapes) {
      expect(toKernelHeaderEntries(shape)).to.deep.equal(expected);
    }
    expect(toKernelHeaderEntries({})).to.deep.equal([]);
  });

  it('keeps array-valued headers, as node-fetch sends them on Thrift', () => {
    expect(toKernelHeaderEntries({ Authorization: ['Bearer fake-token'], 'X-Multi': ['a', 'b'] })).to.deep.equal([
      { name: 'Authorization', value: 'Bearer fake-token' },
      { name: 'X-Multi', value: 'a,b' },
    ]);
  });

  it('stringifies non-string values instead of dropping them', () => {
    const headers = { Authorization: 'Bearer t', 'X-Num': 5, 'X-Bool': true } as unknown as HeadersInit;
    expect(toKernelHeaderEntries(headers)).to.deep.equal([
      { name: 'Authorization', value: 'Bearer t' },
      { name: 'X-Num', value: '5' },
      { name: 'X-Bool', value: 'true' },
    ]);
    const pairs = [
      ['Authorization', 'Bearer t'],
      ['X-Num', 7],
    ] as unknown as HeadersInit;
    expect(toKernelHeaderEntries(pairs)).to.deep.equal([
      { name: 'Authorization', value: 'Bearer t' },
      { name: 'X-Num', value: '7' },
    ]);
  });

  it('combines a repeated name (any case) under the first name, as node-fetch does', () => {
    expect(
      toKernelHeaderEntries([
        ['X-P', 'one'],
        ['x-p', 'two'],
      ]),
    ).to.deep.equal([{ name: 'X-P', value: 'one, two' }]);
    expect(toKernelHeaderEntries({ 'X-A': '1', 'x-a': '2' })).to.deep.equal([{ name: 'X-A', value: '1, 2' }]);
  });

  it('skips undefined and null values', () => {
    const headers = { Authorization: 'Bearer t', 'X-Undef': undefined, 'X-Null': null } as unknown as HeadersInit;
    expect(toKernelHeaderEntries(headers)).to.deep.equal([{ name: 'Authorization', value: 'Bearer t' }]);
  });

  it('rejects a malformed header pair without echoing its contents', () => {
    const pairs = [['Authorization', 'Bearer secret-value', 'extra']] as unknown as HeadersInit;
    expect(() => toKernelHeaderEntries(pairs))
      .to.throw(TypeError, /header pair 0/)
      .with.property('message')
      .that.does.not.include('secret-value');
  });
});
