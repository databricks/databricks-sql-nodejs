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

import { KernelNativeBinding, KernelConnection } from '../../../../lib/kernel/KernelNativeLoader';
import IClientContext from '../../../../lib/contracts/IClientContext';

export interface RecordedCall {
  method: string;
  args: unknown[];
}

/**
 * Minimal `IClientContext` for kernel backend tests. `KernelBackend` requires a
 * context (it threads logger/config into the session → operation chain), so
 * even auth-routing tests that never log must supply one. Only `getLogger`
 * is wired (to a no-op); the rest throw if unexpectedly reached.
 */
export function makeFakeContext(): IClientContext {
  const notUsed = () => {
    throw new Error('IClientContext member not expected to be used by this test');
  };
  return {
    getConfig: () => ({} as ReturnType<IClientContext['getConfig']>),
    getLogger: () => ({ log: () => {} }),
    getConnectionProvider: notUsed,
    getClient: notUsed,
    getDriver: notUsed,
  } as unknown as IClientContext;
}

export interface FakeBinding {
  binding: KernelNativeBinding;
  calls: RecordedCall[];
}

/**
 * Build a fake `KernelNativeBinding` that records every `openSession` call
 * and returns a `Connection` whose `close()` is also recorded. Shared
 * across the kernel auth unit-test files (PAT / M2M / U2M / future flows)
 * so the closure shape lives in exactly one place.
 *
 * No real native code runs — the fake is structural-typing-only.
 */
export function makeFakeBinding(): FakeBinding {
  const calls: RecordedCall[] = [];

  const fakeConnection = {
    async executeStatement() {
      throw new Error('not used in this test');
    },
    async close() {
      calls.push({ method: 'connection.close', args: [] });
    },
  };

  // Cast the whole fake through `unknown`: the real binding type carries an
  // `AuthMode` const enum (and may gain more members), which can't be
  // fabricated as a runtime value, so a structural cast is the pragmatic seam.
  const binding = {
    version() {
      return 'fake-binding';
    },
    // Records every argument, including the U2M token-store callbacks passed after the headers.
    async openSession(opts: Parameters<KernelNativeBinding['openSession']>[0], ...rest: unknown[]) {
      calls.push({ method: 'openSession', args: [opts, ...rest] });
      return fakeConnection as unknown as KernelConnection;
    },
    // Mirrors a binding built with the U2M token store.
    supportsU2MTokenStore() {
      return true;
    },
    Connection: function FakeConnection() {},
    Statement: function FakeStatement() {},
  } as unknown as KernelNativeBinding;

  return { binding, calls };
}
