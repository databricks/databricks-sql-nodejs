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

import HiveDriverError from '../errors/HiveDriverError';
import OAuthPersistence from '../connection/auth/DatabricksOAuth/OAuthPersistence';
import OAuthToken from '../connection/auth/DatabricksOAuth/OAuthToken';
import { scopesMatch } from '../connection/auth/DatabricksOAuth/OAuthScope';

/** Key the napi binding passes to `tokenLoad`. */
export interface KernelTokenStoreKey {
  host: string;
  clientId: string;
  scopes: Array<string>;
}

/** Argument the napi binding passes to `tokenSave`: the key and the token as kernel store JSON. */
export interface KernelTokenStoreSave extends KernelTokenStoreKey {
  token: string;
}

/** The `openSession` callbacks that replace the kernel's on-disk token cache. */
export interface KernelTokenStoreCallbacks {
  tokenLoad: (key: KernelTokenStoreKey) => Promise<string | null>;
  tokenSave: (entry: KernelTokenStoreSave) => Promise<void>;
}

/** Kernel store JSON, the shape the Rust `token_from_store_json` accepts. */
interface StoredToken {
  access_token: string;
  refresh_token?: string;
  scopes?: Array<string>;
}

/**
 * Adapts a host-keyed `OAuthPersistence` to the kernel's `{host, clientId, scopes}` store.
 * `host` is the configured host, the same key the Thrift backend passes to `persistence`; the
 * kernel's normalised host (scheme, port) is ignored, since one backend serves one host.
 * A rejection from `read` or `persist` reaches the kernel, which treats a failed load as a
 * cache miss and logs a failed save without failing the connection.
 */
export function toKernelTokenStore(persistence: OAuthPersistence, host: string): KernelTokenStoreCallbacks {
  if (typeof persistence.read !== 'function' || typeof persistence.persist !== 'function') {
    throw new HiveDriverError('kernel backend: `persistence` must implement `read(host)` and `persist(host, token)`.');
  }
  return {
    tokenLoad: async ({ scopes }) => {
      const token = await persistence.read(host);
      // Thrift parity: a token issued for other scopes is a miss, so a new one is acquired.
      if (!token || !scopesMatch(token.scopes, scopes)) {
        return null;
      }
      const stored: StoredToken = {
        access_token: token.accessToken,
        refresh_token: token.refreshToken,
        scopes: token.scopes ?? scopes,
      };
      return JSON.stringify(stored);
    },
    tokenSave: async ({ scopes, token }) => {
      const stored = JSON.parse(token) as StoredToken;
      // Persist the requested scopes, not the grant: the IdP may grant a different set, and a
      // stored set that differs from the requested one would miss on every later load.
      await persistence.persist(host, new OAuthToken(stored.access_token, stored.refresh_token, scopes));
    },
  };
}

/**
 * Fails before any network I/O when the loaded binding predates the token store. An older
 * binding ignores the extra `openSession` arguments without error, so the check must come first.
 */
export function assertU2mTokenStoreSupported(binding: object): void {
  const probe = (binding as { supportsU2MTokenStore?: () => boolean }).supportsU2MTokenStore;
  if (typeof probe !== 'function' || !probe()) {
    throw new HiveDriverError(
      'kernel backend: `persistence` needs a kernel native binding with U2M token-store support, ' +
        'but the installed @databricks/databricks-sql-kernel-* binding predates it. Upgrade the ' +
        'native binding, or remove `persistence` to use the kernel disk cache.',
    );
  }
}
