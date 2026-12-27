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
import Int64 from 'node-int64';
import { tableFromArrays, tableToIPC } from 'apache-arrow';
import expectNativeConnectionOptions from './_helpers/nativeOptions';
import KernelBackend from '../../../lib/kernel/KernelBackend';
import KernelSessionBackend from '../../../lib/kernel/KernelSessionBackend';
import KernelOperationBackend from '../../../lib/kernel/KernelOperationBackend';
import DBSQLSession from '../../../lib/DBSQLSession';
import DBSQLOperation from '../../../lib/DBSQLOperation';
import asyncDisposable from '../../../lib/asyncDisposable';
import { KernelNativeBinding, KernelConnection, KernelStatement } from '../../../lib/kernel/KernelNativeLoader';
import { KernelColumnarBatch } from '../../../lib/kernel/KernelColumnarBatch';
import ArrowResultConverter from '../../../lib/result/ArrowResultConverter';
import IClientContext, { ClientConfig } from '../../../lib/contracts/IClientContext';
import { CrossReferenceRequest, PrimaryKeysRequest } from '../../../lib/contracts/IDBSQLSession';
import IDBSQLLogger, { LogLevel } from '../../../lib/contracts/IDBSQLLogger';
import HiveDriverError from '../../../lib/errors/HiveDriverError';
import ParameterError from '../../../lib/errors/ParameterError';
import OperationStateError, { OperationStateErrorCode } from '../../../lib/errors/OperationStateError';
import { ConnectionOptions } from '../../../lib/contracts/IDBSQLClient';
import { OperationState } from '../../../lib/contracts/OperationStatus';
import { DBSQLParameter, DBSQLParameterType } from '../../../lib/DBSQLParameter';

// -----------------------------------------------------------------------------
// Fakes — minimal stand-ins for the napi-rs generated surface and the
// IClientContext side of the abstraction. Keeping them inline avoids
// pulling in test-only fixtures from outside the kernel/ namespace.
// -----------------------------------------------------------------------------

class FakeNativeStatement implements KernelStatement {
  public closed = false;

  public cancelled = false;

  // Mirrors the kernel `Statement.statementId` getter.
  public readonly statementId = '01ef-fake-statement-id';

  public readonly isVolumeOperation = false;

  public async fetchNextBatch(): Promise<{ ipcBytes: Buffer } | null> {
    return null;
  }

  // schema() is synchronous on the merged-kernel binding.
  public schema() {
    return { ipcBytes: Buffer.alloc(0) };
  }

  public async cancel() {
    this.cancelled = true;
  }

  public async close() {
    this.closed = true;
  }

  // Status accessors added by the kernel's status-fields surface. The values
  // are configurable so a test can assert non-null rich-status (e.g. a DML
  // `numModifiedRows`) propagates through `op.status()`; they default to all-
  // null, matching a SELECT / metadata statement that carries none.
  public rich: KernelRichStatusValues = {
    numModifiedRows: null,
    displayMessage: null,
    diagnosticInfo: null,
    errorDetailsJson: null,
  };

  // Counts every rich-field accessor call so a test can assert the backend
  // memoizes the read on a terminal statement (re-`status()` must not re-hit
  // the FFI accessors).
  public richReads = 0;

  public async numModifiedRows(): Promise<number | null> {
    this.richReads += 1;
    return this.rich.numModifiedRows;
  }

  public async displayMessage(): Promise<string | null> {
    this.richReads += 1;
    return this.rich.displayMessage;
  }

  public async diagnosticInfo(): Promise<string | null> {
    this.richReads += 1;
    return this.rich.diagnosticInfo;
  }

  public async errorDetailsJson(): Promise<string | null> {
    this.richReads += 1;
    return this.rich.errorDetailsJson;
  }
}

interface KernelRichStatusValues {
  numModifiedRows: number | null;
  displayMessage: string | null;
  diagnosticInfo: string | null;
  errorDetailsJson: string | null;
}

const int32Ipc = (values: number[]) =>
  Buffer.from(tableToIPC(tableFromArrays({ x: Int32Array.from(values) }), 'stream'));

/**
 * Result handle serving Int32 batches of column `x`: as IPC bytes from
 * `fetchNextBatch()` and, when `columnar`, as Arrow arrays from
 * `fetchNextColumnarBatch()`. Counts the calls to each; the fetch numbered
 * `failAt` (1-based, either method) rejects with `error` instead.
 */
class FakeBatchStatement extends FakeNativeStatement {
  public readonly fetches = { ipc: 0, columnar: 0 };

  public fetchNextColumnarBatch?: () => Promise<KernelColumnarBatch | null>;

  private readonly batches: number[][];

  constructor(
    batches: number[][],
    private readonly options: { columnar?: boolean; failAt?: number; error?: Error; onFetch?: () => void } = {},
  ) {
    super();
    this.batches = [...batches];
    if (options.columnar) {
      this.fetchNextColumnarBatch = async () => {
        this.fetches.columnar += 1;
        const values = this.next();
        return values === null
          ? null
          : {
              numRows: values.length,
              columns: [
                {
                  length: values.length,
                  offset: 0,
                  nullCount: 0,
                  buffers: [null, Buffer.from(Int32Array.from(values).buffer)],
                  children: [],
                },
              ],
            };
      };
    }
  }

  public schema() {
    return { ipcBytes: int32Ipc([]) };
  }

  public async fetchNextBatch() {
    this.fetches.ipc += 1;
    const values = this.next();
    return values === null ? null : { ipcBytes: int32Ipc(values) };
  }

  private next(): number[] | null {
    this.options.onFetch?.();
    if (this.fetches.ipc + this.fetches.columnar === this.options.failAt) {
      throw this.options.error;
    }
    return this.batches.shift() ?? null;
  }
}

/**
 * Fake `AsyncStatement` (the `submitStatement` return). `status()` reports a
 * configurable state (default Succeeded); `awaitResult()` yields a fetch handle
 * (reuses `FakeNativeStatement`'s fetchNextBatch/schema surface).
 */
class FakeAsyncStatement {
  public cancelled = false;

  public closed = false;

  public statusCalls = 0;

  public awaitResultError: Error | null = null;

  public statusError: Error | null = null;

  // Successive status() returns drain this queue; the last value sticks.
  private readonly states: string[];

  public readonly statementId = '01ef-fake-async-id';

  constructor(
    statusValue: string | string[] = 'Succeeded',
    public readonly resultHandle: FakeNativeStatement = new FakeNativeStatement(),
  ) {
    this.states = Array.isArray(statusValue) ? [...statusValue] : [statusValue];
  }

  public async status(): Promise<string> {
    this.statusCalls += 1;
    if (this.statusError) {
      throw this.statusError;
    }
    return this.states.length > 1 ? (this.states.shift() as string) : this.states[0];
  }

  public async awaitResult(): Promise<FakeNativeStatement> {
    if (this.awaitResultError) {
      throw this.awaitResultError;
    }
    return this.resultHandle;
  }

  public async cancel(): Promise<void> {
    this.cancelled = true;
  }

  public async close(): Promise<void> {
    this.closed = true;
  }

  // Extended status accessors exposed on the napi AsyncStatement. The kernel
  // populates them off the terminal GetStatement poll (a DML's count rides on
  // that response); configurable here to assert the driver surfaces them
  // through op.status() on the async path.
  public rich: KernelRichStatusValues = {
    numModifiedRows: null,
    displayMessage: null,
    diagnosticInfo: null,
    errorDetailsJson: null,
  };

  public async numModifiedRows(): Promise<number | null> {
    return this.rich.numModifiedRows;
  }

  public async displayMessage(): Promise<string | null> {
    return this.rich.displayMessage;
  }

  public async diagnosticInfo(): Promise<string | null> {
    return this.rich.diagnosticInfo;
  }

  public async errorDetailsJson(): Promise<string | null> {
    return this.rich.errorDetailsJson;
  }
}

/**
 * Fake `CancellableExecution` (the `executeStatementCancellable` return — the
 * sync `runAsync: false` query path). `result()` drives the (already-terminal,
 * in the fake) execution and yields the terminal statement fetch handle;
 * `cancel()` flips a flag and, if armed, makes a pending `result()` reject with
 * a Cancelled-shaped kernel error to model mid-compute interruption.
 */
class FakeCancellableExecution {
  public cancelled = false;

  public resultCalls = 0;

  public resultError: Error | null = null;

  // Mirrors the real `CancellableExecution.statementId`: `null` until the
  // initial execute round-trip publishes the server id mid-`result()`. The
  // resolved `Statement` (resultHandle) carries the id (`FakeNativeStatement`).
  public readonly statementId: string | null = null;

  // When set, the result() promise stays pending until cancel() rejects it,
  // modelling a still-running blocking execute that a concurrent cancel aborts.
  private pendingResolve?: (stmt: FakeNativeStatement) => void;

  private pendingReject?: (err: Error) => void;

  constructor(public readonly resultHandle: FakeNativeStatement = new FakeNativeStatement()) {}

  // When true, result() does not resolve until cancel()/an error fires.
  public block = false;

  public async result(): Promise<FakeNativeStatement> {
    this.resultCalls += 1;
    if (this.resultError) {
      throw this.resultError;
    }
    if (this.block) {
      return new Promise<FakeNativeStatement>((resolve, reject) => {
        this.pendingResolve = resolve;
        this.pendingReject = reject;
      });
    }
    return this.resultHandle;
  }

  public async cancel(): Promise<void> {
    this.cancelled = true;
    // Model the server flipping the statement terminal: a parked result()
    // rejects with the kernel's Cancelled error envelope.
    if (this.pendingReject) {
      const err = new Error('statement cancelled');
      this.pendingReject(err);
      this.pendingReject = undefined;
      this.pendingResolve = undefined;
    }
  }

  // Resolve a parked (blocked) result() with the terminal statement, modelling
  // the server-side blocking execute finally completing.
  public release(): void {
    if (this.pendingResolve) {
      this.pendingResolve(this.resultHandle);
      this.pendingResolve = undefined;
      this.pendingReject = undefined;
    }
  }
}

class FakeNativeConnection implements KernelConnection {
  public closed = false;

  public lastSql?: string;

  // Records the per-statement options object passed to executeStatement
  // (undefined for the no-options path) so param-forwarding can be asserted.
  public lastOptions?: unknown;

  // Records every metadata call as `[method, ...args]` so the session
  // backend's request → napi-argument mapping can be asserted.
  public metadataCalls: Array<unknown[]> = [];

  public throwOnExecute: Error | null = null;

  public statementToReturn: FakeNativeStatement = new FakeNativeStatement();

  // Mirrors the kernel `Connection.sessionId` getter.
  public readonly sessionId = '01ef-fake-session-id';

  // Last AsyncStatement handed out by submitStatement (the async query path).
  public lastAsyncStatement?: FakeAsyncStatement;

  // The async submit state(s) the next FakeAsyncStatement should report.
  public submitStatusValue: string | string[] = 'Succeeded';

  // Last CancellableExecution handed out by executeStatementCancellable (the
  // sync `runAsync: false` query path — the DEFAULT).
  public lastCancellableExecution?: FakeCancellableExecution;

  // The bare blocking executeStatement path: the kernel backend's sync default
  // routes through executeStatementCancellable (below), but the binding still
  // exposes this for completeness.
  public async executeStatement(sql: string, options?: unknown): Promise<KernelStatement> {
    if (this.throwOnExecute) {
      throw this.throwOnExecute;
    }
    this.lastSql = sql;
    this.lastOptions = options;
    return this.statementToReturn;
  }

  // Rich status the next sync-execute's terminal Statement should report
  // (e.g. a DML `numModifiedRows`). Defaults to all-null (a SELECT).
  public richStatus?: KernelRichStatusValues;

  // Sync (`runAsync: false`, the DEFAULT) query path: records sql + options and
  // returns a pending CancellableExecution whose result() drives the execute.
  public async executeStatementCancellable(sql: string, options?: unknown): Promise<any> {
    if (this.throwOnExecute) {
      throw this.throwOnExecute;
    }
    this.lastSql = sql;
    this.lastOptions = options;
    const resultHandle = new FakeNativeStatement();
    if (this.richStatus) {
      resultHandle.rich = this.richStatus;
    }
    this.lastCancellableExecution = new FakeCancellableExecution(resultHandle);
    return this.lastCancellableExecution;
  }

  // directResults (`runAsync: false`, the DEFAULT) query path: records sql +
  // options and returns either a terminal `Statement` (Completed arm) or — when
  // `directReturnsRunning` is set — a pending `AsyncStatement` (Running arm),
  // the two arms `KernelSessionBackend.executeStatement` feature-detects via
  // `awaitResult`.
  public directReturnsRunning = false;

  public async executeStatementDirect(sql: string, options?: unknown): Promise<any> {
    if (this.throwOnExecute) {
      throw this.throwOnExecute;
    }
    this.lastSql = sql;
    this.lastOptions = options;
    if (this.directReturnsRunning) {
      this.lastAsyncStatement = new FakeAsyncStatement(this.submitStatusValue);
      return this.lastAsyncStatement;
    }
    return this.statementToReturn;
  }

  // Async-submit path: records sql + per-statement options (for forwarding
  // assertions) and returns a pending AsyncStatement.
  public async submitStatement(sql: string, options?: unknown): Promise<any> {
    if (this.throwOnExecute) {
      throw this.throwOnExecute;
    }
    this.lastSql = sql;
    this.lastOptions = options;
    this.lastAsyncStatement = new FakeAsyncStatement(this.submitStatusValue);
    return this.lastAsyncStatement;
  }

  private recordMetadata(method: string, args: unknown[]): Promise<KernelStatement> {
    this.metadataCalls.push([method, ...args]);
    return Promise.resolve(this.statementToReturn);
  }

  public listProcedures(catalog?: unknown, schemaPattern?: unknown, procedurePattern?: unknown) {
    return this.recordMetadata('listProcedures', [catalog, schemaPattern, procedurePattern]);
  }

  public listCatalogs() {
    return this.recordMetadata('listCatalogs', []);
  }

  public listSchemas(catalog?: unknown, schemaPattern?: unknown) {
    return this.recordMetadata('listSchemas', [catalog, schemaPattern]);
  }

  public listTables(catalog?: unknown, schemaPattern?: unknown, tablePattern?: unknown, tableTypes?: unknown) {
    return this.recordMetadata('listTables', [catalog, schemaPattern, tablePattern, tableTypes]);
  }

  public listColumns(catalog?: unknown, schemaPattern?: unknown, tablePattern?: unknown, columnPattern?: unknown) {
    return this.recordMetadata('listColumns', [catalog, schemaPattern, tablePattern, columnPattern]);
  }

  public listFunctions(catalog?: unknown, schemaPattern?: unknown, functionPattern?: unknown) {
    return this.recordMetadata('listFunctions', [catalog, schemaPattern, functionPattern]);
  }

  public listTableTypes() {
    return this.recordMetadata('listTableTypes', []);
  }

  public listTypeInfo() {
    return this.recordMetadata('listTypeInfo', []);
  }

  public getPrimaryKeys(catalog: unknown, schema: unknown, table: unknown) {
    return this.recordMetadata('getPrimaryKeys', [catalog, schema, table]);
  }

  public getCrossReference(
    parentCatalog: unknown,
    parentSchema: unknown,
    parentTable: unknown,
    foreignCatalog: unknown,
    foreignSchema: unknown,
    foreignTable: unknown,
  ) {
    return this.recordMetadata('getCrossReference', [
      parentCatalog,
      parentSchema,
      parentTable,
      foreignCatalog,
      foreignSchema,
      foreignTable,
    ]);
  }

  public async close(): Promise<void> {
    this.closed = true;
  }
}

function makeBinding(connection: KernelConnection): KernelNativeBinding & {
  openSessionStub: sinon.SinonStub;
} {
  const openSessionStub = sinon.stub().resolves(connection);
  // Structural cast through `unknown`: the binding type carries an `AuthMode`
  // const enum that can't be produced as a runtime value, so the whole fake
  // is cast rather than each member.
  const binding = {
    version: () => 'test',
    openSession: openSessionStub,
    Connection: function Connection() {},
    Statement: function Statement() {},
  } as unknown as KernelNativeBinding;
  return Object.assign(binding, { openSessionStub });
}

function makeContext(logger?: IDBSQLLogger, configOverrides: Partial<ClientConfig> = {}): IClientContext {
  const log: IDBSQLLogger = logger ?? {
    log(_level: LogLevel, _message: string): void {
      // no-op
    },
  };
  const config = configOverrides as ClientConfig;
  return {
    getConfig: () => config,
    getLogger: () => log,
    getConnectionProvider: async () => {
      throw new Error('not used by kernel backend');
    },
    getClient: async () => {
      throw new Error('not used by kernel backend');
    },
    getDriver: async () => {
      throw new Error('not used by kernel backend');
    },
  };
}

// -----------------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------------

describe('KernelBackend', () => {
  it('connect() captures the connection options and validates PAT auth', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });

    await backend.connect({
      host: 'example.databricks.com',
      path: '/sql/1.0/warehouses/abc',
      token: 'dapi-token',
    } as ConnectionOptions);

    // openSession should not have been called by connect()
    expect(binding.openSessionStub.called).to.equal(false);
  });

  // kernel-auth-u2m: `databricks-oauth` with no id/secret is now the U2M happy
  // path (M0 was PAT-only, but the OAuth M2M+U2M feature on kernel-auth-u2m
  // accepts the full set of `databricks-oauth` variants). M2M/U2M flow-
  // dispatch coverage lives in auth-m2m.test.ts / auth-u2m.test.ts;
  // Provider modes map to External (auth-external.test.ts), so only an
  // unknown authType is unsupported.
  it('connect() rejects unsupported auth modes', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });

    let thrown: unknown;
    try {
      await backend.connect({
        host: 'example.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        authType: 'bogus',
      } as any);
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
    expect((thrown as Error).message).to.match(/unsupported auth mode/);
  });

  it('connect() rejects missing token', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });

    let thrown: unknown;
    try {
      await backend.connect({
        host: 'example.databricks.com',
        path: '/sql/1.0/warehouses/abc',
        token: '',
      } as ConnectionOptions);
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
    // After kernel-integration merge, missing-token validation goes through
    // KernelAuth.buildKernelConnectionOptions which throws AuthenticationError
    // (extends HiveDriverError) with the "non-empty PAT" message.
    expect((thrown as Error).message).to.match(/non-empty PAT/);
  });

  it('openSession() throws if connect() was not called', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });

    let thrown: unknown;
    try {
      await backend.openSession({});
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
    expect((thrown as Error).message).to.match(/not connected/);
  });

  it('openSession() forwards hostName / httpPath / token to napi binding', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });

    await backend.connect({
      host: 'workspace.example',
      path: '/sql/1.0/warehouses/xyz',
      token: 'dapi-token',
      enableGeoSpatialSupport: false,
    } as ConnectionOptions);

    await backend.openSession({});

    expect(binding.openSessionStub.calledOnce).to.equal(true);
    const args = binding.openSessionStub.firstCall.args[0];
    // kernel-auth-u2m introduced the discriminated KernelNativeConnectionOptions
    // shape with a leading `authMode` tag — `'Pat'` for the PAT branch.
    // `intervalsAsString: true` is always set so the kernel result shape is a
    // byte-compatible drop-in for the Thrift backend (interval-as-string).
    expectNativeConnectionOptions(args, {
      hostName: 'workspace.example',
      httpPath: '/sql/1.0/warehouses/xyz',
      sessionConf: { cloudfetch_max_chunks_in_memory: '16' },
      authMode: 'Pat',
      token: 'dapi-token',
      intervalsAsString: true,
      enableGeoSpatialSupport: false,
    });
  });

  it('openSession() forwards kernel-owned telemetry config and runtime identity to napi binding', async () => {
    const savedEnv = process.env.DATABRICKS_TELEMETRY_DISABLED;
    delete process.env.DATABRICKS_TELEMETRY_DISABLED;

    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({
      context: makeContext(undefined, {
        telemetryEnabled: false,
        telemetryBatchSize: 17,
        telemetryFlushIntervalMs: 1_000,
        telemetryMaxRetries: 2,
        telemetryBackoffBaseMs: 50,
        telemetryCloseTimeoutMs: 2_500,
        telemetryCircuitBreakerThreshold: 3,
        telemetryCircuitBreakerTimeout: 60_000,
      }),
      nativeBinding: binding,
    });

    try {
      await backend.connect({
        host: 'workspace.example',
        path: '/sql/1.0/warehouses/xyz',
        token: 'dapi-token',
        telemetryEnabled: false,
      } as ConnectionOptions);

      await backend.openSession({});

      const args = binding.openSessionStub.firstCall.args[0] as Record<string, unknown>;
      expect(args.driverName).to.equal('nodejs-sql-driver');
      expect(args.driverVersion).to.be.a('string').and.not.equal('');
      expect(args.runtimeName).to.equal('Node.js');
      expect(args.runtimeVersion).to.equal(process.version);
      expect(args.runtimeVendor).to.equal('Node.js Foundation');
      expect(args.osName).to.equal(process.platform);
      expect(args.osVersion).to.be.a('string').and.not.equal('');
      expect(args.osArch).to.be.a('string').and.not.equal('');
      expect(args.localeName).to.be.a('string').and.not.equal('');
      expect(args.charSetEncoding).to.equal('UTF-8');
      expect(args.processName).to.be.a('string').and.not.equal('');
      expect(args.telemetryEnabled).to.equal(false);
      expect(args.telemetryBatchSize).to.equal(17);
      expect(args.telemetryFlushIntervalMs).to.equal(1_000);
      expect(args.telemetryMaxRetries).to.equal(2);
      expect(args.telemetryRetryDelayMs).to.equal(50);
      expect(args.telemetryCloseFlushTimeoutMs).to.equal(2_500);
      expect(args.telemetryCircuitBreakerEnabled).to.equal(undefined);
      expect(args.telemetryCircuitBreakerThreshold).to.equal(3);
      expect(args.telemetryCircuitBreakerTimeoutMs).to.equal(60_000);
    } finally {
      if (savedEnv === undefined) {
        delete process.env.DATABRICKS_TELEMETRY_DISABLED;
      } else {
        process.env.DATABRICKS_TELEMETRY_DISABLED = savedEnv;
      }
    }
  });

  it('openSession() forwards env-disabled kernel telemetry even when config enables telemetry', async () => {
    const savedEnv = process.env.DATABRICKS_TELEMETRY_DISABLED;
    process.env.DATABRICKS_TELEMETRY_DISABLED = 'true';

    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({
      context: makeContext(undefined, { telemetryEnabled: true }),
      nativeBinding: binding,
    });

    try {
      await backend.connect({
        host: 'workspace.example',
        path: '/sql/1.0/warehouses/xyz',
        token: 'dapi-token',
      } as ConnectionOptions);
      await backend.openSession({});

      const args = binding.openSessionStub.firstCall.args[0] as { telemetryEnabled?: boolean };
      expect(args.telemetryEnabled).to.equal(false);
    } finally {
      if (savedEnv === undefined) {
        delete process.env.DATABRICKS_TELEMETRY_DISABLED;
      } else {
        process.env.DATABRICKS_TELEMETRY_DISABLED = savedEnv;
      }
    }
  });

  it('openSession() omits telemetryEnabled when the caller did not explicitly configure telemetry', async () => {
    const savedEnv = process.env.DATABRICKS_TELEMETRY_DISABLED;
    delete process.env.DATABRICKS_TELEMETRY_DISABLED;

    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({
      context: makeContext(undefined, { telemetryEnabled: true }),
      nativeBinding: binding,
    });

    try {
      await backend.connect({
        host: 'workspace.example',
        path: '/sql/1.0/warehouses/xyz',
        token: 'dapi-token',
      } as ConnectionOptions);
      await backend.openSession({});

      const args = binding.openSessionStub.firstCall.args[0] as {
        telemetryEnabled?: boolean;
        telemetryCircuitBreakerEnabled?: boolean;
      };
      expect(args.telemetryEnabled).to.equal(undefined);
      expect(args.telemetryCircuitBreakerEnabled).to.equal(undefined);
    } finally {
      if (savedEnv === undefined) {
        delete process.env.DATABRICKS_TELEMETRY_DISABLED;
      } else {
        process.env.DATABRICKS_TELEMETRY_DISABLED = savedEnv;
      }
    }
  });

  it('openSession() warns and omits out-of-range telemetry knobs, falling back to kernel defaults', async () => {
    const savedEnv = process.env.DATABRICKS_TELEMETRY_DISABLED;
    delete process.env.DATABRICKS_TELEMETRY_DISABLED;

    const warnings: Array<{ level: LogLevel; message: string }> = [];
    const logger: IDBSQLLogger = {
      log(level: LogLevel, message: string): void {
        warnings.push({ level, message });
      },
    };

    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({
      context: makeContext(logger, {
        // `0` is out of range for the `> 0` guard; negative is out of range for the `>= 0` guard.
        telemetryBatchSize: 0,
        telemetryCircuitBreakerThreshold: -1,
        telemetryMaxRetries: -5,
      }),
      nativeBinding: binding,
    });

    try {
      await backend.connect({
        host: 'workspace.example',
        path: '/sql/1.0/warehouses/xyz',
        token: 'dapi-token',
      } as ConnectionOptions);
      await backend.openSession({});

      const args = binding.openSessionStub.firstCall.args[0] as Record<string, unknown>;
      // Rejected knobs are omitted from the forwarded napi options so the kernel default applies.
      expect(args.telemetryBatchSize).to.equal(undefined);
      expect(args.telemetryCircuitBreakerThreshold).to.equal(undefined);
      expect(args.telemetryMaxRetries).to.equal(undefined);

      const warnFor = (name: string) =>
        warnings.find((w) => w.level === LogLevel.warn && w.message.includes(`'${name}'`));
      expect(warnFor('telemetryBatchSize'), 'expected a warn for telemetryBatchSize').to.not.equal(undefined);
      expect(warnFor('telemetryBatchSize')!.message).to.contain('greater than zero');
      expect(
        warnFor('telemetryCircuitBreakerThreshold'),
        'expected a warn for telemetryCircuitBreakerThreshold',
      ).to.not.equal(undefined);
      expect(warnFor('telemetryMaxRetries'), 'expected a warn for telemetryMaxRetries').to.not.equal(undefined);
      expect(warnFor('telemetryMaxRetries')!.message).to.contain('zero or greater');
    } finally {
      if (savedEnv === undefined) {
        delete process.env.DATABRICKS_TELEMETRY_DISABLED;
      } else {
        process.env.DATABRICKS_TELEMETRY_DISABLED = savedEnv;
      }
    }
  });

  [undefined, true, false].forEach((useCloudFetch) => {
    it(`openSession() honors useCloudFetch=${useCloudFetch}`, async () => {
      const binding = makeBinding(new FakeNativeConnection());
      const backend = new KernelBackend({ context: makeContext(undefined, { useCloudFetch }), nativeBinding: binding });
      await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);
      const configuration = { TIMEZONE: 'UTC' };
      await backend.openSession({ configuration });
      const conf = (binding.openSessionStub.firstCall.args[0] as { sessionConf?: Record<string, string> }).sessionConf;
      expect(conf?.cloudfetch_enabled).to.equal(useCloudFetch === false ? 'false' : undefined);
      expect(conf?.cloudfetch_max_chunks_in_memory).to.equal('16');
      expect(conf?.can_cloud_download).to.equal(undefined);
      expect(conf?.TIMEZONE).to.equal('UTC');
      expect(configuration).to.deep.equal({ TIMEZONE: 'UTC' });
    });
  });

  for (const [window, override] of [
    [1, undefined],
    [4, undefined],
    [10, undefined],
    [1000, undefined],
    [4, 'cloudfetch_max_chunks_in_memory'],
    [4, 'CLOUDFETCH_MAX_CHUNKS_IN_MEMORY'],
  ] as const) {
    it(`openSession() maps download window ${window}, override=${override}`, async () => {
      const binding = makeBinding(new FakeNativeConnection());
      const context = makeContext(undefined, { cloudFetchConcurrentDownloads: window });
      const backend = new KernelBackend({ context, nativeBinding: binding });
      await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);
      const configuration = override ? { [override]: '2' } : {};
      await backend.openSession({ configuration });
      const options = binding.openSessionStub.firstCall.args[0] as { sessionConf: Record<string, string> };
      expect(options.sessionConf).to.deep.equal(
        override
          ? { [override]: '2' }
          : {
              cloudfetch_max_chunks_in_memory: String(window),
            },
      );
      expect(configuration).to.deep.equal(override ? { [override]: '2' } : {});
    });
  }

  for (const window of [0, -1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1, null as unknown as number]) {
    it(`openSession() rejects invalid download window ${window}`, async () => {
      const binding = makeBinding(new FakeNativeConnection());
      const backend = new KernelBackend({
        context: makeContext(undefined, { cloudFetchConcurrentDownloads: window }),
        nativeBinding: binding,
      });
      await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);
      try {
        await backend.openSession({});
        expect.fail('invalid window accepted');
      } catch (error) {
        expect(error).to.be.instanceOf(HiveDriverError);
        expect((error as Error).message).to.include('positive safe integer');
      }
      expect(binding.openSessionStub.called).to.equal(false);
    });
  }

  it('snapshots the download window separately for each opened session', async () => {
    const binding = makeBinding(new FakeNativeConnection());
    const context = makeContext(undefined, { cloudFetchConcurrentDownloads: 1 });
    const backend = new KernelBackend({ context, nativeBinding: binding });
    await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);
    await backend.openSession({});
    context.getConfig().cloudFetchConcurrentDownloads = 4;
    await backend.openSession({});
    expect(binding.openSessionStub.firstCall.args[0]).to.have.nested.property(
      'sessionConf.cloudfetch_max_chunks_in_memory',
      '1',
    );
    expect(binding.openSessionStub.secondCall.args[0]).to.have.nested.property(
      'sessionConf.cloudfetch_max_chunks_in_memory',
      '4',
    );
  });

  ['can_cloud_download', 'CLOUDFETCH_ENABLED', 'cloudfetch_enabled'].forEach((key) => {
    it(`openSession() forwards the client disable with ${key}`, async () => {
      const binding = makeBinding(new FakeNativeConnection());
      const backend = new KernelBackend({
        context: makeContext(undefined, { useCloudFetch: false }),
        nativeBinding: binding,
      });
      await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);
      const configuration = { [key]: 'true', TIMEZONE: 'UTC' };
      await backend.openSession({ configuration });
      const conf = (binding.openSessionStub.firstCall.args[0] as { sessionConf?: Record<string, string> }).sessionConf;
      expect(conf).to.deep.equal({
        [key]: 'true',
        TIMEZONE: 'UTC',
        cloudfetch_enabled: 'false',
        cloudfetch_max_chunks_in_memory: '16',
      });
      expect(configuration).to.deep.equal({ [key]: 'true', TIMEZONE: 'UTC' });
    });
  });

  it('openSession() serializes session-level queryTags into sessionConf.QUERY_TAGS', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });
    await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);

    await backend.openSession({ queryTags: { team: 'eng', env: 'prod' } });

    // Session-level tags land in the reserved QUERY_TAGS session conf (the
    // kernel allowlists it → SEA CreateSession session_confs), mirroring Thrift.
    const conf = (binding.openSessionStub.firstCall.args[0] as { sessionConf?: Record<string, string> }).sessionConf;
    expect(conf?.QUERY_TAGS).to.be.a('string');
    expect(conf?.QUERY_TAGS).to.contain('team:eng').and.to.contain('env:prod');
  });

  it('openSession() queryTags takes precedence over an explicit configuration.QUERY_TAGS', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });
    await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);

    await backend.openSession({
      configuration: { QUERY_TAGS: 'manual-raw-value' },
      queryTags: { team: 'eng' },
    });

    const conf = (binding.openSessionStub.firstCall.args[0] as { sessionConf?: Record<string, string> }).sessionConf;
    expect(conf?.QUERY_TAGS).to.contain('team:eng').and.to.not.equal('manual-raw-value');
  });

  it('openSession() returns a KernelSessionBackend wrapping the napi Connection', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });

    await backend.connect({
      host: 'h',
      path: '/p',
      token: 't',
    } as ConnectionOptions);

    const sessionBackend = await backend.openSession({});
    expect(sessionBackend).to.be.instanceOf(KernelSessionBackend);
    expect(sessionBackend.id).to.be.a('string').and.have.length.greaterThan(0);
  });

  it('openSession() forwards initialCatalog / initialSchema / configuration to the napi openSession call (not per-statement)', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });

    await backend.connect({
      host: 'h',
      path: '/p',
      token: 't',
    } as ConnectionOptions);

    const session = await backend.openSession({
      initialCatalog: 'main',
      initialSchema: 'default',
      configuration: { 'spark.sql.execution.arrow.enabled': 'true' },
    });

    // The defaults reach the kernel via `Session::builder().defaults()` +
    // `.session_conf()`, applied on `CreateSession`. Assert they were
    // folded into the napi `openSession` arg.
    expect(binding.openSessionStub.calledOnce).to.equal(true);
    expect(binding.openSessionStub.firstCall.args[0]).to.deep.include({
      authMode: 'Pat',
      token: 't',
      catalog: 'main',
      schema: 'default',
      sessionConf: { 'spark.sql.execution.arrow.enabled': 'true', cloudfetch_max_chunks_in_memory: '16' },
    });

    // And the SQL still threads through executeStatement (now with no
    // per-statement options).
    await session.executeStatement('SELECT 1', {});
    expect(connection.lastSql).to.equal('SELECT 1');
  });

  it('close() clears connection state without throwing', async () => {
    const connection = new FakeNativeConnection();
    const binding = makeBinding(connection);
    const backend = new KernelBackend({ context: makeContext(), nativeBinding: binding });
    await backend.connect({ host: 'h', path: '/p', token: 't' } as ConnectionOptions);
    await backend.close();

    let thrown: unknown;
    try {
      await backend.openSession({});
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
  });
});

describe('KernelSessionBackend', () => {
  function makeSession(connection: KernelConnection) {
    return new KernelSessionBackend({ connection, context: makeContext() });
  }

  it('executeStatement passes sql through verbatim', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT * FROM foo', {});
    expect(connection.lastSql).to.equal('SELECT * FROM foo');
  });

  it('executeStatement returns a KernelOperationBackend with an id', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    const op = await session.executeStatement('SELECT 1', {});
    expect(op).to.be.instanceOf(KernelOperationBackend);
    expect(op.id).to.be.a('string').and.have.length.greaterThan(0);
  });

  it('executeStatement (sync default) routes a still-running query through the AsyncStatement arm', async () => {
    // The directResults Running arm — a query that did NOT finish within the
    // server inline wait comes back as an AsyncStatement (poll/cancel handle).
    // This is the branch the whole PR exists to add (Node mid-run cancel).
    const connection = new FakeNativeConnection();
    connection.directReturnsRunning = true;
    const session = makeSession(connection);
    const op = await session.executeStatement('SELECT slow', {});
    expect(op).to.be.instanceOf(KernelOperationBackend);
    // The Running arm was taken: an AsyncStatement was constructed + wired
    // (not the terminal `statement` arm).
    expect(connection.lastAsyncStatement, 'AsyncStatement (Running) arm should be taken').to.not.equal(undefined);
    // Driving the op polls the async handle's status() — the polling arm.
    await op.waitUntilReady();
    expect(connection.lastAsyncStatement!.statusCalls, 'async handle polled via status()').to.be.greaterThan(0);
  });

  it('executeStatement (sync default) AsyncStatement arm: op.cancel() reaches the running statement', async () => {
    // The point of directResults on single-threaded Node: the returned op holds
    // a handle to the still-running statement, so op.cancel() can abort it.
    const connection = new FakeNativeConnection();
    connection.directReturnsRunning = true;
    const session = makeSession(connection);
    const op = await session.executeStatement('SELECT slow', {});
    await op.cancel();
    expect(connection.lastAsyncStatement!.cancelled, 'cancel reaches the running statement').to.equal(true);
  });

  it('executeStatement (sync default) routes a fast query through the terminal Statement arm', async () => {
    // Contrast: a query that finished within the inline wait comes back as a
    // terminal Statement (result inline) — no AsyncStatement is created.
    const connection = new FakeNativeConnection(); // directReturnsRunning = false (default)
    const session = makeSession(connection);
    const op = await session.executeStatement('SELECT 1', {});
    expect(connection.lastAsyncStatement, 'no AsyncStatement arm for a terminal query').to.equal(undefined);
    await op.cancel();
    expect(connection.statementToReturn.cancelled, 'cancel reaches the terminal statement').to.equal(true);
  });

  it('executeStatement forwards ordinalParameters through napi rawParams', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT ?', { ordinalParameters: [42, 'hi'] });
    const options = connection.lastOptions as { rawParams?: Array<{ sqlType: string; value?: string }> };
    expect(options, 'options should be passed').to.not.equal(undefined);
    expect(options.rawParams).to.have.length(2);
    expect(options.rawParams?.[0]).to.deep.equal({ sqlType: 'INTEGER', value: '42' });
    expect(options.rawParams?.[1]).to.deep.equal({ sqlType: 'STRING', value: 'hi' });
  });

  it('executeStatement forwards namedParameters through napi rawParams (:name carried)', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT :x', { namedParameters: { x: 7 } });
    const options = connection.lastOptions as {
      rawParams?: Array<{ name?: string; sqlType: string; value?: string }>;
    };
    expect(options.rawParams).to.have.length(1);
    expect(options.rawParams?.[0]).to.deep.equal({ name: 'x', sqlType: 'INTEGER', value: '7' });
  });

  it('executeStatement (runAsync: true) forwards named NULL and empty string through napi rawParams', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT :null_value, :empty_value', {
      namedParameters: { null_value: null, empty_value: '' },
      runAsync: true,
    });
    const options = connection.lastOptions as {
      rawParams?: Array<{ name?: string; sqlType: string; value?: string }>;
    };
    expect(connection.lastAsyncStatement, 'runAsync should use submitStatement').to.not.equal(undefined);
    expect(options.rawParams).to.deep.equal([
      { name: 'null_value', sqlType: 'VOID' },
      { name: 'empty_value', sqlType: 'STRING', value: '' },
    ]);
  });

  it('executeStatement preserves a qualified INTERVAL type in napi rawParams', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT ?', {
      ordinalParameters: [new DBSQLParameter({ type: DBSQLParameterType.INTERVALMONTH, value: '2-6' })],
    });
    const options = connection.lastOptions as { rawParams?: Array<{ sqlType: string; value?: string }> };
    expect(options.rawParams).to.deep.equal([{ sqlType: 'INTERVAL MONTH', value: '2-6' }]);
  });

  for (const runAsync of [false, true]) {
    for (const [client, statement, expected] of [
      [true, undefined, true],
      [false, undefined, false],
      [true, false, false],
      [false, true, true],
    ] as const) {
      it(`forwards LZ4 compression with client=${client}, statement=${statement}, runAsync=${runAsync}`, async () => {
        const connection = new FakeNativeConnection();
        const context = makeContext();
        context.getConfig().useLZ4Compression = client;
        const session = new KernelSessionBackend({ connection, context });
        await session.executeStatement('SELECT 1', { runAsync, useLZ4Compression: statement });
        expect(connection.lastOptions).to.deep.equal({ lz4Compression: expected });
        expect(connection.lastAsyncStatement !== undefined).to.equal(runAsync);
      });
    }
  }

  it('executeStatement rejects mixing ordinal and named parameters with the same ParameterError as Thrift', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    let thrown: unknown;
    try {
      await session.executeStatement('SELECT ?, :x', { ordinalParameters: [1], namedParameters: { x: 2 } });
    } catch (err) {
      thrown = err;
    }
    // Cross-backend parity: ThriftSessionBackend throws ParameterError with this
    // exact message, so a caller catching ParameterError behaves identically.
    expect(thrown).to.be.instanceOf(ParameterError);
    expect((thrown as Error).message).to.equal('Driver does not support both ordinal and named parameters.');
  });

  it('executeStatement (sync default) does NOT forward queryTimeout — no-op on kernel', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT 1', { queryTimeout: 30 });
    // queryTimeout is a no-op on kernel (SQL Warehouses use STATEMENT_TIMEOUT). It
    // must NOT be mapped to the kernel's `wait_timeout` (the inline-hold window),
    // so the napi options carry no timeout override.
    expect((connection.lastOptions as { queryTimeoutSecs?: number } | undefined)?.queryTimeoutSecs).to.equal(undefined);
  });

  it('executeStatement (runAsync: true) does NOT forward queryTimeout — no-op on kernel', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT 1', { queryTimeout: 30, runAsync: true });
    expect((connection.lastOptions as { queryTimeoutSecs?: number } | undefined)?.queryTimeoutSecs).to.equal(undefined);
  });

  it('executeStatement forwards stagingAllowedLocalPath as volumeAllowedPaths', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    const volumeAllowedPaths = () => (connection.lastOptions as { volumeAllowedPaths?: string[] }).volumeAllowedPaths;
    await session.executeStatement('GET', { stagingAllowedLocalPath: '/tmp' });
    expect(volumeAllowedPaths()).to.deep.equal(['/tmp']);
    await session.executeStatement('GET', {});
    expect(volumeAllowedPaths()).to.equal(undefined);
  });

  it('executeStatement forwards rowLimit', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT 1', { rowLimit: 100 });
    expect((connection.lastOptions as { rowLimit?: number }).rowLimit).to.equal(100);
  });

  it('executeStatement serialises queryTags into statementConf.query_tags', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT 1', { queryTags: { team: 'x', env: 'prod' } });
    const conf = (connection.lastOptions as { statementConf?: Record<string, string> }).statementConf;
    expect(conf).to.have.property('query_tags');
    expect(conf?.query_tags).to.contain('team:x').and.to.contain('env:prod');
  });

  it('executeStatement merges explicit statementConf with serialised queryTags', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT 1', {
      statementConf: { 'spark.sql.ansi.enabled': 'true' },
      queryTags: { team: 'x' },
    });
    const conf = (connection.lastOptions as { statementConf?: Record<string, string> }).statementConf;
    expect(conf?.['spark.sql.ansi.enabled']).to.equal('true');
    expect(conf?.query_tags).to.contain('team:x');
  });

  it('queryTags wins over a query_tags key in statementConf (precedence on collision)', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.executeStatement('SELECT 1', {
      statementConf: { query_tags: 'manual-raw-value' },
      queryTags: { team: 'x' },
    });
    const conf = (connection.lastOptions as { statementConf?: Record<string, string> }).statementConf;
    // The structured `queryTags` option overwrites a raw `query_tags` conf key —
    // a single, predictable wire value rather than two competing ones.
    expect(conf?.query_tags).to.contain('team:x').and.to.not.equal('manual-raw-value');
  });

  it('maps a submit-time kernel error via logAndMapError on both paths', async () => {
    const envelope = `__databricks_error__:${JSON.stringify({ code: 'SqlError', message: 'SUBMIT_BOOM' })}`;
    for (const opts of [{}, { runAsync: true }]) {
      const connection = new FakeNativeConnection();
      connection.throwOnExecute = new Error(envelope); // fails executeStatementDirect / submitStatement
      const session = makeSession(connection);
      let thrown: unknown;
      try {
        // eslint-disable-next-line no-await-in-loop
        await session.executeStatement('SELECT 1', opts);
      } catch (err) {
        thrown = err;
      }
      expect(thrown, `path ${JSON.stringify(opts)}`).to.be.instanceOf(HiveDriverError);
      expect((thrown as Error).message).to.match(/SUBMIT_BOOM/);
    }
  });

  // Unsupported-on-kernel per-statement HINTS are NO-OPs (not errors) so Thrift-
  // targeted call sites are drop-in on the kernel path. They are kernel-governed
  // hints (useCloudFetch); ignoring them can't change results. (Parameter binding
  // is NOT here — a dropped param would change results, so it still throws;
  // asserted above.)
  for (const { name, options } of [{ name: 'useCloudFetch', options: { useCloudFetch: true } }] as const) {
    it(`executeStatement ignores unsupported ${name} (no-op, does not throw)`, async () => {
      const connection = new FakeNativeConnection();
      const session = makeSession(connection);
      // Must resolve to an operation backend — the option is silently ignored.
      const op = await session.executeStatement('SELECT 1', options);
      expect(op, `${name} should be a no-op`).to.exist;
    });
  }

  // Metadata calls forward to the kernel's metadata surface and wrap the
  // returned napi `Statement` as a `KernelOperationBackend`. Each case asserts
  // the request → napi-argument mapping (the only logic the driver owns).
  it('metadata calls forward to the napi binding with mapped arguments', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);

    const op = await session.getCatalogs({});
    expect(op).to.be.instanceOf(KernelOperationBackend);

    await session.getSchemas({ catalogName: 'main', schemaName: 'def%' });
    await session.getTables({ catalogName: 'main', schemaName: 'def', tableName: 't%', tableTypes: ['TABLE', 'VIEW'] });
    await session.getColumns({ catalogName: 'main', schemaName: 'def', tableName: 't', columnName: 'c%' });
    await session.getFunctions({ catalogName: 'main', schemaName: 'def', functionName: 'f%' });
    await session.getTableTypes({});
    await session.getTypeInfo({});
    await session.getPrimaryKeys({ catalogName: 'main', schemaName: 'def', tableName: 't' });
    await session.getCrossReference({
      parentCatalogName: 'pc',
      parentSchemaName: 'ps',
      parentTableName: 'pt',
      foreignCatalogName: 'fc',
      foreignSchemaName: 'fs',
      foreignTableName: 'ft',
    });

    expect(connection.metadataCalls).to.deep.equal([
      ['listCatalogs'],
      ['listSchemas', 'main', 'def%'],
      ['listTables', 'main', 'def', 't%', ['TABLE', 'VIEW']],
      ['listColumns', 'main', 'def', 't', 'c%'],
      ['listFunctions', 'main', 'def', 'f%'],
      ['listTableTypes'],
      ['listTypeInfo'],
      ['getPrimaryKeys', 'main', 'def', 't'],
      ['getCrossReference', 'pc', 'ps', 'pt', 'fc', 'fs', 'ft'],
    ]);
  });

  for (const enabled of [undefined, false, true]) {
    for (const [catalogName, escaped] of [
      [undefined, undefined],
      ['', ''],
      ['main', 'main'],
      ['comparator_tests', 'comparator\\_tests'],
      ['a\\_b_c', 'a\\_b\\_c'],
      [String.raw`my\\_cat`, String.raw`my\\_cat`],
      ['a_b%c', 'a\\_b%c'],
      ['%', '%'],
    ]) {
      it(`handles catalog ${JSON.stringify(catalogName)} with escapeMetadataCatalogName=${enabled}`, async () => {
        const connection = new FakeNativeConnection();
        const session = new KernelSessionBackend({
          connection,
          context: makeContext(undefined, { escapeMetadataCatalogName: enabled }),
        });
        const request = Object.freeze({
          catalogName,
          schemaName: 'schema_%',
          tableName: 'table_%',
          columnName: 'column_%',
          functionName: 'function_%',
        });
        await session.getSchemas(request);
        await session.getTables(request);
        await session.getColumns(request);
        await session.getFunctions(request);
        await session.getPrimaryKeys(request);
        await session.getCrossReference({
          parentCatalogName: 'parent_catalog',
          parentSchemaName: 's',
          parentTableName: 't',
          foreignCatalogName: 'foreign_catalog',
          foreignSchemaName: 's',
          foreignTableName: 'f',
        });

        expect(connection.metadataCalls).to.deep.equal([
          ['listSchemas', catalogName, 'schema_%'],
          ['listTables', enabled ? escaped : catalogName, 'schema_%', 'table_%', undefined],
          ['listColumns', catalogName, 'schema_%', 'table_%', 'column_%'],
          ['listFunctions', catalogName, 'schema_%', 'function_%'],
          ['getPrimaryKeys', catalogName, 'schema_%', 'table_%'],
          ['getCrossReference', 'parent_catalog', 's', 't', 'foreign_catalog', 's', 'f'],
        ]);
        await session.close();
      });
    }
  }

  it('getPrimaryKeys forwards null, omitted, and empty namespace names unchanged', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    const expected: unknown[][] = [];
    for (const catalogName of [undefined, null, '', 'main']) {
      for (const schemaName of [undefined, null, '', 'def']) {
        // eslint-disable-next-line no-await-in-loop
        const operation = await session.getPrimaryKeys({
          catalogName,
          schemaName,
          tableName: 't',
        } as PrimaryKeysRequest);
        expect(operation).to.be.instanceOf(KernelOperationBackend);
        expected.push(['getPrimaryKeys', catalogName, schemaName, 't']);
      }
    }
    expect(connection.metadataCalls).to.deep.equal(expected);
  });

  for (const tableName of [undefined, null]) {
    it(`getPrimaryKeys rejects a ${tableName} tableName before calling the kernel`, async () => {
      const connection = new FakeNativeConnection();
      const session = makeSession(connection);
      let thrown: unknown;
      try {
        await session.getPrimaryKeys({
          catalogName: 'main',
          schemaName: 'def',
          tableName,
        } as unknown as PrimaryKeysRequest);
      } catch (err) {
        thrown = err;
      }
      expect(thrown).to.be.instanceOf(ParameterError);
      expect((thrown as Error).message).to.equal('Invalid argument: tableName may not be null');
      expect((thrown as { sqlState?: string }).sqlState).to.equal('42000');
      expect(connection.metadataCalls).to.deep.equal([]);
    });
  }

  it('getCrossReference forwards an omitted table to the kernel unchanged', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.getCrossReference({ foreignCatalogName: 'fc', foreignSchemaName: 'fs' } as CrossReferenceRequest);
    expect(connection.metadataCalls).to.deep.equal([
      ['getCrossReference', undefined, undefined, undefined, 'fc', 'fs', undefined],
    ]);
  });

  it('getInfo synthesizes the three server-answered info types and rejects the rest', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    // CLI_DBMS_NAME (17) → "Spark SQL".
    const info = await session.getInfo(17);
    expect(info.getValue()).to.equal('Spark SQL');
    // An unsupported info type (e.g. CLI_MAX_DRIVER_CONNECTIONS) is rejected,
    // mirroring the Thrift server's reject-unsupported behaviour.
    let thrown: unknown;
    try {
      await session.getInfo(0);
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
  });

  it('close() forwards to the native connection', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    const status = await session.close();
    expect(connection.closed).to.equal(true);
    expect(status.isSuccess).to.equal(true);
  });

  it('close() is idempotent', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.close();
    // Second call should not re-invoke connection.close
    connection.closed = false;
    const status = await session.close();
    expect(connection.closed).to.equal(false);
    expect(status.isSuccess).to.equal(true);
  });

  it('executeStatement fails after close()', async () => {
    const connection = new FakeNativeConnection();
    const session = makeSession(connection);
    await session.close();
    let thrown: unknown;
    try {
      await session.executeStatement('SELECT 1', {});
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
  });
});

describe('KernelOperationBackend', () => {
  function makeOperation(statement: KernelStatement = new FakeNativeStatement()) {
    return new KernelOperationBackend({ statement, context: makeContext() });
  }

  it('id is a stable string', () => {
    const op = makeOperation();
    expect(op.id).to.equal(op.id);
    expect(op.id).to.be.a('string').and.have.length.greaterThan(0);
  });

  it('hasResultSet is true for M0', () => {
    const op = makeOperation();
    expect(op.hasResultSet()).to.equal(true);
  });

  it('cancel() forwards to napi Statement', async () => {
    const stmt = new FakeNativeStatement();
    const op = makeOperation(stmt);
    await op.cancel();
    expect(stmt.cancelled).to.equal(true);
  });

  it('cancel() is idempotent', async () => {
    const stmt = new FakeNativeStatement();
    const op = makeOperation(stmt);
    await op.cancel();
    stmt.cancelled = false;
    await op.cancel();
    expect(stmt.cancelled).to.equal(false);
  });

  it('close() forwards to napi Statement', async () => {
    const stmt = new FakeNativeStatement();
    const op = makeOperation(stmt);
    await op.close();
    expect(stmt.closed).to.equal(true);
  });

  it('waitUntilReady() is a no-op (kernel internalises polling)', async () => {
    const op = makeOperation();
    await op.waitUntilReady();
  });

  // Note: after kernel-integration merge, fetchChunk is no longer a stub —
  // the kernel-results KernelResultsProvider + ArrowResultConverter pipeline
  // implements the real fetch path. Full coverage lives in
  // tests/unit/kernel/KernelOperationBackend.test.ts and the parity-gate e2e
  // at tests/e2e/kernel/results-e2e.test.ts.
});

describe('KernelOperationBackend — async (submitStatement) path', () => {
  const makeAsyncOp = (asyncStatement: FakeAsyncStatement) =>
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    new KernelOperationBackend({ asyncStatement: asyncStatement as any, context: makeContext() });

  it('rejects when neither asyncStatement nor statement is provided', () => {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    expect(() => new KernelOperationBackend({ context: makeContext() } as any)).to.throw(
      HiveDriverError,
      /exactly one/,
    );
  });

  it('rejects when BOTH asyncStatement and statement are provided', () => {
    expect(
      () =>
        new KernelOperationBackend({
          // eslint-disable-next-line @typescript-eslint/no-explicit-any
          asyncStatement: new FakeAsyncStatement() as any,
          statement: new FakeNativeStatement(),
          context: makeContext(),
        }),
    ).to.throw(HiveDriverError, /exactly one/);
  });

  it('id defaults to the async statement id', () => {
    const op = makeAsyncOp(new FakeAsyncStatement());
    expect(op.id).to.equal('01ef-fake-async-id');
  });

  it('status() reports the real kernel state', async () => {
    const running = makeAsyncOp(new FakeAsyncStatement('Running'));
    expect((await running.status(false)).state).to.equal(OperationState.Running);
    const ok = makeAsyncOp(new FakeAsyncStatement('Succeeded'));
    expect((await ok.status(false)).state).to.equal(OperationState.Succeeded);
  });

  it('surfaces rich-status fields (numModifiedRows etc.) through op.status() once Succeeded', async () => {
    // The kernel derives a DML's count off the terminal GetStatement poll and
    // exposes it on the AsyncStatement accessors; the backend surfaces it on
    // op.status() at the Succeeded state — parity with the sync path.
    const stmt = new FakeAsyncStatement('Succeeded');
    stmt.rich = {
      numModifiedRows: 7,
      displayMessage: 'UPDATE 0 7',
      diagnosticInfo: 'ok',
      errorDetailsJson: null,
    };
    const op = makeAsyncOp(stmt);
    const status = await op.status(false);
    expect(status.state).to.equal(OperationState.Succeeded);
    expect(status.numModifiedRows).to.equal(7);
    expect(status.displayMessage).to.equal('UPDATE 0 7');
    expect(status.diagnosticInfo).to.equal('ok');
    expect(status.errorDetailsJson).to.equal(null);
  });

  it('does not read rich-status fields before the async statement is terminal', async () => {
    // A Running async statement must not surface (or fabricate) a count.
    const stmt = new FakeAsyncStatement('Running');
    stmt.rich = { numModifiedRows: 99, displayMessage: null, diagnosticInfo: null, errorDetailsJson: null };
    const op = makeAsyncOp(stmt);
    const status = await op.status(false);
    expect(status.state).to.equal(OperationState.Running);
    expect(status.numModifiedRows).to.equal(undefined);
  });

  it('waitUntilReady() polls status() until terminal, firing the progress callback each tick', async () => {
    const stmt = new FakeAsyncStatement(['Pending', 'Running', 'Succeeded']);
    const op = makeAsyncOp(stmt);
    const states: OperationState[] = [];
    await op.waitUntilReady({ callback: (s) => states.push(s.state) });
    expect(stmt.statusCalls).to.equal(3);
    expect(states).to.deep.equal([OperationState.Pending, OperationState.Running, OperationState.Succeeded]);
  });

  it('isFinished() is true after a progress callback throws on the Succeeded tick', async () => {
    const stmt = new FakeAsyncStatement(['Running', 'Succeeded']);
    const op = makeAsyncOp(stmt);
    let thrown: unknown;
    try {
      await op.waitUntilReady({
        callback: (s) => {
          if (s.state === OperationState.Succeeded) {
            throw new Error('callback failure');
          }
        },
      });
    } catch (err) {
      thrown = err;
    }
    expect((thrown as Error)?.message).to.equal('callback failure');
    expect(op.isFinished()).to.equal(true);
  });

  it('progress callback carries rich-status fields on the terminal Succeeded tick (parity with the sync path)', async () => {
    // Regression guard: the async poll loop must merge the rich-status fields
    // into the callback on the Succeeded tick, matching waitUntilReadyCancellable.
    // Previously the async path fired only { state, hasResultSet } even when
    // Succeeded, so a DML's numModifiedRows never reached a progress callback.
    const stmt = new FakeAsyncStatement(['Running', 'Succeeded']);
    stmt.rich = { numModifiedRows: 13, displayMessage: 'UPDATE 0 13', diagnosticInfo: null, errorDetailsJson: null };
    const op = makeAsyncOp(stmt);
    const ticks: Array<{ state: OperationState; numModifiedRows?: number | null; displayMessage?: string | null }> = [];
    await op.waitUntilReady({ callback: (s) => ticks.push(s) });

    const succeeded = ticks.find((t) => t.state === OperationState.Succeeded);
    expect(succeeded, 'a Succeeded tick fired').to.not.equal(undefined);
    expect(succeeded?.numModifiedRows).to.equal(13);
    expect(succeeded?.displayMessage).to.equal('UPDATE 0 13');
    // Non-terminal ticks must NOT carry rich fields (only populated when terminal).
    const running = ticks.find((t) => t.state === OperationState.Running);
    expect(running?.numModifiedRows).to.equal(undefined);
  });

  it('waitUntilReady() surfaces the kernel error envelope on a Failed statement', async () => {
    const stmt = new FakeAsyncStatement('Failed');
    // The kernel rejects awaitResult() with a sentinel-framed structured error;
    // decodeNapiKernelError turns it into a typed HiveDriverError.
    stmt.awaitResultError = new Error(
      `__databricks_error__:${JSON.stringify({ code: 'SqlError', message: 'TABLE_OR_VIEW_NOT_FOUND' })}`,
    );
    const op = makeAsyncOp(stmt);
    let thrown: unknown;
    try {
      await op.waitUntilReady();
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
    expect((thrown as Error).message).to.match(/TABLE_OR_VIEW_NOT_FOUND/);
  });

  it('waitUntilReady() and status() decode a failed status poll instead of leaking the envelope', async () => {
    const envelope = `__databricks_error__:${JSON.stringify({
      code: 'Internal',
      httpStatus: 500,
      message: 'HTTP 500: Internal Server Error',
    })}`;
    for (const call of ['waitUntilReady', 'status'] as const) {
      const stmt = new FakeAsyncStatement('Running');
      stmt.statusError = new Error(envelope);
      const op = makeAsyncOp(stmt);
      let thrown: unknown;
      try {
        // eslint-disable-next-line no-await-in-loop
        await (call === 'waitUntilReady' ? op.waitUntilReady() : op.status(false));
      } catch (err) {
        thrown = err;
      }
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const err = thrown as any;
      expect(err, call).to.be.instanceOf(HiveDriverError);
      expect(err.message, call).to.equal('HTTP 500: Internal Server Error');
      expect(err.kernelMetadata?.httpStatus, call).to.equal(500);
      expect(err.cause?.message, call).to.equal('Internal: HTTP 500: Internal Server Error');
    }
  });

  // `hasMoreRows()` before the first fetch is what prefetches the first batch.
  it('hasMoreRows() decodes a failed batch fetch and closes the statement', async () => {
    const envelope = `__databricks_error__:${JSON.stringify({
      code: 'Internal',
      httpStatus: 500,
      message: 'HTTP 500: Internal Server Error',
    })}`;
    const ipcBytes = Buffer.from(tableToIPC(tableFromArrays({ x: Int32Array.from([1, 2]) }), 'stream'));
    const handle = new FakeNativeStatement();
    handle.schema = () => ({ ipcBytes });
    handle.fetchNextBatch = async () => {
      throw new Error(envelope);
    };
    const stmt = new FakeAsyncStatement('Succeeded', handle);
    const op = new DBSQLOperation({ backend: makeAsyncOp(stmt), context: makeContext() });
    let thrown: unknown;
    try {
      await op.hasMoreRows();
    } catch (err) {
      thrown = err;
    }
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const err = thrown as any;
    expect(err).to.be.instanceOf(HiveDriverError);
    expect(err.message).to.equal('HTTP 500: Internal Server Error');
    expect(err.kernelMetadata?.httpStatus).to.equal(500);
    expect(stmt.closed, 'the wedged statement is closed').to.equal(true);
  });

  it('fetches batches with fetchNextColumnarBatch() only when the result handle has it', async () => {
    for (const columnar of [false, true]) {
      const handle = new FakeBatchStatement([[1, 2], [3]], { columnar });
      const op = new DBSQLOperation({
        backend: makeAsyncOp(new FakeAsyncStatement('Succeeded', handle)),
        context: makeContext(),
      });
      // eslint-disable-next-line no-await-in-loop
      expect(await op.fetchAll(), `columnar=${columnar}`).to.deep.equal([{ x: 1 }, { x: 2 }, { x: 3 }]);
      // Two batches, then the end-of-stream fetch.
      expect(handle.fetches, `columnar=${columnar}`).to.deep.equal(
        columnar ? { ipc: 0, columnar: 3 } : { ipc: 3, columnar: 0 },
      );
    }
  });

  it('surfaces a failed columnar fetch from the same call, as the same error, as a failed IPC fetch', async () => {
    const envelope = `__databricks_error__:${JSON.stringify({
      code: 'Internal',
      httpStatus: 500,
      message: 'HTTP 500: Internal Server Error',
    })}`;
    // Records each facade call's result until the first one that throws.
    const trace = async (columnar: boolean, failAt: number) => {
      const handle = new FakeBatchStatement([[1, 2], [3, 4], [5]], { columnar, failAt, error: new Error(envelope) });
      const stmt = new FakeAsyncStatement('Succeeded', handle);
      const op = new DBSQLOperation({ backend: makeAsyncOp(stmt), context: makeContext() });
      const steps: unknown[] = [];
      const step = async (name: string, call: () => Promise<unknown>) => {
        try {
          steps.push([name, await call()]);
          return true;
        } catch (err) {
          steps.push([name, (err as Error).constructor.name, (err as Error).message]);
          return false;
        }
      };
      for (let i = 0; i < 4; i += 1) {
        // eslint-disable-next-line no-await-in-loop
        if (!(await step('hasMoreRows', () => op.hasMoreRows()))) break;
        // eslint-disable-next-line no-await-in-loop
        if (!(await step('fetchChunk', () => op.fetchChunk({ maxRows: 2 })))) break;
      }
      return { steps, closed: stmt.closed };
    };
    // Batch k = 4 is the end-of-stream fetch.
    for (const failAt of [1, 2, 3, 4]) {
      // eslint-disable-next-line no-await-in-loop
      const ipc = await trace(false, failAt);
      const failure = ipc.steps[ipc.steps.length - 1] as unknown[];
      expect(failure.slice(1), `IPC failAt=${failAt}`).to.deep.equal([
        'HiveDriverError',
        'HTTP 500: Internal Server Error',
      ]);
      // eslint-disable-next-line no-await-in-loop
      expect(await trace(true, failAt), `failAt=${failAt}`).to.deep.equal(ipc);
    }
  });

  describe('columnar fetch overlap with row building', () => {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const converterPrototype = ArrowResultConverter.prototype as any;

    afterEach(() => sinon.restore());

    it('fetches the next columnar batch before building the rows of the current one', async () => {
      const getRows = sinon.spy(converterPrototype, 'getRows');
      for (const columnar of [false, true]) {
        getRows.resetHistory();
        // How many batches' rows had been built when each fetch was issued.
        const rowsBuiltAtFetch: number[] = [];
        const handle = new FakeBatchStatement([[1, 2], [3]], {
          columnar,
          onFetch: () => rowsBuiltAtFetch.push(getRows.callCount),
        });
        const op = new DBSQLOperation({
          backend: makeAsyncOp(new FakeAsyncStatement('Succeeded', handle)),
          context: makeContext(),
        });
        // eslint-disable-next-line no-await-in-loop
        expect(await op.fetchAll(), `columnar=${columnar}`).to.deep.equal([{ x: 1 }, { x: 2 }, { x: 3 }]);
        // Two batches, then the end-of-stream fetch. The IPC path still fetches
        // only after building the rows.
        expect(rowsBuiltAtFetch, `columnar=${columnar}`).to.deep.equal(columnar ? [0, 0, 1] : [0, 1, 2]);
      }
    });

    it('surfaces a row-building error as the IPC path does, leaving no unhandled rejection', async () => {
      sinon.stub(converterPrototype, 'getRows').throws(new HiveDriverError('row conversion failed'));
      const unhandled: unknown[] = [];
      const onUnhandled = (reason: unknown) => unhandled.push(reason);
      process.on('unhandledRejection', onUnhandled);
      try {
        const trace = async (columnar: boolean) => {
          // The second fetch, issued while the first batch's rows are built on
          // the columnar path, fails too.
          const handle = new FakeBatchStatement([[1, 2], [3]], {
            columnar,
            failAt: 2,
            error: new Error('fetch failed'),
          });
          const stmt = new FakeAsyncStatement('Succeeded', handle);
          const op = new DBSQLOperation({ backend: makeAsyncOp(stmt), context: makeContext() });
          expect(await op.hasMoreRows()).to.equal(true);
          const error = await op.fetchChunk({ maxRows: 2 }).then(
            () => null,
            (err: Error) => [err.constructor.name, err.message],
          );
          return { error, closed: stmt.closed, fetches: handle.fetches };
        };
        expect(await trace(true)).to.deep.equal({
          ...(await trace(false)),
          fetches: { ipc: 0, columnar: 2 },
        });
        // Let Node report any rejection left unhandled.
        await new Promise(setImmediate);
        expect(unhandled).to.deep.equal([]);
      } finally {
        process.off('unhandledRejection', onUnhandled);
      }
    });
  });

  // A server-driven terminal state MUST throw OperationStateError (not a plain
  // HiveDriverError) so the DBSQLOperation facade — which only mirrors its
  // cancelled/closed flags when `err instanceof OperationStateError` — stays in
  // sync. Asserting the subclass + errorCode is what catches a regression to
  // the bare HiveDriverError (which would pass an `instanceOf HiveDriverError`
  // check since OperationStateError extends it).
  it('waitUntilReady() throws OperationStateError(Canceled) on a server-side Cancelled statement', async () => {
    const op = makeAsyncOp(new FakeAsyncStatement('Cancelled'));
    let thrown: unknown;
    try {
      await op.waitUntilReady();
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(OperationStateError);
    expect((thrown as OperationStateError).errorCode).to.equal(OperationStateErrorCode.Canceled);
  });

  it('best-effort close()s the kernel statement on a server-driven terminal error (no leak)', async () => {
    // P1.5: the poll loop must release the statement handle on terminal errors,
    // not just throw (otherwise the kernel-side statement leaks until session close).
    for (const state of ['Cancelled', 'Closed', 'Unknown']) {
      const stmt = new FakeAsyncStatement(state);
      const op = makeAsyncOp(stmt);
      // eslint-disable-next-line no-await-in-loop
      await op.waitUntilReady().catch(() => undefined);
      expect(stmt.closed, `closed after ${state}`).to.equal(true);
    }
  });

  it('waitUntilReady() throws OperationStateError(Closed) on a server-side Closed statement', async () => {
    const op = makeAsyncOp(new FakeAsyncStatement('Closed'));
    let thrown: unknown;
    try {
      await op.waitUntilReady();
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(OperationStateError);
    expect((thrown as OperationStateError).errorCode).to.equal(OperationStateErrorCode.Closed);
  });

  it('cancel() forwards to the async statement and short-circuits a subsequent poll', async () => {
    const stmt = new FakeAsyncStatement(['Running', 'Running', 'Succeeded']);
    const op = makeAsyncOp(stmt);
    await op.cancel();
    expect(stmt.cancelled).to.equal(true);
    // A JS-side cancel makes waitUntilReady fail fast without further polling.
    let thrown: unknown;
    try {
      await op.waitUntilReady();
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.an('error');
  });

  it('close() forwards to the async statement', async () => {
    const stmt = new FakeAsyncStatement();
    const op = makeAsyncOp(stmt);
    await op.close();
    expect(stmt.closed).to.equal(true);
  });
});

describe('KernelOperationBackend — sync (executeStatementCancellable) path', () => {
  const makeSyncOp = (cancellableExecution: FakeCancellableExecution) =>
    new KernelOperationBackend({
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      cancellableExecution: cancellableExecution as any,
      context: makeContext(),
    });

  it('rejects when more than one handle kind is provided', () => {
    expect(
      () =>
        new KernelOperationBackend({
          // eslint-disable-next-line @typescript-eslint/no-explicit-any
          cancellableExecution: new FakeCancellableExecution() as any,
          statement: new FakeNativeStatement(),
          context: makeContext(),
        }),
    ).to.throw(HiveDriverError, /exactly one/);
  });

  it('keeps op.id stable across the sync execute and logs the resolved server statement id', async () => {
    // op.id MUST stay stable (the facade keys telemetry start/complete on it —
    // a mid-flight flip to the server id would split the records and drop the
    // summary). The server statement_id is surfaced via a debug log instead.
    const logs: Array<{ level: LogLevel; message: string }> = [];
    const logger: IDBSQLLogger = { log: (level, message) => logs.push({ level, message }) };
    const op = new KernelOperationBackend({
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      cancellableExecution: new FakeCancellableExecution() as any,
      context: makeContext(logger),
    });
    const idBefore = op.id;
    expect(idBefore).to.be.a('string').and.have.length.greaterThan(0);
    await op.waitUntilReady();
    // Stable: driving result() to terminal does NOT mutate the id.
    expect(op.id).to.equal(idBefore);
    // But the now-known server statement_id is logged for correlation.
    expect(logs.some((l) => l.message.includes('01ef-fake-statement-id'))).to.equal(true);
  });

  it('surfaces the kernel SQL-error envelope when a sync result() rejects (Failed)', async () => {
    const exec = new FakeCancellableExecution();
    // The kernel rejects result() with a sentinel-framed structured error;
    // decodeNapiKernelError turns it into a typed HiveDriverError (sync path).
    exec.resultError = new Error(
      `__databricks_error__:${JSON.stringify({ code: 'SqlError', message: 'TABLE_OR_VIEW_NOT_FOUND' })}`,
    );
    const op = makeSyncOp(exec);
    let thrown: unknown;
    try {
      await op.waitUntilReady();
    } catch (err) {
      thrown = err;
    }
    expect(thrown).to.be.instanceOf(HiveDriverError);
    expect((thrown as Error).message).to.match(/TABLE_OR_VIEW_NOT_FOUND/);
  });

  it('status() reports Running before result() and Succeeded after', async () => {
    const exec = new FakeCancellableExecution();
    const op = makeSyncOp(exec);
    // Before waitUntilReady drives result(), the blocking execute is still in
    // flight from the JS side's perspective.
    expect((await op.status(false)).state).to.equal(OperationState.Running);
    await op.waitUntilReady();
    expect((await op.status(false)).state).to.equal(OperationState.Succeeded);
  });

  it('status() stays Running and does NOT block while a concurrent result() is still in flight', async () => {
    // Regression guard: status() must gate Succeeded on the *resolved* statement
    // (blockingStatement), not on the mere existence of fetchHandlePromise.
    // Once a concurrent path (here, waitUntilReady) has dispatched result(),
    // fetchHandlePromise is set but still pending; the old `!fetchHandlePromise`
    // gate would (a) report Succeeded early and (b) block on the pending
    // result() via readRichStatusFields() -> getFetchHandle().
    const exec = new FakeCancellableExecution();
    exec.block = true; // result() parks until released
    const op = makeSyncOp(exec);
    const waitPromise = op.waitUntilReady(); // dispatches result() (parks); fetchHandlePromise now pending
    await Promise.resolve(); // let result() get dispatched + parked

    const status = (await Promise.race([
      op.status(false),
      new Promise((_, reject) => setTimeout(() => reject(new Error('status() blocked on the pending result()')), 2000)),
    ])) as { state: OperationState };
    expect(status.state).to.equal(OperationState.Running);

    exec.release(); // blocking execute completes
    await waitPromise;
    expect((await op.status(false)).state).to.equal(OperationState.Succeeded);
  });

  it('waitUntilReady() drives result() to the terminal statement and fires the callback once', async () => {
    const exec = new FakeCancellableExecution();
    const op = makeSyncOp(exec);
    const states: OperationState[] = [];
    await op.waitUntilReady({ callback: (s) => states.push(s.state) });
    expect(exec.resultCalls).to.equal(1);
    expect(states).to.deep.equal([OperationState.Succeeded]);
  });

  it('cancel() forwards to the cancellable execution (mid-compute)', async () => {
    const exec = new FakeCancellableExecution();
    const op = makeSyncOp(exec);
    await op.cancel();
    expect(exec.cancelled).to.equal(true);
  });

  it('close() on a still-running sync op cancels the server execution (no compute leak)', async () => {
    const exec = new FakeCancellableExecution();
    const op = makeSyncOp(exec);
    // close() before result() resolved: with no terminal statement to close,
    // it must proactively cancel the running execution rather than no-op
    // (otherwise server compute runs on until the kernel drop-guard fires at GC).
    await op.close();
    expect(exec.cancelled).to.equal(true);
  });

  it('cancel() interrupts an in-flight result(), surfacing OperationStateError(Canceled)', async () => {
    const exec = new FakeCancellableExecution();
    exec.block = true; // result() stays pending until cancel() rejects it
    const op = makeSyncOp(exec);
    // Start the wait (drives result(), which parks), then cancel mid-compute.
    const waitPromise = op.waitUntilReady();
    // Let the microtask queue run so result() is dispatched and parked.
    await Promise.resolve();
    await op.cancel();
    let thrown: unknown;
    try {
      await waitPromise;
    } catch (err) {
      thrown = err;
    }
    expect(exec.cancelled).to.equal(true);
    expect(thrown).to.be.instanceOf(OperationStateError);
    expect((thrown as OperationStateError).errorCode).to.equal(OperationStateErrorCode.Canceled);
  });

  it('close() routes to the resolved statement once result() has produced it', async () => {
    const exec = new FakeCancellableExecution();
    const op = makeSyncOp(exec);
    await op.waitUntilReady(); // resolves the terminal statement
    await op.close();
    expect(exec.resultHandle.closed).to.equal(true);
  });

  it('close() before result() resolves is a no-op (nothing server-side to close yet)', async () => {
    const exec = new FakeCancellableExecution();
    const op = makeSyncOp(exec);
    // Should not throw even though result() never ran.
    const status = await op.close();
    expect(status.isSuccess).to.equal(true);
    expect(exec.resultHandle.closed).to.equal(false);
  });

  it('surfaces the kernel rich-status fields (numModifiedRows etc.) through op.status() and memoizes the read', async () => {
    // A DML statement's terminal kernel `Statement` carries numModifiedRows /
    // displayMessage / diagnosticInfo / errorDetailsJson. Drive the sync execute
    // to terminal and assert each non-null field propagates through op.status()
    // (previously the fakes returned all-null, so this propagation was untested).
    const resultHandle = new FakeNativeStatement();
    resultHandle.rich = {
      numModifiedRows: 42,
      displayMessage: 'INSERT 0 42',
      diagnosticInfo: 'stage 1/1 finished',
      errorDetailsJson: '{"detail":"none"}',
    };
    const exec = new FakeCancellableExecution(resultHandle);
    const op = makeSyncOp(exec);
    await op.waitUntilReady();

    const status = await op.status(false);
    expect(status.state).to.equal(OperationState.Succeeded);
    expect(status.numModifiedRows).to.equal(42);
    expect(status.displayMessage).to.equal('INSERT 0 42');
    expect(status.diagnosticInfo).to.equal('stage 1/1 finished');
    expect(status.errorDetailsJson).to.equal('{"detail":"none"}');

    // C5: re-status()-ing a completed op reuses the memoized read — the four FFI
    // accessors fire exactly once across both status() calls (4 reads, not 8).
    await op.status(false);
    expect(resultHandle.richReads).to.equal(4);
  });

  it('reports all-null rich-status for a SELECT (no rows modified) — the default', async () => {
    // A read-only statement carries no numModifiedRows; the backend surfaces
    // null rather than fabricating a value.
    const op = makeSyncOp(new FakeCancellableExecution());
    await op.waitUntilReady();
    const status = await op.status(false);
    expect(status.numModifiedRows).to.equal(null);
    expect(status.displayMessage).to.equal(null);
    expect(status.diagnosticInfo).to.equal(null);
    expect(status.errorDetailsJson).to.equal(null);
  });
});

describe('DBSQLSession / DBSQLOperation over kernel backends — Symbol.asyncDispose', () => {
  function makeFacadeSession(connection: FakeNativeConnection) {
    const context = makeContext();
    return new DBSQLSession({ backend: new KernelSessionBackend({ connection, context }), context });
  }

  it('disposing an operation closes the native statement; re-disposing is a no-op', async () => {
    const connection = new FakeNativeConnection();
    const session = makeFacadeSession(connection);
    const operation = await session.executeStatement('SELECT 1');
    if (!(operation instanceof DBSQLOperation)) {
      expect.fail('Assertion error: operation is not a DBSQLOperation');
    }
    const closeSpy = sinon.spy(connection.statementToReturn, 'close');

    expect(await operation[Symbol.asyncDispose]()).to.equal(undefined);
    expect(connection.statementToReturn.closed).to.equal(true);
    await operation[Symbol.asyncDispose]();
    expect(closeSpy.callCount).to.equal(1);
  });

  it('disposing a session closes its operations and the native connection; re-disposing is a no-op', async () => {
    const connection = new FakeNativeConnection();
    const session = makeFacadeSession(connection);
    const operation = asyncDisposable(await session.executeStatement('SELECT 1'));
    const closeSpy = sinon.spy(connection, 'close');

    expect(await session[Symbol.asyncDispose]()).to.equal(undefined);
    expect(connection.closed).to.equal(true);
    expect(connection.statementToReturn.closed).to.equal(true);
    await session[Symbol.asyncDispose]();
    await operation[Symbol.asyncDispose]();
    expect(closeSpy.callCount).to.equal(1);
  });
});
