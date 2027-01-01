import { expect, AssertionError } from 'chai';
import sinon from 'sinon';
import fs from 'fs';
import http from 'http';
import { Response } from 'node-fetch';
import DBSQLClient, { ThriftLibrary } from '../../lib/DBSQLClient';
import DBSQLSession from '../../lib/DBSQLSession';
import ThriftBackend from '../../lib/thrift-backend/ThriftBackend';
import KernelBackend from '../../lib/kernel/KernelBackend';
import * as KernelNativeLoader from '../../lib/kernel/KernelNativeLoader';

import PlainHttpAuthentication from '../../lib/connection/auth/PlainHttpAuthentication';
import FederationProvider from '../../lib/connection/auth/tokenProvider/FederationProvider';
import DatabricksOAuth from '../../lib/connection/auth/DatabricksOAuth';
import { DatabricksOAuthManager, AzureOAuthManager } from '../../lib/connection/auth/DatabricksOAuth/OAuthManager';

import HttpConnection from '../../lib/connection/connections/HttpConnection';
import { ConnectionOptions } from '../../lib/contracts/IDBSQLClient';
import IRetryPolicy from '../../lib/connection/contracts/IRetryPolicy';
import IConnectionProvider, { HttpTransactionDetails } from '../../lib/connection/contracts/IConnectionProvider';
import ThriftClientStub from './.stubs/ThriftClientStub';
import IThriftClient from '../../lib/contracts/IThriftClient';
import IAuthentication from '../../lib/connection/contracts/IAuthentication';
import AuthProviderStub from './.stubs/AuthProviderStub';
import ConnectionProviderStub from './.stubs/ConnectionProviderStub';
import HiveDriverError from '../../lib/errors/HiveDriverError';
import { TProtocolVersion } from '../../thrift/TCLIService_types';
import TelemetryClientProvider from '../../lib/telemetry/TelemetryClientProvider';
import FeatureFlagCache from '../../lib/FeatureFlagCache';
import TelemetryEventEmitter from '../../lib/telemetry/TelemetryEventEmitter';
import { LogLevel } from '../../lib/contracts/IDBSQLLogger';

const connectOptions = {
  host: '127.0.0.1',
  port: 80,
  path: '',
  token: 'dapi********************************',
} satisfies ConnectionOptions;

// Test helper: build a DBSQLClient with `getClient` stubbed to return the given
// ThriftClient stub, and pre-seed `client['backend']` with a ThriftBackend.
// Used to avoid 12 copies of the same 4-line setup across the openSession tests.
function makeStubbedClient(thriftClient: ThriftClientStub = new ThriftClientStub()): {
  client: DBSQLClient;
  thriftClient: ThriftClientStub;
} {
  const client = new DBSQLClient();
  sinon.stub(client, 'getClient').returns(Promise.resolve(thriftClient));
  client['backend'] = new ThriftBackend({ context: client, onConnectionEvent: () => {} });
  return { client, thriftClient };
}

describe('DBSQLClient.connect', () => {
  beforeEach(() => {
    sinon.stub(FeatureFlagCache.prototype as any, 'fetchFeatureFlags').resolves(new Map());
  });
  afterEach(() => sinon.restore());

  it('should prepend "/" to path if it is missing', async () => {
    const client = new DBSQLClient();

    const path = 'example/path';
    const connectionOptions = client['getConnectionOptions']({ ...connectOptions, path });

    expect(connectionOptions.path).to.equal(`/${path}`);
  });

  it('should not prepend "/" to path if it is already available', async () => {
    const client = new DBSQLClient();

    const path = '/example/path';
    const connectionOptions = client['getConnectionOptions']({ ...connectOptions, path });

    expect(connectionOptions.path).to.equal(path);
  });

  it('should validate the server certificate by default', async () => {
    const client = new DBSQLClient();

    const connectionOptions = client['getConnectionOptions'](connectOptions);

    expect(connectionOptions.rejectUnauthorized).to.be.true;
  });

  it('should map checkServerCertificate to rejectUnauthorized', async () => {
    const client = new DBSQLClient();

    expect(client['getConnectionOptions']({ ...connectOptions, checkServerCertificate: false }).rejectUnauthorized).to
      .be.false;
    expect(client['getConnectionOptions']({ ...connectOptions, checkServerCertificate: true }).rejectUnauthorized).to.be
      .true;
  });

  it('should not set a custom CA when customCaCert is omitted', async () => {
    const client = new DBSQLClient();

    const connectionOptions = client['getConnectionOptions'](connectOptions);

    expect(connectionOptions.ca).to.be.undefined;
  });

  it('should add customCaCert on top of the system root certificates (additive)', async () => {
    const client = new DBSQLClient();
    const customCaCert = '-----BEGIN CERTIFICATE-----\ncustom\n-----END CERTIFICATE-----\n';

    const connectionOptions = client['getConnectionOptions']({ ...connectOptions, customCaCert });

    expect(connectionOptions.ca).to.be.an('array');
    const ca = connectionOptions.ca as Array<Buffer | string>;
    // The custom cert must be present, pushed as a Buffer (byte-fidelity, parity with cert/key)...
    expect(ca.map((entry) => entry.toString('utf8'))).to.include(customCaCert);
    // ...alongside the built-in system roots (so public warehouses still validate).
    expect(ca.length).to.be.greaterThan(1);
  });

  it('should preserve NODE_EXTRA_CA_CERTS roots when customCaCert is set', async () => {
    const client = new DBSQLClient();
    const customCaCert = '-----BEGIN CERTIFICATE-----\ncustom\n-----END CERTIFICATE-----\n';
    const extraCaCert = '-----BEGIN CERTIFICATE-----\nextra\n-----END CERTIFICATE-----\n';

    const previousEnv = process.env.NODE_EXTRA_CA_CERTS;
    process.env.NODE_EXTRA_CA_CERTS = '/path/to/extra-ca.pem';
    const readFileSync = sinon.stub(fs, 'readFileSync').returns(extraCaCert);
    try {
      const connectionOptions = client['getConnectionOptions']({ ...connectOptions, customCaCert });

      const ca = connectionOptions.ca as Array<Buffer | string>;
      const caStrings = ca.map((entry) => entry.toString('utf8'));
      // The custom cert is pushed as a Buffer (byte-fidelity, parity with cert/key).
      expect(caStrings).to.include(customCaCert);
      // Roots injected via NODE_EXTRA_CA_CERTS must survive the additive rebuild,
      // otherwise callers relying on that env var lose their trust anchors.
      expect(caStrings).to.include(extraCaCert);
    } finally {
      readFileSync.restore();
      if (previousEnv === undefined) {
        delete process.env.NODE_EXTRA_CA_CERTS;
      } else {
        process.env.NODE_EXTRA_CA_CERTS = previousEnv;
      }
    }
  });

  it('should not set client cert/key when mTLS options are omitted', async () => {
    const client = new DBSQLClient();

    const connectionOptions = client['getConnectionOptions'](connectOptions);

    expect(connectionOptions.cert).to.be.undefined;
    expect(connectionOptions.key).to.be.undefined;
  });

  it('should map clientCert/clientKey to cert/key for mutual TLS', async () => {
    const client = new DBSQLClient();

    const clientCert = '-----BEGIN CERTIFICATE-----\nclient-cert\n-----END CERTIFICATE-----\n';
    const clientKey = '-----BEGIN PRIVATE KEY-----\nclient-key\n-----END PRIVATE KEY-----\n';
    const connectionOptions = client['getConnectionOptions']({
      ...connectOptions,
      clientCert,
      clientKey,
    });

    // Normalised to a Buffer of the PEM bytes (parity with the kernel path).
    expect((connectionOptions.cert as Buffer).toString('utf8')).to.equal(clientCert);
    expect((connectionOptions.key as Buffer).toString('utf8')).to.equal(clientKey);
  });

  it('should reject a malformed PEM clientCert with a named error (parity with the kernel path)', async () => {
    const client = new DBSQLClient();

    expect(() =>
      client['getConnectionOptions']({
        ...connectOptions,
        clientCert: 'not-a-pem',
        clientKey: '-----BEGIN PRIVATE KEY-----\nk\n-----END PRIVATE KEY-----\n',
      }),
    ).to.throw(/`clientCert` string does not look like a PEM certificate/);
  });

  it('should reject a malformed PEM customCaCert with a named error (parity with the kernel path)', async () => {
    const client = new DBSQLClient();

    expect(() => client['getConnectionOptions']({ ...connectOptions, customCaCert: 'not-a-pem' })).to.throw(
      /`customCaCert` string does not look like a PEM certificate/,
    );
  });

  it('should throw if only clientCert is supplied for mutual TLS', async () => {
    const client = new DBSQLClient();

    expect(() => client['getConnectionOptions']({ ...connectOptions, clientCert: 'client-cert' })).to.throw(
      /only `clientCert` was supplied/,
    );
  });

  it('should throw if only clientKey is supplied for mutual TLS', async () => {
    const client = new DBSQLClient();

    expect(() => client['getConnectionOptions']({ ...connectOptions, clientKey: 'client-key' })).to.throw(
      /only `clientKey` was supplied/,
    );
  });

  it('should use HTTPS on port 443 by default', async () => {
    const client = new DBSQLClient();

    const connectionOptions = client['getConnectionOptions']({ host: 'h.databricks.com', path: '', token: 'x' });

    expect(connectionOptions.https).to.be.true;
    expect(connectionOptions.port).to.equal(443);
  });

  it('should use plain HTTP on port 80 when https is false', async () => {
    const client = new DBSQLClient();

    const connectionOptions = client['getConnectionOptions']({
      host: 'localhost',
      path: '',
      token: 'x',
      https: false,
    });

    expect(connectionOptions.https).to.be.false;
    expect(connectionOptions.port).to.equal(80);
  });

  it('should keep an explicit port when https is false', async () => {
    const client = new DBSQLClient();

    const connectionOptions = client['getConnectionOptions']({ ...connectOptions, port: 3015, https: false });

    expect(connectionOptions.https).to.be.false;
    expect(connectionOptions.port).to.equal(3015);
  });

  it('keeps the Thrift URL for a host with an embedded port unchanged (current behavior, not changed by the kernel fix)', async () => {
    const client = new DBSQLClient();

    // Thrift appends options.port (443 by default) after the host, so an embedded port becomes
    // `h:8443:443`, which node-fetch rejects as an invalid URL. This pins that current behavior.
    const https = client['getConnectionOptions']({ ...connectOptions, host: 'h.databricks.com:8443', port: 443 });
    expect(https.host).to.equal('h.databricks.com:8443');
    expect(https.port).to.equal(443);
    const httpsConnection = await new HttpConnection(https, client).getThriftConnection();
    expect(httpsConnection.url).to.equal('https://h.databricks.com:8443:443/');

    const http = client['getConnectionOptions']({
      ...connectOptions,
      host: 'localhost:3015',
      port: 80,
      https: false,
    });
    const httpConnection = await new HttpConnection(http, client).getThriftConnection();
    expect(httpConnection.url).to.equal('http://localhost:3015:80/');
  });

  it('treats a falsy port as the default (443 over HTTPS, 80 over HTTP) on Thrift', async () => {
    const client = new DBSQLClient();

    for (const port of [0, Number.NaN, undefined, null, '', false]) {
      const label = String(port);
      expect(client['getConnectionOptions']({ ...connectOptions, port: port as any }).port, label).to.equal(443);
      expect(
        client['getConnectionOptions']({ ...connectOptions, port: port as any, https: false }).port,
        label,
      ).to.equal(80);
    }
  });

  it('should only switch to plain HTTP for an explicit https: false', async () => {
    const client = new DBSQLClient();

    expect(client['getConnectionOptions']({ ...connectOptions, https: true }).https).to.be.true;
    expect(client['getConnectionOptions']({ ...connectOptions, https: undefined }).https).to.be.true;
    // Untyped JS callers: anything but the boolean `false` keeps HTTPS.
    expect(client['getConnectionOptions']({ ...connectOptions, https: 'false' } as any).https).to.be.true;
  });

  it('should reject a mutual TLS client identity when https is false', async () => {
    const client = new DBSQLClient();

    // Rejected before PEM parsing, so placeholder values are enough.
    expect(() =>
      client['getConnectionOptions']({ ...connectOptions, https: false, clientCert: 'cert', clientKey: 'key' }),
    ).to.throw(HiveDriverError, /requires HTTPS/);
  });

  it('should initialize connection state', async () => {
    const client = new DBSQLClient();

    expect(client['client']).to.be.undefined;
    expect(client['authProvider']).to.be.undefined;
    expect(client['connectionProvider']).to.be.undefined;

    await client.connect(connectOptions);

    expect(client['client']).to.be.undefined; // it should not be initialized at this point
    expect(client['authProvider']).to.be.instanceOf(PlainHttpAuthentication);
    expect(client['connectionProvider']).to.be.instanceOf(HttpConnection);
  });

  it('should listen for Thrift connection events', async () => {
    const client = new DBSQLClient();

    const thriftConnectionStub = {
      on: sinon.stub(),
    };

    // This method is private, so we cannot easily `sinon.stub` it.
    // But in this case we can just replace it
    client['createConnectionProvider'] = () => ({
      getThriftConnection: async () => thriftConnectionStub,
      getAgent: async () => undefined,
      setHeaders: () => {},
      getRetryPolicy: (): Promise<IRetryPolicy<HttpTransactionDetails>> => {
        throw new Error('Not implemented');
      },
    });

    await client.connect(connectOptions);

    expect(thriftConnectionStub.on.called).to.be.true;
  });

  it('should log a warning when deprecated clientId is passed', async () => {
    const client = new DBSQLClient();
    const logSpy = sinon.spy((client as any).logger, 'log');

    const optionsWithDeprecated = {
      ...connectOptions,
      clientId: 'clientId',
    };

    await client.connect(optionsWithDeprecated as any);

    const warningRegex = /Warning: The "clientId" option is deprecated\. Please use "userAgentEntry" instead\./;
    const callFound = logSpy.getCalls().some((call) => warningRegex.test(call.args[1]));

    expect(callFound).to.be.true;

    logSpy.restore();
  });

  it('defaults row-count failures off and accepts opt-in and opt-out on connect', async () => {
    const client = new DBSQLClient();
    expect(client.getConfig().failOnRowCountMismatch).to.be.false;
    try {
      await client.connect({ ...connectOptions, telemetryEnabled: false });
      expect(client.getConfig().failOnRowCountMismatch).to.be.false;
      await client.connect({ ...connectOptions, telemetryEnabled: false, failOnRowCountMismatch: true });
      expect(client.getConfig().failOnRowCountMismatch).to.be.true;
      await client.connect({ ...connectOptions, telemetryEnabled: false, failOnRowCountMismatch: false });
      expect(client.getConfig().failOnRowCountMismatch).to.be.false;
    } finally {
      await client.close();
    }
  });

  for (const [useKernel, configuredWindow, expectedWindow] of [
    [false, undefined, 10],
    [true, undefined, 16],
    [true, 10, 10],
  ] as const) {
    it(`resolves the download window for kernel=${useKernel}, setting=${configuredWindow}`, async () => {
      const client = new DBSQLClient();
      expect(client.getConfig().cloudFetchConcurrentDownloads).to.equal(10);
      if (configuredWindow !== undefined) {
        client.getConfig().cloudFetchConcurrentDownloads = configuredWindow;
      }
      sinon.stub(KernelNativeLoader, 'getKernelNative').returns({} as any);
      sinon.stub(KernelBackend.prototype, 'connect').resolves();
      sinon.stub(KernelBackend.prototype, 'close').resolves();
      try {
        await client.connect({ ...connectOptions, telemetryEnabled: false, useKernel } as any);
        expect(client.getConfig().cloudFetchConcurrentDownloads).to.equal(expectedWindow);
      } finally {
        await client.close();
      }
      expect(client.getConfig().cloudFetchConcurrentDownloads).to.equal(10);
    });
  }

  it('useKernel: true routes to KernelBackend and leaves `backend` unset when connect() throws', async () => {
    const client = new DBSQLClient();

    // `useKernel` is on a non-exported InternalConnectionOptions; cast through any.
    // An empty token makes the real KernelBackend reject during connect() (auth
    // validation); where the native binding is absent (e.g. CI, which does not
    // build it) construction throws even earlier. Either way connect() must
    // reject, so we can assert the partial-init guard leaves `backend` unset.
    const kernelOptions = { ...connectOptions, token: '', useKernel: true } as any;

    try {
      await client.connect(kernelOptions);
      expect.fail('KernelBackend connect() should reject (empty PAT / absent native binding)');
    } catch (error) {
      if (error instanceof AssertionError || !(error instanceof Error)) {
        throw error;
      }
      // The exact message differs by environment (auth rejection vs binding-load
      // failure); the contract under test is simply that connect() rejected.
    }

    // The partial-init guard (L2 fix) means backend stays undefined after a
    // failed connect, so the next openSession surfaces "not connected" rather
    // than the KernelBackend's own connect/auth error.
    expect((client as any).backend).to.equal(undefined);
    expect(client.getConfig().cloudFetchConcurrentDownloads).to.equal(10);

    try {
      await client.openSession();
      expect.fail('openSession on an unconnected client should throw');
    } catch (error) {
      if (error instanceof AssertionError || !(error instanceof Error)) {
        throw error;
      }
      expect(error.message).to.match(/not connected/);
    }
  });

  it('populates config.customHeaders with org-id parsed from ?o= (SPOG)', async () => {
    const client = new DBSQLClient();
    await client.connect({ ...connectOptions, path: '/sql/1.0/warehouses/abc?o=12345678901234' });
    expect(client.getConfig().customHeaders).to.deep.equal({ 'x-databricks-org-id': '12345678901234' });
  });

  it('leaves config.customHeaders undefined when path has no ?o= and none supplied', async () => {
    const client = new DBSQLClient();
    await client.connect({ ...connectOptions, path: '/sql/1.0/warehouses/abc' });
    expect(client.getConfig().customHeaders).to.be.undefined;
  });
});

describe('DBSQLClient.openSession', () => {
  it('should successfully open session', async () => {
    const { client } = makeStubbedClient();

    const session = await client.openSession();
    expect(session).instanceOf(DBSQLSession);
  });

  it('should use initial namespace options', async () => {
    const { client, thriftClient } = makeStubbedClient();

    case1: {
      const initialCatalog = 'catalog1';
      const session = await client.openSession({ initialCatalog });
      expect(session).instanceOf(DBSQLSession);
      expect(thriftClient.openSessionReq?.initialNamespace?.catalogName).to.equal(initialCatalog);
      expect(thriftClient.openSessionReq?.initialNamespace?.schemaName).to.be.null;
    }

    case2: {
      const initialSchema = 'schema2';
      const session = await client.openSession({ initialSchema });
      expect(session).instanceOf(DBSQLSession);
      expect(thriftClient.openSessionReq?.initialNamespace?.catalogName).to.be.null;
      expect(thriftClient.openSessionReq?.initialNamespace?.schemaName).to.equal(initialSchema);
    }

    case3: {
      const initialCatalog = 'catalog3';
      const initialSchema = 'schema3';
      const session = await client.openSession({ initialCatalog, initialSchema });
      expect(session).instanceOf(DBSQLSession);
      expect(thriftClient.openSessionReq?.initialNamespace?.catalogName).to.equal(initialCatalog);
      expect(thriftClient.openSessionReq?.initialNamespace?.schemaName).to.equal(initialSchema);
    }
  });

  it('should throw an exception when not connected', async () => {
    const client = new DBSQLClient();
    client['backend'] = undefined;
    client['connectionProvider'] = undefined;

    try {
      await client.openSession();
      expect.fail('It should throw an error');
    } catch (error) {
      if (!(error instanceof Error)) {
        throw error;
      }
      expect(error.message).to.be.eq('DBSQLClient: not connected');
    }
  });

  it('should correctly pass server protocol version to session', async () => {
    const { client, thriftClient } = makeStubbedClient();

    // Test with default protocol version (SPARK_CLI_SERVICE_PROTOCOL_V8)
    {
      const session = await client.openSession();
      expect(session).instanceOf(DBSQLSession);
      expect(((session as DBSQLSession)['backend'] as any)['serverProtocolVersion']).to.equal(
        TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V8,
      );
    }

    {
      thriftClient.openSessionResp = {
        ...thriftClient.openSessionResp,
        serverProtocolVersion: TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V7,
      };

      const session = await client.openSession();
      expect(session).instanceOf(DBSQLSession);
      expect(((session as DBSQLSession)['backend'] as any)['serverProtocolVersion']).to.equal(
        TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V7,
      );
    }
  });

  it('should pass session configuration to OpenSessionReq', async () => {
    const { client, thriftClient } = makeStubbedClient();

    const configuration = { QUERY_TAGS: 'team:engineering', ansi_mode: 'true' };
    await client.openSession({ configuration });
    expect(thriftClient.openSessionReq?.configuration).to.deep.equal(configuration);
  });

  it('should affect session behavior based on protocol version', async () => {
    const { client, thriftClient } = makeStubbedClient();

    // With protocol version V6 - should support async metadata operations
    {
      thriftClient.openSessionResp = {
        ...thriftClient.openSessionResp,
        serverProtocolVersion: TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V6,
      };

      const session = await client.openSession();
      expect(session).instanceOf(DBSQLSession);

      // Spy on driver.getTypeInfo to check if runAsync is set
      const driver = await client.getDriver();
      const getTypeInfoSpy = sinon.spy(driver, 'getTypeInfo');

      await session.getTypeInfo();

      expect(getTypeInfoSpy.calledOnce).to.be.true;
      expect(getTypeInfoSpy.firstCall.args[0].runAsync).to.be.true;

      getTypeInfoSpy.restore();
    }

    // With protocol version V5 - should NOT support async metadata operations
    {
      thriftClient.openSessionResp = {
        ...thriftClient.openSessionResp,
        serverProtocolVersion: TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V5,
      };

      const session = await client.openSession();
      expect(session).instanceOf(DBSQLSession);

      // Spy on driver.getTypeInfo to check if runAsync is undefined
      const driver = await client.getDriver();
      const getTypeInfoSpy = sinon.spy(driver, 'getTypeInfo');

      await session.getTypeInfo();

      expect(getTypeInfoSpy.calledOnce).to.be.true;
      expect(getTypeInfoSpy.firstCall.args[0].runAsync).to.be.undefined;

      getTypeInfoSpy.restore();
    }
  });
});

describe('DBSQLClient.getClient', () => {
  it('should throw an error if not connected', async () => {
    const client = new DBSQLClient();
    try {
      await client.getClient();
      expect.fail('It should throw an error');
    } catch (error) {
      if (error instanceof AssertionError || !(error instanceof Error)) {
        throw error;
      }
      expect(error.message).to.contain('DBSQLClient: not connected');
    }
  });

  it('should create client if was not initialized yet', async () => {
    const client = new DBSQLClient();

    const thriftClient = new ThriftClientStub();
    const createThriftClient = sinon.stub().returns(thriftClient);

    client['authProvider'] = new AuthProviderStub();
    client['connectionProvider'] = new ConnectionProviderStub();
    client['thrift'] = {
      createClient: createThriftClient,
    };

    const result = await client.getClient();
    expect(createThriftClient.called).to.be.true;
    expect(result).to.be.equal(thriftClient);
  });

  it('should update auth credentials each time when client is requested', async () => {
    const client = new DBSQLClient();

    const thriftClient = new ThriftClientStub();
    const createThriftClient = sinon.stub().returns(thriftClient);
    const authProvider = sinon.spy(new AuthProviderStub());
    const connectionProvider = sinon.spy(new ConnectionProviderStub());

    client['connectionProvider'] = connectionProvider;
    client['thrift'] = {
      createClient: createThriftClient,
    };

    // just a sanity check - authProvider should not be initialized until `getClient()` call
    expect(client['authProvider']).to.be.undefined;
    expect(connectionProvider.setHeaders.callCount).to.be.equal(0);
    await client.getClient();
    expect(authProvider.authenticate.callCount).to.be.equal(0);
    expect(connectionProvider.setHeaders.callCount).to.be.equal(0);

    client['authProvider'] = authProvider;

    // initialize client
    firstCall: {
      const result = await client.getClient();
      expect(createThriftClient.callCount).to.be.equal(1);
      expect(connectionProvider.setHeaders.callCount).to.be.equal(1);
      expect(result).to.be.equal(thriftClient);
    }

    // credentials stay the same, client should not be re-created
    secondCall: {
      const result = await client.getClient();
      expect(createThriftClient.callCount).to.be.equal(1);
      expect(connectionProvider.setHeaders.callCount).to.be.equal(2);
      expect(result).to.be.equal(thriftClient);
    }

    // change credentials stub - client should be re-created
    thirdCall: {
      authProvider.headers = { test: 'test' };

      const result = await client.getClient();
      expect(createThriftClient.callCount).to.be.equal(1);
      expect(connectionProvider.setHeaders.callCount).to.be.equal(3);
      expect(result).to.be.equal(thriftClient);
    }
  });
});

describe('DBSQLClient.close', () => {
  it('should close the connection if it was initiated', async () => {
    const client = new DBSQLClient();
    client['client'] = new ThriftClientStub();
    client['connectionProvider'] = new ConnectionProviderStub();
    client['authProvider'] = new AuthProviderStub();

    await client.close();
    expect(client['client']).to.be.undefined;
    expect(client['connectionProvider']).to.be.undefined;
    expect(client['authProvider']).to.be.undefined;
  });

  it('should do nothing if the connection does not exist', async () => {
    const client = new DBSQLClient();

    expect(client['client']).to.be.undefined;
    expect(client['connectionProvider']).to.be.undefined;
    expect(client['authProvider']).to.be.undefined;

    await client.close();
    expect(client['client']).to.be.undefined;
    expect(client['connectionProvider']).to.be.undefined;
    expect(client['authProvider']).to.be.undefined;
  });

  it('should close sessions that belong to it', async () => {
    const client = new DBSQLClient();
    const thriftClient = sinon.spy(new ThriftClientStub());

    client['client'] = thriftClient;
    client['connectionProvider'] = new ConnectionProviderStub();
    client['authProvider'] = new AuthProviderStub();
    client['backend'] = new ThriftBackend({ context: client, onConnectionEvent: () => {} });

    const session = await client.openSession();
    if (!(session instanceof DBSQLSession)) {
      throw new Error('Assertion error: expected session to be DBSQLSession');
    }

    expect(session.onClose).to.be.not.undefined;
    expect(session['isOpen']).to.be.true;
    expect(client['sessions']['items'].size).to.eq(1);

    const closeAllSessionsSpy = sinon.spy(client['sessions'], 'closeAll');
    const sessionCloseSpy = sinon.spy(session, 'close');

    await client.close();
    expect(closeAllSessionsSpy.called).to.be.true;
    expect(sessionCloseSpy.called).to.be.true;
    expect(session.onClose).to.be.undefined;
    expect(session['isOpen']).to.be.false;
    expect(client['sessions']['items'].size).to.eq(0);
    expect(thriftClient.CloseSession.called).to.be.true;
  });
});

describe('DBSQLClient[Symbol.asyncDispose]', () => {
  it('should close the client and its sessions', async () => {
    const client = new DBSQLClient();
    const thriftClient = sinon.spy(new ThriftClientStub());

    client['client'] = thriftClient;
    client['connectionProvider'] = new ConnectionProviderStub();
    client['authProvider'] = new AuthProviderStub();
    client['backend'] = new ThriftBackend({ context: client, onConnectionEvent: () => {} });

    const session = await client.openSession();
    if (!(session instanceof DBSQLSession)) {
      throw new Error('Assertion error: expected session to be DBSQLSession');
    }
    const closeSpy = sinon.spy(client, 'close');

    const result = await client[Symbol.asyncDispose]();
    expect(result).to.be.undefined;
    expect(closeSpy.calledOnce).to.be.true;
    expect(session['isOpen']).to.be.false;
    expect(thriftClient.CloseSession.calledOnce).to.be.true;
    expect(client['backend']).to.be.undefined;
    expect(client['client']).to.be.undefined;
  });

  it('should be a no-op for a closed or never-connected client', async () => {
    const closedClient = new DBSQLClient();
    const thriftClient = sinon.spy(new ThriftClientStub());
    closedClient['client'] = thriftClient;
    closedClient['connectionProvider'] = new ConnectionProviderStub();
    closedClient['authProvider'] = new AuthProviderStub();
    closedClient['backend'] = new ThriftBackend({ context: closedClient, onConnectionEvent: () => {} });
    await closedClient.openSession();

    await closedClient.close();
    await closedClient[Symbol.asyncDispose]();
    await closedClient[Symbol.asyncDispose]();
    expect(thriftClient.CloseSession.calledOnce).to.be.true;

    await new DBSQLClient()[Symbol.asyncDispose]();
  });
});

describe('DBSQLClient.createAuthProvider', () => {
  it('should send the token federation exchange through the connection agent', async () => {
    const client = new DBSQLClient();
    const connectionProvider = new ConnectionProviderStub();
    const agent = new http.Agent();
    const getAgent = sinon.stub(connectionProvider, 'getAgent').resolves(agent);
    client['connectionProvider'] = connectionProvider;

    const provider = client['createAuthProvider']({
      ...connectOptions,
      authType: 'static-token',
      staticToken: 'token',
      enableTokenFederation: true,
    });

    const federation = (provider as unknown as { tokenProvider: FederationProvider }).tokenProvider;
    expect(federation).to.be.instanceOf(FederationProvider);
    const url = 'https://dbc-XXXXXXXX-XXXX.cloud.databricks.com/oidc/v1/token';
    expect(await federation['getAgent']!(url)).to.equal(agent);
    expect(getAgent.calledOnce).to.be.true;
    expect((getAgent.firstCall.args as unknown[])[0]).to.equal(url);
  });

  it('should use access token auth method', () => {
    const client = new DBSQLClient();

    const testAccessToken = 'token';
    const provider = client['createAuthProvider']({
      ...connectOptions,
      authType: 'access-token',
      token: testAccessToken,
    });

    expect(provider).to.be.instanceOf(PlainHttpAuthentication);
    if (!(provider instanceof PlainHttpAuthentication)) {
      throw new Error('Assertion error: expected provider to be PlainHttpAuthentication');
    }
    expect(provider['password']).to.be.equal(testAccessToken);
  });

  it('should use access token auth method by default (compatibility)', () => {
    const client = new DBSQLClient();

    const testAccessToken = 'token';
    const provider = client['createAuthProvider']({
      ...connectOptions,
      // note: no `authType` provided
      token: testAccessToken,
    });

    expect(provider).to.be.instanceOf(PlainHttpAuthentication);
    if (!(provider instanceof PlainHttpAuthentication)) {
      throw new Error('Assertion error: expected provider to be PlainHttpAuthentication');
    }
    expect(provider['password']).to.be.equal(testAccessToken);
  });

  it('should use Databricks OAuth method (AWS)', () => {
    const client = new DBSQLClient();

    const provider = client['createAuthProvider']({
      ...connectOptions,
      authType: 'databricks-oauth',
      // host is used when creating OAuth manager, so make it look like a real AWS instance
      host: 'example.dev.databricks.com',
      oauthClientSecret: 'test-secret',
    });

    expect(provider).to.be.instanceOf(DatabricksOAuth);
    if (!(provider instanceof DatabricksOAuth)) {
      throw new Error('Assertion error: expected provider to be DatabricksOAuth');
    }
    expect(provider['getManager']()).to.be.instanceOf(DatabricksOAuthManager);
  });

  it('should use Databricks OAuth method (Azure)', () => {
    const client = new DBSQLClient();

    const provider = client['createAuthProvider']({
      ...connectOptions,
      authType: 'databricks-oauth',
      // host is used when creating OAuth manager, so make it look like a real Azure instance
      host: 'example.databricks.azure.us',
    });

    expect(provider).to.be.instanceOf(DatabricksOAuth);
    if (!(provider instanceof DatabricksOAuth)) {
      throw new Error('Assertion error: expected provider to be DatabricksOAuth');
    }
    expect(provider['getManager']()).to.be.instanceOf(AzureOAuthManager);
  });

  it('should use Databricks OAuth method (GCP)', () => {
    const client = new DBSQLClient();

    const provider = client['createAuthProvider']({
      ...connectOptions,
      authType: 'databricks-oauth',
      // host is used when creating OAuth manager, so make it look like a real AWS instance
      host: 'example.gcp.databricks.com',
    });

    expect(provider).to.be.instanceOf(DatabricksOAuth);
    if (!(provider instanceof DatabricksOAuth)) {
      throw new Error('Assertion error: expected provider to be DatabricksOAuth');
    }
    expect(provider['getManager']()).to.be.instanceOf(DatabricksOAuthManager);
  });

  it('should use Databricks InHouse OAuth method (Azure)', () => {
    const client = new DBSQLClient();

    // When `useDatabricksOAuthInAzure = true`, it should use Databricks OAuth method
    // only for supported Azure hosts, and fail for others

    case1: {
      const provider = client['createAuthProvider']({
        ...connectOptions,
        authType: 'databricks-oauth',
        // host is used when creating OAuth manager, so make it look like a real Azure instance
        host: 'example.azuredatabricks.net',
        useDatabricksOAuthInAzure: true,
      });

      expect(provider).to.be.instanceOf(DatabricksOAuth);
      if (!(provider instanceof DatabricksOAuth)) {
        throw new Error('Assertion error: expected provider to be DatabricksOAuth');
      }
      expect(provider['getManager']()).to.be.instanceOf(DatabricksOAuthManager);
    }

    case2: {
      expect(() => {
        const provider = client['createAuthProvider']({
          ...connectOptions,
          authType: 'databricks-oauth',
          // host is used when creating OAuth manager, so make it look like a real Azure instance
          host: 'example.databricks.azure.us',
          useDatabricksOAuthInAzure: true,
        });

        if (!(provider instanceof DatabricksOAuth)) {
          throw new Error('Expected `provider` to be `DatabricksOAuth`');
        }
        provider['getManager'](); // just call the method
      }).to.throw();
    }
  });

  it('should forward oauthScopes to Databricks OAuth for both flows', () => {
    const client = new DBSQLClient();

    for (const oauthClientSecret of [undefined, 'test-secret']) {
      const provider = client['createAuthProvider']({
        ...connectOptions,
        authType: 'databricks-oauth',
        host: 'example.cloud.databricks.com',
        oauthClientSecret,
        oauthScopes: ['sql', 'offline_access'],
      });

      if (!(provider instanceof DatabricksOAuth)) {
        throw new Error('Expected `provider` to be `DatabricksOAuth`');
      }
      expect(provider['options'].scopes).to.deep.equal(['sql', 'offline_access']);
    }
  });

  it('should throw error when OAuth not supported for host', () => {
    const client = new DBSQLClient();

    expect(() => {
      const provider = client['createAuthProvider']({
        ...connectOptions,
        authType: 'databricks-oauth',
        // use host which is not supported for sure
        host: 'example.com',
      });

      if (!(provider instanceof DatabricksOAuth)) {
        throw new Error('Expected `provider` to be `DatabricksOAuth`');
      }
      provider['getManager'](); // just call the method
    }).to.throw();
  });

  it('should use custom auth method', () => {
    const client = new DBSQLClient();

    const customProvider = {
      authenticate: () => Promise.resolve({}),
    };

    const provider = client['createAuthProvider']({
      ...connectOptions,
      authType: 'custom',
      provider: customProvider,
    });

    expect(provider).to.be.equal(customProvider);
  });

  it('should use custom auth method (legacy way)', () => {
    const client = new DBSQLClient();

    const customProvider = {
      authenticate: () => Promise.resolve({}),
    };

    const provider = client['createAuthProvider'](
      // custom provider from second arg should be used no matter what's specified in config
      { ...connectOptions, authType: 'access-token', token: 'token' },
      customProvider,
    );

    expect(provider).to.be.equal(customProvider);
  });
});

describe('DBSQLClient retry-policy ConnectionOptions', () => {
  it('ingests retry-policy options from connect() into ClientConfig', async () => {
    const client = new DBSQLClient();

    // Defaults before connect.
    expect(client.getConfig().retryMaxAttempts).to.equal(5);
    expect(client.getConfig().retriesTimeout).to.equal(15 * 60 * 1000);
    expect(client.getConfig().retryDelayMin).to.equal(1000);
    expect(client.getConfig().retryDelayMax).to.equal(60 * 1000);

    await client.connect({
      ...connectOptions,
      retryMaxAttempts: 2,
      retriesTimeout: 5000,
      retryDelayMin: 100,
      retryDelayMax: 500,
    });

    expect(client.getConfig().retryMaxAttempts).to.equal(2);
    expect(client.getConfig().retriesTimeout).to.equal(5000);
    expect(client.getConfig().retryDelayMin).to.equal(100);
    expect(client.getConfig().retryDelayMax).to.equal(500);
  });

  it('keeps defaults when retry-policy options are omitted', async () => {
    const client = new DBSQLClient();

    await client.connect({ ...connectOptions });

    expect(client.getConfig().retryMaxAttempts).to.equal(5);
    expect(client.getConfig().retriesTimeout).to.equal(15 * 60 * 1000);
    expect(client.getConfig().retryDelayMin).to.equal(1000);
    expect(client.getConfig().retryDelayMax).to.equal(60 * 1000);
  });
});

describe('DBSQLClient.escapeMetadataCatalogName', () => {
  beforeEach(() => {
    sinon.stub(FeatureFlagCache.prototype as any, 'fetchFeatureFlags').resolves(new Map());
  });
  afterEach(() => sinon.restore());

  it('defaults to false and accepts opt-in and opt-out on connect', async () => {
    const client = new DBSQLClient();
    expect(client.getConfig().escapeMetadataCatalogName).to.be.false;

    await client.connect({ ...connectOptions, telemetryEnabled: false });
    expect(client.getConfig().escapeMetadataCatalogName).to.be.false;

    await client.connect({ ...connectOptions, telemetryEnabled: false, escapeMetadataCatalogName: true });
    expect(client.getConfig().escapeMetadataCatalogName).to.be.true;

    await client.connect({ ...connectOptions, telemetryEnabled: false, escapeMetadataCatalogName: false });
    expect(client.getConfig().escapeMetadataCatalogName).to.be.false;
    await client.close();
  });
});

describe('DBSQLClient.enableMetricViewMetadata', () => {
  it('should store enableMetricViewMetadata config when enabled', async () => {
    const client = new DBSQLClient();

    expect(client.getConfig().enableMetricViewMetadata).to.be.undefined;

    await client.connect({ ...connectOptions, enableMetricViewMetadata: true });

    expect(client.getConfig().enableMetricViewMetadata).to.be.true;
  });

  it('should not store enableMetricViewMetadata config when disabled', async () => {
    const client = new DBSQLClient();

    expect(client.getConfig().enableMetricViewMetadata).to.be.undefined;

    await client.connect({ ...connectOptions, enableMetricViewMetadata: false });

    expect(client.getConfig().enableMetricViewMetadata).to.be.false;
  });

  it('should inject session parameter when enableMetricViewMetadata is true', async () => {
    const { client, thriftClient } = makeStubbedClient();

    await client.connect({ ...connectOptions, enableMetricViewMetadata: true });
    await client.openSession();

    expect(thriftClient.openSessionReq?.configuration).to.have.property(
      'spark.sql.thriftserver.metadata.metricview.enabled',
      'true',
    );
  });

  it('should not inject session parameter when enableMetricViewMetadata is false', async () => {
    const { client, thriftClient } = makeStubbedClient();

    await client.connect({ ...connectOptions, enableMetricViewMetadata: false });
    await client.openSession();

    expect(thriftClient.openSessionReq?.configuration).to.not.have.property(
      'spark.sql.thriftserver.metadata.metricview.enabled',
    );
  });

  it('should not inject session parameter when enableMetricViewMetadata is not set', async () => {
    const { client, thriftClient } = makeStubbedClient();

    await client.connect(connectOptions);
    await client.openSession();

    expect(thriftClient.openSessionReq?.configuration).to.not.have.property(
      'spark.sql.thriftserver.metadata.metricview.enabled',
    );
  });

  it('should preserve user-provided session configuration', async () => {
    const { client, thriftClient } = makeStubbedClient();

    await client.connect({ ...connectOptions, enableMetricViewMetadata: true });
    const userConfig = { QUERY_TAGS: 'team:engineering', ansi_mode: 'true' };
    await client.openSession({ configuration: userConfig });

    expect(thriftClient.openSessionReq?.configuration).to.deep.equal({
      ...userConfig,
      'spark.sql.thriftserver.metadata.metricview.enabled': 'true',
    });
  });

  it('should serialize queryTags dict and set in session configuration', async () => {
    const { client, thriftClient } = makeStubbedClient();

    await client.openSession({
      queryTags: { team: 'data-eng', project: 'etl' },
    });

    expect(thriftClient.openSessionReq?.configuration).to.deep.equal({
      QUERY_TAGS: 'team:data-eng,project:etl',
    });
  });

  it('should let queryTags take precedence over configuration.QUERY_TAGS', async () => {
    const { client, thriftClient } = makeStubbedClient();

    await client.openSession({
      queryTags: { team: 'new-team' },
      configuration: { QUERY_TAGS: 'team:old-team,other:value', ansi_mode: 'true' },
    });

    expect(thriftClient.openSessionReq?.configuration).to.deep.equal({
      QUERY_TAGS: 'team:new-team',
      ansi_mode: 'true',
    });
  });

  it('should remove QUERY_TAGS from configuration when queryTags is empty', async () => {
    const { client, thriftClient } = makeStubbedClient();

    await client.openSession({
      queryTags: {},
      configuration: { QUERY_TAGS: 'team:old-team', ansi_mode: 'true' },
    });

    expect(thriftClient.openSessionReq?.configuration).to.deep.equal({
      ansi_mode: 'true',
    });
  });
});

describe('DBSQLClient feature flag lifecycle', () => {
  const options = {
    ...connectOptions,
    host: 'test.cloud.databricks.com',
    path: '/sql/1.0/warehouses/test?o=123',
    telemetryEnabled: false,
  };
  const contexts = (FeatureFlagCache as any).sharedContexts as Map<string, unknown>;

  beforeEach(() => contexts.clear());
  afterEach(() => {
    sinon.restore();
    contexts.clear();
  });

  for (const oauth of [false, true]) {
    it(`loads flags only when read with telemetry disabled (${oauth ? 'OAuth' : 'PAT'})`, async () => {
      const auth = sinon
        .stub(DatabricksOAuth.prototype, 'authenticate')
        .resolves({ Authorization: 'Bearer oauth-token' });
      const fetch = sinon
        .stub(FeatureFlagCache.prototype as any, 'fetchWithRetry')
        .resolves(new Response(JSON.stringify({ flags: [{ name: 'sampleLimit', value: '42' }] })));
      const connect = sinon.stub(ThriftBackend.prototype, 'connect').resolves();
      sinon.stub(ThriftBackend.prototype, 'close').resolves();
      const clients = [new DBSQLClient(), new DBSQLClient()];
      const oauthOptions: ConnectionOptions = {
        host: options.host,
        path: options.path,
        authType: 'databricks-oauth',
        telemetryEnabled: false,
      };
      await Promise.all(clients.map((client) => client.connect(oauth ? oauthOptions : options)));
      expect(fetch.called).to.be.false;
      await Promise.all(
        clients.map(async (client) => {
          expect(await (client as any).getFeatureFlagCache().getInt32(options.host, 'sampleLimit')).to.equal(42);
          expect(client.getTelemetryStats()).to.be.undefined;
        }),
      );
      expect(connect.callCount).to.equal(2);
      expect(fetch.callCount).to.equal(1);
      const { headers } = fetch.firstCall.args[1];
      expect(headers.Authorization).to.equal(oauth ? 'Bearer oauth-token' : `Bearer ${options.token}`);
      expect(headers['x-databricks-org-id']).to.equal('123');
      expect(auth.callCount).to.equal(oauth ? 1 : 0);
      await clients[0].close();
      expect(contexts.has('workspace:123')).to.be.true;
      await clients[1].close();
      expect(contexts.has('workspace:123')).to.be.false;
    });
  }

  it('continues connecting when the flag GET fails', async () => {
    const fetch = sinon.stub(FeatureFlagCache.prototype as any, 'fetchWithRetry').rejects(new Error('offline'));
    const connect = sinon.stub(ThriftBackend.prototype, 'connect').resolves();
    sinon.stub(ThriftBackend.prototype, 'close').resolves();
    const client = new DBSQLClient();
    await client.connect(options);
    expect(connect.calledOnce).to.be.true;
    expect(fetch.called).to.be.false;
    expect(await (client as any).getFeatureFlagCache().getBoolean(options.host, 'missing')).to.be.false;
    await client.close();
  });

  for (const failingMethod of ['connect', 'close'] as const) {
    it(`releases flags when backend ${failingMethod} fails`, async () => {
      const connect = sinon.stub(ThriftBackend.prototype, 'connect').resolves();
      const close = sinon.stub(ThriftBackend.prototype, 'close').resolves();
      const error = new Error('backend failed');
      (failingMethod === 'connect' ? connect : close).rejects(error);
      const client = new DBSQLClient();
      try {
        await client.connect(options);
        await client.close();
        expect.fail('backend should fail');
      } catch (caught) {
        expect(caught).to.equal(error);
      }
      expect(contexts.has('workspace:123')).to.be.false;
    });
  }
});

describe('DBSQLClient telemetry paths', () => {
  beforeEach(() => {
    sinon.stub(FeatureFlagCache.prototype as any, 'fetchFeatureFlags').resolves(new Map());
  });
  // Reset the process-wide singleton between tests so refcount + cached
  // feature flags from one test don't leak into the next. Mirrors the e2e
  // suite's afterEach pattern but scoped to unit-level state.
  afterEach(() => {
    TelemetryClientProvider.__resetInstanceForTests();
    sinon.restore();
  });

  describe('DATABRICKS_TELEMETRY_DISABLED env-var parser', () => {
    let savedEnv: string | undefined;
    beforeEach(() => {
      savedEnv = process.env.DATABRICKS_TELEMETRY_DISABLED;
    });
    afterEach(() => {
      if (savedEnv === undefined) {
        delete process.env.DATABRICKS_TELEMETRY_DISABLED;
      } else {
        process.env.DATABRICKS_TELEMETRY_DISABLED = savedEnv;
      }
    });

    const recognizedTruthy = ['1', 'true', 'TRUE', 'yes', 'YES', 'on', 'ON', ' true ', 'On'];
    const unrecognized = ['0', 'false', 'no', 'off', 'False', 'OFF'];

    for (const val of recognizedTruthy) {
      it(`DISABLES telemetry when value is '${val}'`, async () => {
        process.env.DATABRICKS_TELEMETRY_DISABLED = val;
        const client = new DBSQLClient();
        // Stub out initializeTelemetry so we can detect it not being called.
        const initSpy = sinon.spy(client as any, 'initializeTelemetry');
        await client.connect(connectOptions);
        expect(initSpy.callCount).to.equal(0);
      });
    }

    for (const val of unrecognized) {
      it(`WARNS and does NOT disable when value is '${val}'`, async () => {
        process.env.DATABRICKS_TELEMETRY_DISABLED = val;
        const client = new DBSQLClient();
        const logger = (client as any).logger as { log: (l: LogLevel, m: string) => void };
        const logSpy = sinon.spy(logger, 'log');
        // Suppress the actual telemetry init network calls by stubbing.
        sinon.stub(client as any, 'initializeTelemetry').resolves();
        await client.connect(connectOptions);
        const warnCalls = logSpy
          .getCalls()
          .filter((c) => c.args[0] === LogLevel.warn && /DATABRICKS_TELEMETRY_DISABLED/.test(c.args[1] as string));
        expect(warnCalls.length, 'expected a warn-level log about ignored env value').to.be.at.least(1);
      });
    }

    it('treats empty / unset env var as no-op (no warn)', async () => {
      delete process.env.DATABRICKS_TELEMETRY_DISABLED;
      const client = new DBSQLClient();
      const logger = (client as any).logger as { log: (l: LogLevel, m: string) => void };
      const logSpy = sinon.spy(logger, 'log');
      sinon.stub(client as any, 'initializeTelemetry').resolves();
      await client.connect(connectOptions);
      const warnCalls = logSpy
        .getCalls()
        .filter((c) => c.args[0] === LogLevel.warn && /DATABRICKS_TELEMETRY_DISABLED/.test(c.args[1] as string));
      expect(warnCalls.length).to.equal(0);
    });

    it('does not initialize Node telemetry on the kernel path', async () => {
      delete process.env.DATABRICKS_TELEMETRY_DISABLED;
      const client = new DBSQLClient();
      const initStub = sinon.stub(client as any, 'initializeTelemetry').resolves();
      // DBSQLClient constructs `new KernelBackend({ context: this })` without
      // injecting a `nativeBinding`, so the KernelBackend constructor calls
      // `getKernelNative()`, which throws where the native `.node` artifact
      // isn't built (e.g. CI). Stub the loader so construction succeeds and the
      // assertion below tests the `!useKernel` telemetry gate rather than the
      // presence of a built kernel artifact.
      sinon.stub(KernelNativeLoader, 'getKernelNative').returns({} as any);
      sinon.stub(KernelBackend.prototype, 'connect').resolves();
      sinon.stub(KernelBackend.prototype, 'close').resolves();

      try {
        await client.connect({ ...connectOptions, telemetryEnabled: true, useKernel: true } as any);

        expect(initStub.callCount).to.equal(0);
        expect(((FeatureFlagCache.prototype as any).fetchFeatureFlags as sinon.SinonStub).called).to.be.false;
      } finally {
        await client.close();
      }
    });
  });

  describe('extractWorkspaceId', () => {
    it('returns the numeric o= param from httpPath', () => {
      const id = (DBSQLClient as any).extractWorkspaceId('/sql/1.0/warehouses/abc?o=12345678901234');
      expect(id).to.equal('12345678901234');
    });

    it('returns undefined when no query string', () => {
      expect((DBSQLClient as any).extractWorkspaceId('/sql/1.0/warehouses/abc')).to.be.undefined;
    });

    it('returns undefined when o= is not numeric', () => {
      expect((DBSQLClient as any).extractWorkspaceId('/sql/1.0/warehouses/abc?o=tenant_xyz')).to.be.undefined;
    });

    it('handles o= as a non-first param', () => {
      expect((DBSQLClient as any).extractWorkspaceId('/sql/1.0/warehouses/abc?foo=bar&o=42&baz=qux')).to.equal('42');
    });

    it('returns undefined when httpPath is unset', () => {
      expect((DBSQLClient as any).extractWorkspaceId(undefined)).to.be.undefined;
    });

    it('returns the numeric workspace id from all-purpose cluster path form', () => {
      expect((DBSQLClient as any).extractWorkspaceId('sql/protocolv1/o/99999999999999/0101-000000-aaaaaaaa')).to.equal(
        '99999999999999',
      );
    });

    it('returns the numeric workspace id from all-purpose cluster path with leading slash', () => {
      expect((DBSQLClient as any).extractWorkspaceId('/sql/protocolv1/o/12345/0101-000000-aaaaaaaa')).to.equal('12345');
    });

    it('returns undefined when all-purpose cluster path has non-numeric workspace segment', () => {
      expect((DBSQLClient as any).extractWorkspaceId('sql/protocolv1/o/tenant_xyz/0101-000000-aaaaaaaa')).to.be
        .undefined;
    });

    it('prefers ?o= query form over /o/ path form when both are present', () => {
      expect((DBSQLClient as any).extractWorkspaceId('sql/protocolv1/o/111/cluster?o=222')).to.equal('222');
    });
  });

  describe('buildCustomHeaders (SPOG)', () => {
    it('injects x-databricks-org-id from ?o= in httpPath', () => {
      const client = new DBSQLClient();
      const headers = (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc?o=12345678901234', undefined);
      expect(headers).to.deep.equal({ 'x-databricks-org-id': '12345678901234' });
    });

    it('returns undefined when no ?o= and no user-supplied customHeaders', () => {
      const client = new DBSQLClient();
      const headers = (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc', undefined);
      expect(headers).to.be.undefined;
    });

    it('preserves user-supplied customHeaders alongside parsed org-id', () => {
      const client = new DBSQLClient();
      const headers = (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc?o=42', { 'x-trace-id': 'tid-001' });
      expect(headers).to.deep.equal({ 'x-trace-id': 'tid-001', 'x-databricks-org-id': '42' });
    });

    it('user-supplied x-databricks-org-id wins over ?o= parsed value (case-insensitive)', () => {
      const client = new DBSQLClient();
      const headers = (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc?o=42', {
        'X-Databricks-Org-Id': '999',
      });
      expect(headers).to.deep.equal({ 'X-Databricks-Org-Id': '999' });
    });

    it('does not inject org-id when ?o= value is non-numeric', () => {
      const client = new DBSQLClient();
      const headers = (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc?o=tenant_xyz', undefined);
      expect(headers).to.be.undefined;
    });

    it('injects x-databricks-org-id from all-purpose cluster path form', () => {
      const client = new DBSQLClient();
      const headers = (client as any).buildCustomHeaders(
        'sql/protocolv1/o/99999999999999/0101-000000-aaaaaaaa',
        undefined,
      );
      expect(headers).to.deep.equal({ 'x-databricks-org-id': '99999999999999' });
    });

    it('logs a warning when workspace ID segment is non-numeric (path form)', () => {
      const client = new DBSQLClient();
      const logSpy = sinon.spy((client as any).logger, 'log');
      try {
        (client as any).buildCustomHeaders('sql/protocolv1/o/tenant_xyz/cluster', undefined);
        const warnCalls = logSpy.getCalls().filter((c) => c.args[0] === LogLevel.warn);
        expect(warnCalls).to.have.lengthOf(1);
        expect(warnCalls[0].args[1]).to.match(/non-numeric workspace ID/);
      } finally {
        logSpy.restore();
      }
    });

    it('logs a warning when ?o= is present but non-numeric', () => {
      const client = new DBSQLClient();
      const logSpy = sinon.spy((client as any).logger, 'log');
      try {
        (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc?o=tenant_xyz', undefined);
        const warnCalls = logSpy.getCalls().filter((c) => c.args[0] === LogLevel.warn);
        expect(warnCalls).to.have.lengthOf(1);
        expect(warnCalls[0].args[1]).to.match(/non-numeric workspace ID/);
      } finally {
        logSpy.restore();
      }
    });

    it('logs a debug line when injecting org-id from httpPath', () => {
      const client = new DBSQLClient();
      const logSpy = sinon.spy((client as any).logger, 'log');
      try {
        (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc?o=42', undefined);
        const injectLog = logSpy
          .getCalls()
          .find((c) => c.args[0] === LogLevel.debug && /injecting x-databricks-org-id=42/.test(String(c.args[1])));
        expect(injectLog, 'expected SPOG inject debug log').to.exist;
      } finally {
        logSpy.restore();
      }
    });

    it('logs a debug line when caller supplies x-databricks-org-id', () => {
      const client = new DBSQLClient();
      const logSpy = sinon.spy((client as any).logger, 'log');
      try {
        (client as any).buildCustomHeaders('/sql/1.0/warehouses/abc?o=42', { 'x-databricks-org-id': '999' });
        const callerLog = logSpy
          .getCalls()
          .find((c) => c.args[0] === LogLevel.debug && /supplied by caller/.test(String(c.args[1])));
        expect(callerLog, 'expected SPOG caller-supplied debug log').to.exist;
      } finally {
        logSpy.restore();
      }
    });
  });

  describe('telemetry refcount on reconnect', () => {
    it('releases the prior refcount when connect() is called twice', async () => {
      const client = new DBSQLClient();
      // Stub out feature-flag fetch to return true so the telemetry path runs.
      sinon.stub(FeatureFlagCache.prototype, 'getBoolean').resolves(true);
      const releaseSpy = sinon.spy(TelemetryClientProvider.prototype, 'releaseClient');
      const releaseFlagsSpy = sinon.spy(FeatureFlagCache.prototype, 'releaseContext');

      await client.connect(connectOptions);
      // Sanity: refcount on host should be 1 after first connect.
      expect(TelemetryClientProvider.getInstance().getRefCount(connectOptions.host)).to.equal(1);

      // Second connect to a different host should release the prior refcount.
      await client.connect({ ...connectOptions, host: '127.0.0.2' });
      expect(releaseSpy.called, 'releaseClient should fire on reconnect').to.be.true;
      expect(releaseFlagsSpy.calledWith(connectOptions.host)).to.be.true;
      // The old host should have decremented to 0 (closed and removed).
      expect(TelemetryClientProvider.getInstance().getRefCount(connectOptions.host)).to.equal(0);

      await client.close();
      expect(releaseFlagsSpy.callCount).to.equal(2);
    });
  });

  describe('telemetry refcount release path on init failure', () => {
    it('releases refcount when feature flag fetch throws', async () => {
      const client = new DBSQLClient();
      sinon.stub(FeatureFlagCache.prototype, 'getBoolean').rejects(new Error('boom'));
      const releaseSpy = sinon.spy(TelemetryClientProvider.prototype, 'releaseClient');

      await client.connect(connectOptions);

      // The init failure should release the refcount it just acquired so the
      // per-host TelemetryClient doesn't leak its flush timer for the
      // lifetime of the process.
      expect(releaseSpy.called, 'releaseClient should run on init failure').to.be.true;
      expect(TelemetryClientProvider.getInstance().getRefCount(connectOptions.host)).to.equal(0);
    });
  });

  describe('CONNECTION_OPEN driverConfig de-duplication (F15)', () => {
    it('ships driverConfig on the first openSession only', async () => {
      const client = new DBSQLClient();
      const thriftClient = new ThriftClientStub();
      sinon.stub(client, 'getClient').returns(Promise.resolve(thriftClient));
      // Need a working emitter so we can spy on emitConnectionOpen.
      sinon.stub(FeatureFlagCache.prototype, 'getBoolean').resolves(true);

      const emitSpy = sinon.spy(TelemetryEventEmitter.prototype, 'emitConnectionOpen');

      await client.connect(connectOptions);
      await client.openSession();
      await client.openSession();
      await client.openSession();

      // 3 sessions → 3 emitConnectionOpen calls, but only the first one
      // should carry a non-undefined driverConfig blob.
      const calls = emitSpy.getCalls();
      expect(calls.length, 'three openSession should emit three CONNECTION_OPEN events').to.equal(3);
      expect(calls[0].args[0].driverConfig, 'first session ships full driverConfig').to.not.be.undefined;
      expect(calls[1].args[0].driverConfig, 'second session omits driverConfig').to.be.undefined;
      expect(calls[2].args[0].driverConfig, 'third session omits driverConfig').to.be.undefined;

      await client.close();
    });
  });

  describe('getTelemetryStats', () => {
    it('returns undefined when telemetry is disabled', async () => {
      const client = new DBSQLClient();
      await client.connect({ ...connectOptions, telemetryEnabled: false });
      expect(client.getTelemetryStats()).to.be.undefined;
    });

    it('returns a populated snapshot when telemetry is enabled', async () => {
      const client = new DBSQLClient();
      sinon.stub(FeatureFlagCache.prototype, 'getBoolean').resolves(true);
      await client.connect(connectOptions);
      const stats = client.getTelemetryStats();
      expect(stats, 'stats should be populated when telemetry is on').to.not.be.undefined;
      expect(stats!.host).to.equal(connectOptions.host);
      expect(stats!.pendingMetricsCount).to.be.a('number');
      expect(stats!.droppedMetrics).to.be.a('number');
      expect(stats!.evictedStatements).to.be.a('number');
      expect(stats!.circuitBreakerState).to.be.oneOf(['CLOSED', 'OPEN', 'HALF_OPEN']);
      await client.close();
    });
  });
});
