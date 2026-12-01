import { expect } from 'chai';
import http from 'http';
import https from 'https';
import { AddressInfo } from 'net';
import { buildKernelConnectionOptions } from '../../../lib/kernel/KernelAuth';
import { KernelConnection, KernelConnectionOptions, tryGetKernelNative } from '../../../lib/kernel/KernelNativeLoader';
import createLocalhostCertificate from '../.stubs/localhostCertificate';

describe('kernel native binding — custom connection port', function ports() {
  const binding = tryGetKernelNative();
  if (!binding) {
    this.pending = true;
    it.skip('kernel native binding not available on this platform');
    return;
  }

  for (const useHttps of [false, true]) {
    it(`opens and closes a session over ${useHttps ? 'HTTPS' : 'HTTP'} on the supplied port`, async function port() {
      this.timeout(5000);
      const certificate = useHttps ? createLocalhostCertificate() : undefined;
      if (useHttps && !certificate) {
        this.skip();
      }

      const requests: Array<{ method?: string; url?: string }> = [];
      const sessionsPath = '/api/2.0/sql/warehouses/test/sessions';
      const handler: http.RequestListener = (req, res) => {
        requests.push({ method: req.method, url: req.url });
        req.resume();
        res.setHeader('Content-Type', 'application/json');
        if (req.method === 'POST' && req.url === sessionsPath) {
          res.end(JSON.stringify({ session_id: 'test-session' }));
        } else if (req.method === 'DELETE' && req.url?.includes('/test-session')) {
          res.end('{}');
        } else {
          res.writeHead(404);
          res.end('{}');
        }
      };
      const server = certificate ? https.createServer(certificate, handler) : http.createServer(handler);
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      const listenPort = (server.address() as AddressInfo).port;
      let connection: KernelConnection | undefined;
      try {
        connection = await binding.openSession({
          ...buildKernelConnectionOptions({
            host: '127.0.0.1',
            port: listenPort,
            https: useHttps,
            path: '/sql/1.0/warehouses/test',
            token: 'local-test-token',
            ...(certificate ? { checkServerCertificate: false } : {}),
          }),
          retryMaxAttempts: 1,
          retryOverallTimeoutSecs: 1,
          telemetryEnabled: false,
        } as KernelConnectionOptions);
        expect(connection.sessionId).to.equal('test-session');
        await connection.close();
        connection = undefined;
        expect(requests).to.deep.include({ method: 'POST', url: sessionsPath });
        expect(requests.find((request) => request.method === 'DELETE')?.url).to.include('/test-session');
      } finally {
        try {
          await connection?.close();
        } finally {
          await new Promise<void>((resolve) => {
            server.close(() => resolve());
            server.closeAllConnections();
          });
        }
      }
    });
  }
});
