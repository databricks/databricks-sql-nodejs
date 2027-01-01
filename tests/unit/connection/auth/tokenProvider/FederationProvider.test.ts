import { expect } from 'chai';
import http from 'http';
import sinon from 'sinon';
import type nodeFetch from 'node-fetch';
import FederationProvider, {
  setFederationFetchForTest,
} from '../../../../../lib/connection/auth/tokenProvider/FederationProvider';
import ITokenProvider from '../../../../../lib/connection/auth/tokenProvider/ITokenProvider';
import Token from '../../../../../lib/connection/auth/tokenProvider/Token';

function createJWT(payload: Record<string, unknown>): string {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64');
  const body = Buffer.from(JSON.stringify(payload)).toString('base64');
  return `${header}.${body}.signature`;
}

class MockTokenProvider implements ITokenProvider {
  public tokenToReturn: Token;

  constructor(accessToken: string) {
    this.tokenToReturn = new Token(accessToken);
  }

  async getToken(): Promise<Token> {
    return this.tokenToReturn;
  }

  getName(): string {
    return 'MockTokenProvider';
  }
}

describe('FederationProvider', () => {
  describe('getToken', () => {
    it('should pass through token if issuer matches Databricks host', async () => {
      const jwt = createJWT({ iss: 'https://my-workspace.cloud.databricks.com' });
      const baseProvider = new MockTokenProvider(jwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const token = await federationProvider.getToken();

      expect(token.accessToken).to.equal(jwt);
    });

    it('should pass through non-JWT tokens', async () => {
      const baseProvider = new MockTokenProvider('not-a-jwt-token');
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const token = await federationProvider.getToken();

      expect(token.accessToken).to.equal('not-a-jwt-token');
    });

    it('should pass through token when issuer matches (case insensitive)', async () => {
      const jwt = createJWT({ iss: 'https://MY-WORKSPACE.CLOUD.DATABRICKS.COM' });
      const baseProvider = new MockTokenProvider(jwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const token = await federationProvider.getToken();

      expect(token.accessToken).to.equal(jwt);
    });

    it('should pass through token when issuer matches (ignoring port)', async () => {
      const jwt = createJWT({ iss: 'https://my-workspace.cloud.databricks.com:443' });
      const baseProvider = new MockTokenProvider(jwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const token = await federationProvider.getToken();

      expect(token.accessToken).to.equal(jwt);
    });
  });

  describe('exchange path', () => {
    // These tests exercise the federation HTTP exchange — the branch
    // taken when the source JWT's issuer doesn't match the Databricks
    // host. The branch contains the AbortController + node-fetch shim
    // typing fix; without coverage here a regression in those mechanics
    // would only surface in production.

    afterEach(() => {
      setFederationFetchForTest(); // restore real node-fetch
    });

    // Helper: build a fake node-fetch Response.
    function buildFakeResponse(opts: {
      ok: boolean;
      status?: number;
      statusText?: string;
      body?: unknown;
      text?: string;
    }): nodeFetch.Response {
      return {
        ok: opts.ok,
        status: opts.status ?? (opts.ok ? 200 : 500),
        statusText: opts.statusText ?? '',
        json: async () => opts.body,
        text: async () => opts.text ?? '',
      } as unknown as nodeFetch.Response;
    }

    it('should exchange foreign-issued JWT for a Databricks token', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>().resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-databricks-token', token_type: 'Bearer', expires_in: 3600 },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token = await federationProvider.getToken();

      expect(token.accessToken).to.equal('exchanged-databricks-token');
      expect(fetchStub.calledOnce).to.be.true;

      // The exchange must POST to the Databricks /oidc/v1/token endpoint.
      const [url, init] = fetchStub.firstCall.args;
      expect(String(url)).to.include('my-workspace.cloud.databricks.com');
      expect(String(url)).to.include('/oidc/v1/token');
      expect(init!.method).to.equal('POST');

      // Verify the signal propagates an AbortSignal — this is the cast
      // site that TS 5 type-strictness caught. Runtime-wise it must
      // still be a real AbortSignal-shaped object.
      const passedSignal = init!.signal as unknown as AbortSignal;
      expect(passedSignal, 'fetch init.signal must be set').to.exist;
      expect(typeof passedSignal.aborted, 'signal.aborted must be a boolean').to.equal('boolean');
      expect(passedSignal.aborted).to.be.false;
    });

    it('should send the exchange through the agent from getAgent', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const agent = new http.Agent();
      const getAgent = sinon.stub().resolves(agent);
      const federationProvider = new FederationProvider(
        new MockTokenProvider(foreignJwt),
        'my-workspace.cloud.databricks.com',
        { getAgent },
      );

      const fetchStub = sinon
        .stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>()
        .resolves(buildFakeResponse({ ok: true, body: { access_token: 'exchanged-databricks-token' } }));
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      await federationProvider.getToken();

      expect(getAgent.calledOnceWithExactly('https://my-workspace.cloud.databricks.com/oidc/v1/token')).to.be.true;
      expect(fetchStub.firstCall.args[1]!.agent).to.equal(agent);
    });

    it('should propagate abort from the controller to the signal observed by fetch', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com', {
        returnOriginalTokenOnFailure: false,
      });

      // Capture the signal so we can assert it implements the standard
      // AbortSignal contract. Resolve immediately with success to avoid
      // the 30s real-timeout path; the point is that the signal is wired
      // up, not to exercise the abort end-to-end.
      let capturedSignal: AbortSignal | undefined;
      const fetchStub = sinon
        .stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>()
        .callsFake(async (_url, init) => {
          capturedSignal = init!.signal as unknown as AbortSignal;
          return buildFakeResponse({
            ok: true,
            body: { access_token: 'tok', token_type: 'Bearer', expires_in: 3600 },
          });
        });
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      await federationProvider.getToken();

      expect(capturedSignal, 'signal must reach fetch').to.exist;
      // The signal must implement the standard AbortSignal contract.
      expect(typeof capturedSignal!.aborted).to.equal('boolean');
      expect(typeof capturedSignal!.addEventListener).to.equal('function');
    });

    it('should fall back to original token when exchange fails (returnOriginalTokenOnFailure default)', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const fetchStub = sinon
        .stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>()
        .resolves(buildFakeResponse({ ok: false, status: 400, statusText: 'Bad Request', text: 'invalid_grant' }));
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token = await federationProvider.getToken();

      // Default behavior is to fall back to the original token on failure.
      // Retries kick in for 5xx; 400 is non-retryable so this should fail
      // fast on the first attempt.
      expect(token.accessToken).to.equal(foreignJwt);
    });
  });

  describe('caching', () => {
    let clock: sinon.SinonFakeTimers;

    beforeEach(() => {
      clock = sinon.useFakeTimers(Date.now());
    });

    afterEach(() => {
      clock.restore();
      setFederationFetchForTest(); // restore real node-fetch
    });

    // Same fake-response helper as the 'exchange path' block above.
    function buildFakeResponse(opts: {
      ok: boolean;
      status?: number;
      statusText?: string;
      body?: unknown;
      text?: string;
    }): nodeFetch.Response {
      return {
        ok: opts.ok,
        status: opts.status ?? (opts.ok ? 200 : 500),
        statusText: opts.statusText ?? '',
        json: async () => opts.body,
        text: async () => opts.text ?? '',
      } as unknown as nodeFetch.Response;
    }

    function stubExchangedTokens(tokens: string[], expiresIn = 3600): sinon.SinonStub {
      let call = 0;
      const stub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      stub.callsFake(async () => {
        const accessToken = tokens[Math.min(call, tokens.length - 1)];
        call += 1;
        return buildFakeResponse({
          ok: true,
          body: { access_token: accessToken, token_type: 'Bearer', expires_in: expiresIn },
        });
      });
      return stub;
    }

    it('should reuse the exchanged token on repeated calls', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = stubExchangedTokens(['exchanged-1']);
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token1 = await federationProvider.getToken();
      const token2 = await federationProvider.getToken();
      const token3 = await federationProvider.getToken();

      expect(fetchStub.callCount).to.equal(1); // One exchange for all calls
      expect(token1.accessToken).to.equal('exchanged-1');
      expect(token2).to.equal(token1);
      expect(token3).to.equal(token1);
    });

    it('should re-exchange when the subject token changes', async () => {
      const foreignJwt1 = createJWT({ iss: 'https://idp.example.com', sub: 'a' });
      const foreignJwt2 = createJWT({ iss: 'https://idp.example.com', sub: 'b' });
      const baseProvider = new MockTokenProvider(foreignJwt1);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = stubExchangedTokens(['exchanged-1', 'exchanged-2']);
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token1 = await federationProvider.getToken();
      expect(token1.accessToken).to.equal('exchanged-1');

      baseProvider.tokenToReturn = new Token(foreignJwt2);
      const token2 = await federationProvider.getToken();

      expect(fetchStub.callCount).to.equal(2);
      expect(token2.accessToken).to.equal('exchanged-2');
      // The second exchange must use the new subject token.
      const secondBody = fetchStub.secondCall.args[1]!.body as string;
      expect(secondBody).to.contain(encodeURIComponent(foreignJwt2));
    });

    it('should not re-exchange while the exchanged token is outside the refresh threshold', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com', {
        refreshThresholdMs: 5 * 60 * 1000,
      });
      const fetchStub = stubExchangedTokens(['exchanged-1']);
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      await federationProvider.getToken();
      clock.tick(4 * 60 * 1000); // Still 6 minutes until expiry
      await federationProvider.getToken();

      expect(fetchStub.callCount).to.equal(1);
    });

    it('should re-exchange when the exchanged token nears expiry', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com', {
        refreshThresholdMs: 5 * 60 * 1000,
      });
      // 10-minute lifetime so the 5-minute threshold is reachable in the test.
      const fetchStub = stubExchangedTokens(['exchanged-1', 'exchanged-2'], 10 * 60);
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token1 = await federationProvider.getToken();
      expect(token1.accessToken).to.equal('exchanged-1');

      clock.tick(6 * 60 * 1000); // Now within the 5-minute refresh threshold
      const token2 = await federationProvider.getToken();

      expect(fetchStub.callCount).to.equal(2);
      expect(token2.accessToken).to.equal('exchanged-2');
    });

    it('should coalesce concurrent calls into a single exchange', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      let resolveFetch: ((response: nodeFetch.Response) => void) | undefined;
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      fetchStub.callsFake(
        () =>
          new Promise<nodeFetch.Response>((resolve) => {
            resolveFetch = resolve;
          }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const promise1 = federationProvider.getToken();
      const promise2 = federationProvider.getToken();
      const promise3 = federationProvider.getToken();

      // Let the microtask chain reach the fetch stub before resolving it.
      for (let i = 0; i < 10 && !resolveFetch; i += 1) {
        await clock.tickAsync(0);
      }

      resolveFetch!(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-concurrent', token_type: 'Bearer', expires_in: 3600 },
        }),
      );

      const [token1, token2, token3] = await Promise.all([promise1, promise2, promise3]);

      expect(fetchStub.callCount).to.equal(1);
      expect(token1.accessToken).to.equal('exchanged-concurrent');
      expect(token2.accessToken).to.equal('exchanged-concurrent');
      expect(token3.accessToken).to.equal('exchanged-concurrent');
    });

    it('should keep a newer subject exchange intact when an older one settles late', async () => {
      const jwtA = createJWT({ iss: 'https://idp.example.com', sub: 'a' });
      const jwtB = createJWT({ iss: 'https://idp.example.com', sub: 'b' });
      const baseProvider = new MockTokenProvider(jwtA);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const resolvers: Array<(response: nodeFetch.Response) => void> = [];
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      fetchStub.callsFake(
        () =>
          new Promise<nodeFetch.Response>((resolve) => {
            resolvers.push(resolve);
          }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      // Start an exchange for subject A, then switch the subject to B and
      // start a second exchange while A is still in flight.
      const promiseA = federationProvider.getToken();
      baseProvider.tokenToReturn = new Token(jwtB);
      const promiseB = federationProvider.getToken();

      // Let the microtask chain reach the fetch stub for both exchanges.
      for (let i = 0; i < 10 && resolvers.length < 2; i += 1) {
        await clock.tickAsync(0);
      }
      expect(resolvers.length).to.equal(2);

      // Settle B first, then A: if the cache-write guard were missing, A's
      // stale write would land last and evict B's entry, and the final B call
      // would re-exchange instead of hitting the cache.
      resolvers[1](
        buildFakeResponse({ ok: true, body: { access_token: 'exchanged-b', token_type: 'Bearer', expires_in: 3600 } }),
      );
      resolvers[0](
        buildFakeResponse({ ok: true, body: { access_token: 'exchanged-a', token_type: 'Bearer', expires_in: 3600 } }),
      );

      expect((await promiseA).accessToken).to.equal('exchanged-a');
      expect((await promiseB).accessToken).to.equal('exchanged-b');
      expect(fetchStub.callCount).to.equal(2);

      // A's late settlement must not have evicted B's cached entry: the next
      // B call reuses the cache.
      const tokenB = await federationProvider.getToken();
      expect(fetchStub.callCount).to.equal(2);
      expect(tokenB.accessToken).to.equal('exchanged-b');
    });

    it('should let later callers join the in-flight exchange when an older one settles first', async () => {
      const jwtA = createJWT({ iss: 'https://idp.example.com', sub: 'a' });
      const jwtB = createJWT({ iss: 'https://idp.example.com', sub: 'b' });
      const baseProvider = new MockTokenProvider(jwtA);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const resolvers: Array<(response: nodeFetch.Response) => void> = [];
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      fetchStub.callsFake(
        () =>
          new Promise<nodeFetch.Response>((resolve) => {
            resolvers.push(resolve);
          }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      // Start an exchange for subject A, then switch the subject to B and
      // start a second exchange while A is still in flight.
      const promiseA = federationProvider.getToken();
      baseProvider.tokenToReturn = new Token(jwtB);
      const promiseB = federationProvider.getToken();

      // Let the microtask chain reach the fetch stub for both exchanges.
      for (let i = 0; i < 10 && resolvers.length < 2; i += 1) {
        await clock.tickAsync(0);
      }
      expect(resolvers.length).to.equal(2);

      // Settle A while B's exchange is still in flight, and let A's settlement
      // (including its cleanup) fully run before the next call.
      resolvers[0](
        buildFakeResponse({ ok: true, body: { access_token: 'exchanged-a', token_type: 'Bearer', expires_in: 3600 } }),
      );
      await clock.tickAsync(0);

      // A's settlement must not clear B's in-flight reference: a later B call
      // joins the existing exchange instead of starting a duplicate.
      const promiseB2 = federationProvider.getToken();
      await clock.tickAsync(0);

      resolvers[1](
        buildFakeResponse({ ok: true, body: { access_token: 'exchanged-b', token_type: 'Bearer', expires_in: 3600 } }),
      );

      expect((await promiseA).accessToken).to.equal('exchanged-a');
      expect((await promiseB).accessToken).to.equal('exchanged-b');
      expect((await promiseB2).accessToken).to.equal('exchanged-b');
      expect(fetchStub.callCount).to.equal(2);
    });

    it('should cache the fallback after a failed exchange and not re-attempt immediately', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = sinon
        .stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>()
        .resolves(buildFakeResponse({ ok: false, status: 400, statusText: 'Bad Request', text: 'invalid_grant' }));
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      // First call falls back to the original token.
      const token1 = await federationProvider.getToken();
      expect(token1.accessToken).to.equal(foreignJwt);
      expect(fetchStub.callCount).to.equal(1);

      // The refusal is cached: the second call makes no new exchange.
      const token2 = await federationProvider.getToken();
      expect(token2.accessToken).to.equal(foreignJwt);
      expect(fetchStub.callCount).to.equal(1);
    });

    it('should re-attempt the exchange after the fallback retry interval', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      fetchStub
        .onFirstCall()
        .resolves(buildFakeResponse({ ok: false, status: 400, statusText: 'Bad Request', text: 'invalid_grant' }));
      fetchStub.onSecondCall().resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-later', token_type: 'Bearer', expires_in: 3600 },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token1 = await federationProvider.getToken();
      expect(token1.accessToken).to.equal(foreignJwt);
      expect(fetchStub.callCount).to.equal(1);

      // Just before the 5-minute retry interval the fallback is still cached.
      clock.tick(4 * 60 * 1000);
      const token2 = await federationProvider.getToken();
      expect(token2.accessToken).to.equal(foreignJwt);
      expect(fetchStub.callCount).to.equal(1);

      // At the interval the exchange is re-attempted and succeeds.
      clock.tick(1 * 60 * 1000);
      const token3 = await federationProvider.getToken();
      expect(fetchStub.callCount).to.equal(2);
      expect(token3.accessToken).to.equal('exchanged-later');
    });

    it('should re-attempt the exchange 30 seconds after a transient failure', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      // The first attempt and its three in-request retries all fail with 503.
      fetchStub.resolves(buildFakeResponse({ ok: false, status: 503, statusText: 'Service Unavailable' }));
      fetchStub.onCall(4).resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-after-outage', token_type: 'Bearer', expires_in: 3600 },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const pending = federationProvider.getToken();
      await clock.tickAsync(7 * 1000); // in-request backoff: 1s + 2s + 4s
      expect((await pending).accessToken).to.equal(foreignJwt);
      expect(fetchStub.callCount).to.equal(4);

      // Within 30 seconds the fallback is served without a new attempt.
      clock.tick(29 * 1000);
      expect((await federationProvider.getToken()).accessToken).to.equal(foreignJwt);
      expect(fetchStub.callCount).to.equal(4);

      // After 30 seconds, not 5 minutes, the exchange is attempted again.
      clock.tick(1 * 1000);
      expect((await federationProvider.getToken()).accessToken).to.equal('exchanged-after-outage');
      expect(fetchStub.callCount).to.equal(5);
    });

    it('should keep a still-valid exchanged token when its refresh fails', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      const exchanged = (accessToken: string) =>
        buildFakeResponse({ ok: true, body: { access_token: accessToken, token_type: 'Bearer', expires_in: 600 } });
      fetchStub.onFirstCall().resolves(exchanged('exchanged-1'));
      fetchStub
        .onSecondCall()
        .resolves(buildFakeResponse({ ok: false, status: 400, statusText: 'Bad Request', text: 'invalid_grant' }));
      fetchStub.onThirdCall().resolves(exchanged('exchanged-2'));
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      expect((await federationProvider.getToken()).accessToken).to.equal('exchanged-1');

      // Inside the refresh threshold the refresh is attempted and fails. The
      // exchanged token has 4 minutes left, so it is served, not the original.
      clock.tick(6 * 60 * 1000);
      expect((await federationProvider.getToken()).accessToken).to.equal('exchanged-1');
      expect(fetchStub.callCount).to.equal(2);

      // The failed refresh is not re-attempted on every call.
      clock.tick(3 * 60 * 1000);
      expect((await federationProvider.getToken()).accessToken).to.equal('exchanged-1');
      expect(fetchStub.callCount).to.equal(2);

      // Once the exchanged token expires, the exchange is attempted again.
      clock.tick(1 * 60 * 1000);
      expect((await federationProvider.getToken()).accessToken).to.equal('exchanged-2');
      expect(fetchStub.callCount).to.equal(3);
    });

    it('should re-attempt the exchange when the subject token changes after a fallback', async () => {
      const foreignJwt1 = createJWT({ iss: 'https://idp.example.com', sub: 'a' });
      const foreignJwt2 = createJWT({ iss: 'https://idp.example.com', sub: 'b' });
      const baseProvider = new MockTokenProvider(foreignJwt1);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      fetchStub
        .onFirstCall()
        .resolves(buildFakeResponse({ ok: false, status: 400, statusText: 'Bad Request', text: 'invalid_grant' }));
      fetchStub.onSecondCall().resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-b', token_type: 'Bearer', expires_in: 3600 },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token1 = await federationProvider.getToken();
      expect(token1.accessToken).to.equal(foreignJwt1);
      expect(fetchStub.callCount).to.equal(1);

      // A changed subject token bypasses the fallback cache and re-attempts.
      baseProvider.tokenToReturn = new Token(foreignJwt2);
      const token2 = await federationProvider.getToken();
      expect(fetchStub.callCount).to.equal(2);
      expect(token2.accessToken).to.equal('exchanged-b');
      const secondBody = fetchStub.secondCall.args[1]!.body as string;
      expect(secondBody).to.contain(encodeURIComponent(foreignJwt2));
    });

    it('should prefer a successful exchange over a cached fallback', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      fetchStub
        .onFirstCall()
        .resolves(buildFakeResponse({ ok: false, status: 400, statusText: 'Bad Request', text: 'invalid_grant' }));
      fetchStub.onSecondCall().resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-after-failure', token_type: 'Bearer', expires_in: 3600 },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token1 = await federationProvider.getToken();
      expect(token1.accessToken).to.equal(foreignJwt);
      expect(fetchStub.callCount).to.equal(1);

      // After the retry interval the exchange succeeds.
      clock.tick(5 * 60 * 1000);
      const token2 = await federationProvider.getToken();
      expect(fetchStub.callCount).to.equal(2);
      expect(token2.accessToken).to.equal('exchanged-after-failure');

      // The success replaced the fallback: the next call uses the exchanged cache.
      const token3 = await federationProvider.getToken();
      expect(fetchStub.callCount).to.equal(2);
      expect(token3.accessToken).to.equal('exchanged-after-failure');
    });

    it('should reject and retry on the next call when returnOriginalTokenOnFailure is false', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com', {
        returnOriginalTokenOnFailure: false,
      });
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>();
      fetchStub
        .onFirstCall()
        .resolves(buildFakeResponse({ ok: false, status: 400, statusText: 'Bad Request', text: 'invalid_grant' }));
      fetchStub.onSecondCall().resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-later', token_type: 'Bearer', expires_in: 3600 },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      let firstError: Error | undefined;
      try {
        await federationProvider.getToken();
      } catch (error) {
        firstError = error as Error;
      }
      expect(firstError, 'first call must reject').to.exist;
      expect(firstError!.message).to.contain('400');
      expect(fetchStub.callCount).to.equal(1);

      // The failure must not be cached or poison later calls: the second
      // call re-attempts the exchange and succeeds.
      const token2 = await federationProvider.getToken();
      expect(fetchStub.callCount).to.equal(2);
      expect(token2.accessToken).to.equal('exchanged-later');
    });

    it('should assume a default TTL when the response has no expires_in', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      // 'exchanged-no-expiry' is not a JWT, so there is no exp claim either;
      // the default 1-hour TTL applies.
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>().resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: 'exchanged-no-expiry', token_type: 'Bearer' },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token = await federationProvider.getToken();

      expect(token.expiresAt).to.exist;
      expect(token.expiresAt!.getTime() - Date.now()).to.equal(60 * 60 * 1000);

      // And it is still cached until the threshold.
      await federationProvider.getToken();
      expect(fetchStub.callCount).to.equal(1);
    });

    it('should fall back to the exchanged JWT exp claim when the response has no expires_in', async () => {
      const foreignJwt = createJWT({ iss: 'https://idp.example.com' });
      const baseProvider = new MockTokenProvider(foreignJwt);
      const federationProvider = new FederationProvider(baseProvider, 'my-workspace.cloud.databricks.com');

      const expSeconds = Math.floor(Date.now() / 1000) + 45 * 60;
      const exchangedJwt = createJWT({ iss: 'https://my-workspace.cloud.databricks.com', exp: expSeconds });
      const fetchStub = sinon.stub<Parameters<typeof nodeFetch>, ReturnType<typeof nodeFetch>>().resolves(
        buildFakeResponse({
          ok: true,
          body: { access_token: exchangedJwt, token_type: 'Bearer' },
        }),
      );
      setFederationFetchForTest(fetchStub as unknown as typeof nodeFetch);

      const token = await federationProvider.getToken();

      expect(token.expiresAt).to.exist;
      expect(token.expiresAt!.getTime()).to.equal(expSeconds * 1000);
    });
  });

  describe('getName', () => {
    it('should return wrapped name', () => {
      const baseProvider = new MockTokenProvider('token');
      const federationProvider = new FederationProvider(baseProvider, 'host.com');

      expect(federationProvider.getName()).to.equal('federated[MockTokenProvider]');
    });
  });
});
