import http from 'http';
import nodeFetch from 'node-fetch';
import { DEFAULT_REFRESH_THRESHOLD_MS } from './CachedTokenProvider';
import ITokenProvider from './ITokenProvider';
import Token from './Token';
import { getJWTIssuer, isSameHost } from './utils';

// Indirection so tests can swap the fetch implementation without
// patching the import system. Default is node-fetch.
let fetchImpl: typeof nodeFetch = nodeFetch;

/** Test-only: replace the fetch implementation. Called with no arg, restores node-fetch. */
export function setFederationFetchForTest(fn?: typeof nodeFetch): void {
  fetchImpl = fn ?? nodeFetch;
}

/**
 * Token exchange endpoint path for Databricks OIDC.
 */
const TOKEN_EXCHANGE_ENDPOINT = '/oidc/v1/token';

/**
 * Grant type for RFC 8693 token exchange.
 */
const TOKEN_EXCHANGE_GRANT_TYPE = 'urn:ietf:params:oauth:grant-type:token-exchange';

/**
 * Subject token type for JWT tokens.
 */
const SUBJECT_TOKEN_TYPE = 'urn:ietf:params:oauth:token-type:jwt';

/**
 * Default scope for SQL operations.
 */
const DEFAULT_SCOPE = 'sql';

/**
 * Lifetime assumed for an exchanged token when neither `expires_in` nor a JWT
 * `exp` claim is available (1 hour). Mirrors the Python driver's default.
 */
const DEFAULT_EXCHANGED_TOKEN_TTL_MS = 60 * 60 * 1000;

/**
 * Timeout for token exchange requests in milliseconds.
 */
const REQUEST_TIMEOUT_MS = 30000;

/**
 * Maximum number of retry attempts for transient errors.
 */
const MAX_RETRY_ATTEMPTS = 3;

/**
 * Base delay in milliseconds for exponential backoff.
 */
const RETRY_BASE_DELAY_MS = 1000;

/**
 * HTTP status codes that are considered retryable.
 */
const RETRYABLE_STATUS_CODES = new Set([429, 500, 502, 503, 504]);

/**
 * Error class for token exchange failures that includes the HTTP status code.
 */
class TokenExchangeError extends Error {
  readonly statusCode: number;

  constructor(message: string, statusCode: number) {
    super(message);
    this.name = 'TokenExchangeError';
    this.statusCode = statusCode;
  }
}

/**
 * A token provider that wraps another provider with automatic token federation.
 * When the base provider returns a token from a different issuer, this provider
 * exchanges it for a Databricks-compatible token using RFC 8693.
 *
 * The exchanged token is cached and reused while the subject token is unchanged
 * and the exchanged token is not near expiry, so repeated calls do not trigger
 * a network exchange every time.
 */
export default class FederationProvider implements ITokenProvider {
  private readonly baseProvider: ITokenProvider;

  private readonly databricksHost: string;

  private readonly clientId?: string;

  private readonly returnOriginalTokenOnFailure: boolean;

  private readonly refreshThresholdMs: number;

  private readonly getAgent?: (url: string) => Promise<http.Agent | undefined>;

  /** The last successful exchange result, keyed by the subject token it was exchanged from. */
  private cachedExchange: { subjectToken: string; token: Token } | null = null;

  /** In-flight exchange, shared by concurrent callers for the same subject token. */
  private exchangePromise: Promise<Token> | null = null;

  private exchangeSubjectToken: string | null = null;

  /**
   * Creates a new FederationProvider.
   * @param baseProvider - The underlying token provider
   * @param databricksHost - The Databricks workspace host URL
   * @param options - Optional configuration
   * @param options.clientId - Client ID for M2M/service principal federation
   * @param options.returnOriginalTokenOnFailure - Return original token if exchange fails (default: true)
   * @param options.refreshThresholdMs - Re-exchange tokens this many ms before expiry (default: 5 minutes)
   * @param options.getAgent - Agent for the exchange request, so the connection's proxy and TLS options apply
   */
  constructor(
    baseProvider: ITokenProvider,
    databricksHost: string,
    options?: {
      clientId?: string;
      returnOriginalTokenOnFailure?: boolean;
      refreshThresholdMs?: number;
      getAgent?: (url: string) => Promise<http.Agent | undefined>;
    },
  ) {
    this.baseProvider = baseProvider;
    this.databricksHost = databricksHost;
    this.clientId = options?.clientId;
    this.returnOriginalTokenOnFailure = options?.returnOriginalTokenOnFailure ?? true;
    this.refreshThresholdMs = options?.refreshThresholdMs ?? DEFAULT_REFRESH_THRESHOLD_MS;
    this.getAgent = options?.getAgent;
  }

  async getToken(): Promise<Token> {
    const token = await this.baseProvider.getToken();

    // Check if token needs exchange
    if (!this.needsTokenExchange(token)) {
      return token;
    }

    // Reuse the cached exchange while the subject token is unchanged and the
    // exchanged token is not near expiry.
    const cached = this.getCachedExchange(token.accessToken);
    if (cached) {
      return cached;
    }

    // Coalesce concurrent callers so one subject token triggers a single
    // exchange. A rejected in-flight promise is cleared, so later calls retry.
    if (this.exchangePromise && this.exchangeSubjectToken === token.accessToken) {
      return this.exchangePromise;
    }

    const exchange = this.exchangeAndCache(token);
    const tracked = exchange.finally(() => {
      // Clear only our own reference: a newer exchange (e.g. started for a
      // different subject token while this one was in flight) may already be
      // tracked, and clearing its reference would cause duplicate exchanges.
      if (this.exchangePromise === tracked) {
        this.exchangePromise = null;
        this.exchangeSubjectToken = null;
      }
    });
    this.exchangeSubjectToken = token.accessToken;
    this.exchangePromise = tracked;

    return tracked;
  }

  getName(): string {
    return `federated[${this.baseProvider.getName()}]`;
  }

  /**
   * Determines if the token needs to be exchanged.
   * @param token - The token to check
   * @returns true if the token should be exchanged
   */
  private needsTokenExchange(token: Token): boolean {
    const issuer = getJWTIssuer(token.accessToken);

    // If we can't extract the issuer, don't exchange (might not be a JWT)
    if (!issuer) {
      return false;
    }

    // If the issuer is the same as Databricks host, no exchange needed
    if (isSameHost(issuer, this.databricksHost)) {
      return false;
    }

    return true;
  }

  /**
   * Returns the cached exchanged token if it was exchanged from the given
   * subject token and is not near expiry.
   * @param subjectToken - The current subject token's access token
   * @returns The cached exchanged token, or undefined if a new exchange is needed
   */
  private getCachedExchange(subjectToken: string): Token | undefined {
    const cached = this.cachedExchange;
    if (!cached || cached.subjectToken !== subjectToken) {
      return undefined;
    }
    return this.isNearExpiry(cached.token) ? undefined : cached.token;
  }

  /**
   * Determines if a token should be re-exchanged, using the same refresh
   * threshold convention as CachedTokenProvider.
   * @param token - The exchanged token to check
   * @returns true if the token is within the refresh threshold of expiring
   */
  private isNearExpiry(token: Token): boolean {
    if (!token.expiresAt) {
      return false;
    }
    return Date.now() >= token.expiresAt.getTime() - this.refreshThresholdMs;
  }

  /**
   * Exchanges the token and caches the result on success. Failures and
   * fallback results are not cached, so a later call re-attempts.
   * @param token - The subject token to exchange
   * @returns The exchanged token, or the original token on failure when
   *          `returnOriginalTokenOnFailure` is enabled
   */
  private async exchangeAndCache(token: Token): Promise<Token> {
    try {
      const exchanged = await this.exchangeToken(token);
      // Write the cache only while this exchange is still the tracked one for
      // its subject: a late-settling exchange whose subject was superseded by
      // a newer one must not evict the newer subject's cached entry.
      if (this.exchangeSubjectToken === token.accessToken) {
        this.cachedExchange = { subjectToken: token.accessToken, token: exchanged };
      }
      return exchanged;
    } catch (error) {
      if (this.returnOriginalTokenOnFailure) {
        // Fall back to original token; do not cache the fallback.
        return token;
      }
      throw error;
    }
  }

  /**
   * Exchanges the token for a Databricks-compatible token using RFC 8693.
   * Includes retry logic for transient errors with exponential backoff.
   * @param token - The token to exchange
   * @returns The exchanged token
   */
  private async exchangeToken(token: Token): Promise<Token> {
    return this.exchangeTokenWithRetry(token, 0);
  }

  /**
   * Attempts a single token exchange request.
   * @returns The exchanged token
   */
  private async attemptTokenExchange(body: string): Promise<Token> {
    const url = this.buildExchangeUrl();
    const agent = await this.getAgent?.(url);
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

    try {
      const response = await fetchImpl(url, {
        method: 'POST',
        agent,
        headers: {
          'Content-Type': 'application/x-www-form-urlencoded',
        },
        body,
        // node-fetch ships its own AbortSignal shim that differs slightly
        // from the native AbortSignal (subtle `this`-typing mismatch on
        // onabort handler). TS 4 didn't catch this; TS 5+ does. The two
        // are runtime-compatible, so cast through `unknown` (rather than
        // `any`) to keep the assertion narrow.
        signal: controller.signal as unknown as import('node-fetch').RequestInit['signal'],
      });

      if (!response.ok) {
        const errorText = await response.text();
        const error = new TokenExchangeError(
          `Token exchange failed: ${response.status} ${response.statusText} - ${errorText}`,
          response.status,
        );
        throw error;
      }

      const data = (await response.json()) as {
        access_token?: string;
        token_type?: string;
        expires_in?: number;
      };

      if (!data.access_token) {
        throw new Error('Token exchange response missing access_token');
      }

      // Calculate expiration from expires_in. When the response has no
      // expires_in, fall back to the exchanged JWT's exp claim, and assume a
      // default lifetime when neither is available (mirrors the Python
      // driver), so the cached token is eventually refreshed.
      let expiresAt: Date | undefined;
      if (typeof data.expires_in === 'number') {
        expiresAt = new Date(Date.now() + data.expires_in * 1000);
      } else {
        expiresAt = Token.fromJWT(data.access_token).expiresAt ?? new Date(Date.now() + DEFAULT_EXCHANGED_TOKEN_TTL_MS);
      }

      return new Token(data.access_token, {
        tokenType: data.token_type ?? 'Bearer',
        expiresAt,
      });
    } finally {
      clearTimeout(timeoutId);
    }
  }

  /**
   * Recursively attempts token exchange with exponential backoff.
   */
  private async exchangeTokenWithRetry(token: Token, attempt: number): Promise<Token> {
    const params = new URLSearchParams({
      grant_type: TOKEN_EXCHANGE_GRANT_TYPE,
      subject_token_type: SUBJECT_TOKEN_TYPE,
      subject_token: token.accessToken,
      scope: DEFAULT_SCOPE,
    });

    if (this.clientId) {
      params.append('client_id', this.clientId);
    }

    try {
      return await this.attemptTokenExchange(params.toString());
    } catch (error) {
      const canRetry = attempt < MAX_RETRY_ATTEMPTS && this.isRetryableError(error);

      if (!canRetry) {
        throw error;
      }

      // Exponential backoff: 1s, 2s, 4s
      const delay = RETRY_BASE_DELAY_MS * 2 ** attempt;
      await new Promise<void>((resolve) => {
        setTimeout(resolve, delay);
      });

      return this.exchangeTokenWithRetry(token, attempt + 1);
    }
  }

  /**
   * Determines if an error is retryable (transient HTTP errors, network errors, timeouts).
   */
  private isRetryableError(error: unknown): boolean {
    if (error instanceof TokenExchangeError) {
      return RETRYABLE_STATUS_CODES.has(error.statusCode);
    }
    if (error instanceof Error) {
      return error.name === 'AbortError' || error.name === 'FetchError';
    }
    return false;
  }

  /**
   * Builds the token exchange URL.
   */
  private buildExchangeUrl(): string {
    let host = this.databricksHost;

    // Ensure host has a protocol
    if (!host.includes('://')) {
      host = `https://${host}`;
    }

    // Remove trailing slash
    if (host.endsWith('/')) {
      host = host.slice(0, -1);
    }

    return `${host}${TOKEN_EXCHANGE_ENDPOINT}`;
  }
}
