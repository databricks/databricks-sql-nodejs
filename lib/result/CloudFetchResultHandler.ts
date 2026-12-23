import fetch, { FetchError, RequestInfo, RequestInit, Request, Response } from 'node-fetch';
import { finished, Readable } from 'stream';
import { TGetResultSetMetadataResp, TRowSet, TSparkArrowResultLink } from '../../thrift/TCLIService_types';
import HiveDriverError from '../errors/HiveDriverError';
import RetryError, { RetryErrorCode } from '../errors/RetryError';
import IClientContext from '../contracts/IClientContext';
import IResultsProvider, { ResultsProviderFetchNextOptions } from './IResultsProvider';
import { ArrowBatch } from './utils';
import { LZ4 } from '../utils';
import { LogLevel } from '../contracts/IDBSQLLogger';
import { safeEmit } from '../telemetry/telemetryUtils';

// A download task is prefetched up to `cloudFetchConcurrentDownloads` ahead of consumption,
// but only one task is awaited per `fetchNext` call. To keep every in-flight prefetch promise
// "handled" the instant it is created — even if the consumer abandons iteration after an
// earlier task rejects — we reflect each download's outcome into a value that always resolves.
// The error is re-thrown only when the task is actually consumed, so observable behavior is
// unchanged while the unhandled-rejection leak is eliminated.
type SettledDownload = { ok: true; batch: ArrowBatch } | { ok: false; error: unknown };

// Largest delay `setTimeout` accepts; longer values fire immediately, so they are clamped.
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;

// Thrown by reads of a result whose operation was closed or cancelled
const ABANDONED_MESSAGE = 'CloudFetch result stream was abandoned';

// Wraps a response body error the way `response.buffer()` does, so the retry policy treats it as a network error.
// Unlike node-fetch, the message leaves out the request URL, which is presigned.
function toBodyError(error: unknown): unknown {
  if (error instanceof Error && error.name !== 'AbortError') {
    return new FetchError(`Invalid response body: ${error.message}`, 'system', error);
  }
  return error;
}

/**
 * An uncompressed result file, passed to the Arrow reader while it downloads. The body is read eagerly into a chunk
 * queue, so a slow reader never stalls the socket and no whole-file buffer is built; chunks are released as they are
 * read. A retried attempt GETs the whole file again and drops the bytes earlier attempts delivered, so the reader sees
 * one continuous stream. A download failure is held and thrown when the reader reaches it. `return()`, called when the
 * operation is closed or cancelled, aborts the download; a later read fails instead of seeing a truncated file.
 */
class CloudFetchBodyStream implements AsyncIterableIterator<Uint8Array> {
  // Aborted when the stream is abandoned, and by the download deadline
  public readonly controller = new AbortController();

  // Resolves with `true` once a response body starts streaming
  public readonly opened: Promise<boolean>;

  public receivedBytes = 0;

  private markOpened!: (value: boolean) => void;

  private chunks: Array<Buffer> = [];

  private done = false;

  private failure?: { error: unknown };

  private wakeReader?: () => void;

  constructor() {
    this.opened = new Promise((resolve) => {
      this.markOpened = resolve;
    });
  }

  // Queues one attempt's body, skipping the bytes already received; settles when the body ends or fails.
  public async read(body: Readable): Promise<void> {
    if (this.controller.signal.aborted) {
      throw this.controller.signal.reason;
    }
    // As `response.buffer()` does, fail a body that already failed (e.g. on malformed data that came with the headers)
    // at once, instead of waiting for an end it never reaches
    if (body.destroyed && !body.readableEnded) {
      throw toBodyError(
        body.errored ?? Object.assign(new Error('Premature close'), { code: 'ERR_STREAM_PREMATURE_CLOSE' }),
      );
    }
    this.markOpened(true);
    let skipBytes = this.receivedBytes;
    const onData = (chunk: Buffer) => {
      const data = chunk.subarray(Math.min(skipBytes, chunk.length));
      skipBytes -= chunk.length - data.length;
      if (data.length > 0 && !this.done) {
        this.receivedBytes += data.length;
        this.chunks.push(data);
        this.wake();
      }
    };
    body.on('data', onData);
    try {
      // `finished` also fails a body that closes before its end
      await new Promise<void>((resolve, reject) => {
        const cleanup = finished(body, (error) => {
          cleanup();
          if (error) {
            reject(toBodyError(error));
          } else {
            resolve();
          }
        });
      });
    } finally {
      // As in `readBody`, remove the readers once the body settles, so a pooled TLS socket does not retain the stream
      body.removeListener('data', onData);
    }
  }

  public finish(failure?: { error: unknown }) {
    if (!this.done) {
      this.done = true;
      this.failure = failure;
      this.wake();
    }
  }

  public async next(): Promise<IteratorResult<Uint8Array>> {
    while (this.chunks.length === 0 && !this.done) {
      // eslint-disable-next-line no-await-in-loop
      await new Promise<void>((resolve) => {
        this.wakeReader = resolve;
      });
    }
    const chunk = this.chunks.shift();
    if (chunk) {
      return { done: false, value: chunk };
    }
    if (this.failure) {
      throw this.failure.error;
    }
    return { done: true, value: undefined };
  }

  public async return(): Promise<IteratorResult<Uint8Array>> {
    if (!this.done) {
      const error = new Error(ABANDONED_MESSAGE);
      this.chunks = [];
      this.finish({ error });
      this.controller.abort(error);
    }
    return { done: true, value: undefined };
  }

  public [Symbol.asyncIterator]() {
    return this;
  }

  private wake() {
    this.wakeReader?.();
    this.wakeReader = undefined;
  }
}

export default class CloudFetchResultHandler implements IResultsProvider<ArrowBatch> {
  private readonly context: IClientContext;

  private readonly source: IResultsProvider<TRowSet | undefined>;

  private readonly isLZ4Compressed: boolean;

  private readonly statementId?: string;

  private pendingLinks: Array<TSparkArrowResultLink> = [];

  private downloadTasks: Array<Promise<SettledDownload>> = [];

  // Streamed result files that are still downloading
  private readonly streams = new Set<CloudFetchBodyStream>();

  private closed = false;

  private chunkIndex: number = 0;

  constructor(
    context: IClientContext,
    source: IResultsProvider<TRowSet | undefined>,
    metadata: TGetResultSetMetadataResp,
    statementId?: string,
  ) {
    this.context = context;
    this.source = source;
    this.isLZ4Compressed = metadata.lz4Compressed ?? false;
    this.statementId = statementId;

    if (this.isLZ4Compressed && !LZ4()) {
      throw new HiveDriverError('Cannot handle LZ4 compressed result: module `lz4-napi` not installed');
    }
  }

  public async hasMore() {
    if (this.pendingLinks.length > 0 || this.downloadTasks.length > 0) {
      return true;
    }
    return this.source.hasMore();
  }

  public async fetchNext(options: ResultsProviderFetchNextOptions) {
    if (this.closed) {
      throw new Error(ABANDONED_MESSAGE);
    }
    const data = await this.source.fetchNext(options);
    // No download starts once closed, also for a fetch that was waiting for its links when the operation closed
    if (this.closed) {
      throw new Error(ABANDONED_MESSAGE);
    }

    data?.resultLinks?.forEach((link) => {
      this.pendingLinks.push(link);
    });

    const clientConfig = this.context.getConfig();
    const freeTaskSlotsCount = clientConfig.cloudFetchConcurrentDownloads - this.downloadTasks.length;

    if (freeTaskSlotsCount > 0) {
      const links = this.pendingLinks.splice(0, freeTaskSlotsCount);
      // Attach success/failure handlers synchronously at creation time. This guarantees a
      // prefetched download promise can never become an unhandled rejection if the consumer
      // stops iterating before it is awaited (e.g. because an earlier task threw).
      const tasks = links.map((link) =>
        this.downloadLink(link).then(
          (batch): SettledDownload => ({ ok: true, batch }),
          (error): SettledDownload => ({ ok: false, error }),
        ),
      );
      this.downloadTasks.push(...tasks);
    }

    const settled = await this.downloadTasks.shift();
    if (!settled) {
      return {
        batches: [],
        rowCount: 0,
      };
    }

    if (!settled.ok) {
      throw settled.error;
    }

    const { batch } = settled;
    if (this.isLZ4Compressed) {
      batch.batches = batch.batches.map((buffer) => LZ4()!.decode(buffer));
    }
    return batch;
  }

  // When the operation is closed or cancelled, aborts the streamed result files that are still downloading and starts
  // no more downloads
  public async close() {
    this.closed = true;
    this.pendingLinks = [];
    await Promise.all([...this.streams].map((stream) => stream.return()));
  }

  private logDownloadMetrics(url: string, fileSizeBytes: number, downloadTimeMs: number): void {
    const speedMBps = fileSizeBytes / (1024 * 1024) / (downloadTimeMs / 1000);
    const cleanUrl = url.split('?')[0];

    this.context
      .getLogger()
      .log(LogLevel.debug, `Result File Download speed from cloud storage ${cleanUrl}: ${speedMBps.toFixed(4)} MB/s`);

    const speedThresholdMBps = this.context.getConfig().cloudFetchSpeedThresholdMBps;
    if (speedMBps < speedThresholdMBps) {
      this.context
        .getLogger()
        .log(
          LogLevel.warn,
          `Results download is slower than threshold speed of ${speedThresholdMBps.toFixed(
            4,
          )} MB/s: ${speedMBps.toFixed(4)} MB/s`,
        );
    }
  }

  private async downloadLink(link: TSparkArrowResultLink): Promise<ArrowBatch> {
    if (Date.now() >= link.expiryTime.toNumber()) {
      throw new Error('CloudFetch link has expired');
    }

    const startTime = Date.now();
    // LZ4 frames are decoded from the whole file, so only uncompressed results are streamed
    const stream = this.isLZ4Compressed ? undefined : new CloudFetchBodyStream();
    const download = this.fetch(link.fileLink, { headers: link.httpHeaders }, stream).then(({ response, body }) => {
      if (!response.ok) {
        throw new Error(`CloudFetch HTTP error ${response.status} ${response.statusText}`);
      }
      // `body` is set unless the response was streamed
      const fileSizeBytes = body ? body.byteLength : stream!.receivedBytes;
      const downloadTimeMs = Date.now() - startTime;

      this.logDownloadMetrics(link.fileLink, fileSizeBytes, downloadTimeMs);

      // Emit cloudfetch.chunk telemetry event
      this.emitCloudFetchChunk(this.chunkIndex, downloadTimeMs, fileSizeBytes);
      this.chunkIndex += 1;
      return body;
    });
    const rowCount = link.rowCount.toNumber(true);

    if (stream) {
      this.streams.add(stream);
      const settle = (failure?: { error: unknown }) => {
        this.streams.delete(stream);
        stream.finish(failure);
      };
      download.then(
        () => settle(),
        (error) => settle({ error }),
      );
      // A streamed body is returned once its headers arrive; the rest of the download then settles the stream
      if (await Promise.race([stream.opened, download.then(() => false)])) {
        return { batches: [], rowCount, stream };
      }
    }

    // `body` is always set when `response.ok` is true and the body was not streamed — `fetch` reads it inside the
    // retried block on success.
    return { batches: [(await download)!], rowCount };
  }

  private async readBody(response: Response): Promise<Buffer> {
    const { body } = response;
    if (!(body instanceof Readable)) {
      return response.buffer();
    }
    // Works around a Node core retention: https.Agent#createConnection's 'session'/'close' socket listeners share a
    // closure context with its `cb` (captured by the proxy-tunnel cleanupAndPropagate), so a pooled TLS socket pins
    // its first ClientRequest and, through node-fetch's request 'error' closure and the Response, these body readers
    // and the settled body. Plain HTTP and later requests on the same socket aren't pinned. node-fetch installs the
    // readers synchronously: remove only those, keeping the constructor's error handler for late stream errors.
    // This can go once Node no longer captures `cb` in those listeners.
    const events = ['data', 'end', 'error'];
    const existing = events.map((event) => body.listeners(event));
    const result = response.buffer();
    const added = events.map((event, index) =>
      body.listeners(event).filter((listener) => !existing[index].includes(listener)),
    );
    try {
      return await result;
    } finally {
      events.forEach((event, index) => {
        added[index].forEach((listener) => body.removeListener(event, listener as () => void));
      });
    }
  }

  private async fetch(
    url: RequestInfo,
    init?: RequestInit,
    stream?: CloudFetchBodyStream,
  ): Promise<{ response: Response; body?: Buffer }> {
    const connectionProvider = await this.context.getConnectionProvider();
    let requestUrl = url;
    if (typeof requestUrl !== 'string') {
      requestUrl = 'href' in requestUrl ? requestUrl.href : requestUrl.url;
    }
    const agent = await connectionProvider.getAgent(requestUrl);
    const retryPolicy = await connectionProvider.getRetryPolicy();
    const { retriesTimeout } = this.context.getConfig();

    const requestConfig: RequestInit = { agent, ...init };
    // The retry policy checks `retriesTimeout` only between attempts, so a stalled attempt
    // (headers or body never arrive) would block forever. Enforce it as a deadline over the
    // whole download - every attempt plus the backoff between them - and abort the in-flight
    // request and any pending backoff sleep when it expires (#520). Non-positive values keep
    // the deadline off.
    const deadlineMs = retriesTimeout > 0 ? Math.min(retriesTimeout, MAX_TIMER_DELAY_MS) : undefined;
    // Aborted by the deadline, or when a streamed body is abandoned, so a single controller serves every attempt and
    // backoff.
    const controller = stream?.controller ?? (deadlineMs === undefined ? undefined : new AbortController());
    let lastFailure: unknown;
    let timer: NodeJS.Timeout | undefined;

    // Read the body inside the retried block. CloudFetch downloads are large
    // GETs against pre-signed cloud-storage URLs that frequently surface
    // `socket hang up` / "Premature close" once the stream is mid-transfer.
    // Pulling `buffer()` in here lets the retry policy treat those
    // body-stream failures the same as connect-time failures. A streamed body
    // is read here too, so the retries and the deadline cover all of it.
    let downloaded: Buffer | undefined;
    let streamed = false;
    let result: { request: Request; response: Response };
    try {
      const download = retryPolicy.invokeWithRetry(async () => {
        // The abort reason (the timeout error, or the abandoned stream's error) is not retryable,
        // so this also ends the retry loop when the download was aborted during a backoff sleep or an attempt.
        if (controller?.signal.aborted) {
          throw controller.signal.reason;
        }
        downloaded = undefined;
        const request = new Request(url, {
          ...requestConfig,
          signal: controller?.signal as unknown as RequestInit['signal'],
        });
        try {
          const response = await fetch(request);
          if (response.ok) {
            if (stream && response.body instanceof Readable) {
              streamed = true;
              await stream.read(response.body);
            } else {
              downloaded = await this.readBody(response);
            }
          } else {
            lastFailure = { request, response };
          }
          return { request, response };
        } catch (error) {
          if (controller?.signal.aborted) {
            throw controller.signal.reason;
          }
          lastFailure = error;
          throw error;
        }
      }, controller?.signal);

      if (deadlineMs === undefined) {
        result = await download;
      } else {
        const deadline = new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            const timeoutError = new RetryError(RetryErrorCode.TimeoutExceeded, lastFailure);
            // Aborts the in-flight request, and rejects a pending backoff sleep with `timeoutError`
            controller?.abort(timeoutError);
            reject(timeoutError);
          }, deadlineMs);
        });
        result = await Promise.race([download, deadline]);
      }
    } catch (error) {
      throw CloudFetchResultHandler.describeDownloadError(error);
    } finally {
      clearTimeout(timer);
    }
    // Fall back to reading the body here if the retry policy returned a
    // response without consuming it via our operation (e.g. unit-test stubs
    // that hand back a pre-baked Response without invoking the operation
    // callback). In production the body is always read inside the retried
    // block above, so this path is a no-op.
    if (downloaded === undefined && !streamed && result.response.ok) {
      downloaded = await this.readBody(result.response);
    }
    return { response: result.response, body: downloaded };
  }

  /**
   * Make a CloudFetch retry-exhaustion failure easier to diagnose (#471): the generic
   * "Max retry count exceeded" / "Retry timeout exceeded" message of a `RetryError` is enriched with
   * the CloudFetch context and the last cause — the HTTP status / status text, or for network errors
   * only the error code / type. Raw network-error messages are deliberately NOT copied, because
   * node-fetch embeds the presigned (credential-bearing) request URL in them.
   * The same error instance, class, error code and payload (including the node-fetch
   * `Request` / `Response` objects) are kept. Errors other than `RetryError` are returned unchanged.
   */
  private static describeDownloadError(error: unknown): unknown {
    if (!(error instanceof RetryError)) {
      return error;
    }

    const prefix = 'CloudFetch result download failed: ';
    // Idempotent: the same instance may come through again (e.g. a custom retry policy rethrowing a
    // cached error) — don't stack the prefix / cause a second time.
    if (error.message.startsWith(prefix)) {
      return error;
    }

    let cause: string | undefined;
    const { payload } = error;
    if (payload instanceof Error) {
      const { code, type } = payload as Error & { code?: unknown; type?: unknown };
      if (typeof code === 'string' && code) {
        cause = `network error ${code}`;
      } else if (typeof type === 'string' && type) {
        cause = `network error (${type})`;
      } else {
        cause = 'network error';
      }
    } else if (payload && typeof payload === 'object' && 'response' in payload) {
      const { response } = payload as { response?: { status?: unknown; statusText?: unknown } };
      if (response && typeof response.status === 'number') {
        const { statusText } = response;
        cause = `HTTP ${response.status}${typeof statusText === 'string' && statusText ? `: ${statusText}` : ''}`;
      }
    }

    // Mutate the original error rather than creating a new one, so the stack trace still points at
    // where the retry policy gave up. V8 bakes the message into the `stack` header at construction
    // time, so rewrite that header too — otherwise loggers that print `err.stack` miss the context.
    const originalHeader = `${error.name}: ${error.message}`;
    const message = `${prefix}${error.message}${cause ? ` (last error: ${cause})` : ''}`;
    error.message = message;
    if (typeof error.stack === 'string' && error.stack.startsWith(originalHeader)) {
      error.stack = `${error.name}: ${message}${error.stack.slice(originalHeader.length)}`;
    }
    return error;
  }

  /**
   * Emit cloudfetch.chunk telemetry event.
   * CRITICAL: All exceptions swallowed and logged at LogLevel.debug ONLY.
   */
  private emitCloudFetchChunk(chunkIndex: number, latencyMs: number, bytes: number): void {
    const { statementId } = this;
    if (!statementId) {
      return;
    }
    safeEmit(this.context, (emitter) => {
      emitter.emitCloudFetchChunk({
        statementId,
        chunkIndex,
        latencyMs,
        bytes,
        compressed: this.isLZ4Compressed,
      });
    });
  }
}
