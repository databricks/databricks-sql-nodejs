import fetch, { FetchError, RequestInfo, RequestInit, Request, Response } from 'node-fetch';
import { Readable } from 'stream';
import { Message } from 'apache-arrow';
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
// but only one task is consumed at a time. To keep every in-flight prefetch promise
// "handled" the instant it is created — even if the consumer abandons iteration after an
// earlier task rejects — we reflect each download's outcome into a value that always resolves.
// The error is re-thrown only when the task is actually consumed, so observable behavior is
// unchanged while the unhandled-rejection leak is eliminated.
type SettledDownload = { ok: true } | { ok: false; error: unknown };

// Largest delay `setTimeout` accepts; longer values fire immediately, so they are clamped.
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;

// Arrow IPC messages start with this marker followed by the metadata length; older writers omit the marker.
const CONTINUATION_MARKER = -1;

/**
 * One result file. Its download publishes the file's Arrow IPC messages as their bytes arrive (the schema
 * once, then each record batch), and `next` hands out everything published since the previous call, so the
 * first rows don't wait for the whole file. A body that isn't streamed is published as one buffer, without a
 * schema.
 */
class CloudFetchFile {
  public schema?: Buffer;

  // Lets a retried download skip the record batches it already published
  public publishedCount = 0;

  private published: Array<{ buffer: Buffer; rowCount: number }> = [];

  // Rows of the link's row count not handed out yet; record batches beyond it are dropped
  private rowsLeft: number;

  private outcome?: SettledDownload;

  private finished = false;

  private onChange?: () => void;

  constructor(rowCount: number, download: (file: CloudFetchFile) => Promise<void>) {
    this.rowsLeft = rowCount;
    download(this)
      .then(
        (): SettledDownload => ({ ok: true }),
        (error): SettledDownload => ({ ok: false, error }),
      )
      .then((outcome) => {
        this.outcome = outcome;
        this.onChange?.();
      });
  }

  // True while batches are unread, the download is running, or its error is not thrown yet
  public get hasMore(): boolean {
    return !this.finished && (!this.outcome?.ok || (this.published.length > 0 && this.rowsLeft > 0));
  }

  public publish(buffer: Buffer, rowCount: number) {
    this.published.push({ buffer, rowCount });
    this.publishedCount += 1;
    this.onChange?.();
  }

  // Waits until something was published or the download settled. Returns `undefined` once the file is
  // finished; a download error is thrown once, after everything published before it was handed out.
  public async next(): Promise<ArrowBatch | undefined> {
    while (!this.finished) {
      if (this.rowsLeft <= 0) {
        this.published = [];
      }
      if (this.published.length > 0) {
        const published = this.published.splice(0);
        const buffers = published.map(({ buffer }) => buffer);
        const rowCount = Math.min(
          published.reduce((sum, item) => sum + item.rowCount, 0),
          this.rowsLeft,
        );
        this.rowsLeft -= rowCount;
        return { batches: this.schema ? [this.schema, ...buffers] : buffers, rowCount };
      }
      if (this.outcome) {
        this.finished = true;
        if (!this.outcome.ok) {
          throw this.outcome.error;
        }
      } else {
        // eslint-disable-next-line no-await-in-loop
        await new Promise<void>((resolve) => {
          this.onChange = resolve;
        });
      }
    }
    return undefined;
  }
}

// Returns the body length and row count of a schema without dictionaries (the `first` message) or of a
// record batch (any later one), or `undefined` for anything else
function decodeMessageMetadata(metadata: Buffer, first: boolean): { bodyLength: number; rowCount: number } | undefined {
  try {
    const message = Message.decode(metadata);
    const { bodyLength } = message;
    if (Number.isSafeInteger(bodyLength) && bodyLength >= 0) {
      if (first && message.isSchema() && message.header().dictionaries.size === 0) {
        return { bodyLength, rowCount: 0 };
      }
      if (!first && message.isRecordBatch()) {
        return { bodyLength, rowCount: message.header().length };
      }
    }
  } catch {
    // Not a valid message
  }
  return undefined;
}

/**
 * Splits an uncompressed file body, an Arrow IPC stream, into whole messages as its bytes arrive, copying
 * each byte once, and publishes them: the schema once, then each record batch with its row count. A retried
 * download frames the body from its start again and skips what it already published.
 * A body is published unchanged as one buffer if it doesn't start with a schema, the schema has dictionaries
 * (each record batch would need their batches) or a message can't be decoded. After the schema, the bytes from
 * an unexpected message on are published as one buffer of unknown row count.
 */
class ArrowMessageFramer {
  private readonly file: CloudFetchFile;

  // The body from the start of the current message on
  private chunks: Array<Buffer> = [];

  private bufferedLength = 0;

  private bodyLength = 0;

  // `rest`: buffering the rest of the body; `done`: after the end-of-stream marker
  private state: 'messages' | 'rest' | 'done' = 'messages';

  // Index of the current message in the body; the schema is 0
  private messageIndex = 0;

  // Byte length and row count of the current message, once its metadata was read
  private message?: { length: number; rowCount: number };

  constructor(file: CloudFetchFile) {
    this.file = file;
  }

  public push(chunk: Buffer) {
    this.bodyLength += chunk.length;
    if (this.state === 'done') {
      return;
    }
    this.chunks.push(chunk);
    this.bufferedLength += chunk.length;

    while (this.state === 'messages') {
      this.message = this.message ?? this.readMetadata();
      if (!this.message || this.bufferedLength < this.message.length) {
        return;
      }
      const { length, rowCount } = this.message;
      const index = this.messageIndex;
      this.message = undefined;
      this.messageIndex += 1;
      const published = index === 0 ? this.file.schema !== undefined : index <= this.file.publishedCount;
      if (published) {
        this.consume(length);
      } else {
        const message = Buffer.allocUnsafe(length);
        this.consume(length, message);
        if (index === 0) {
          this.file.schema = message;
        } else {
          this.file.publish(message, rowCount);
        }
      }
    }
  }

  // Publishes what's left when the body ends: an empty or truncated body, or the rest. Returns the body length.
  public end(): number {
    if (this.state === 'rest' || (this.state === 'messages' && (this.messageIndex === 0 || this.bufferedLength > 0))) {
      this.file.publish(Buffer.concat(this.chunks, this.bufferedLength), Infinity);
    }
    this.chunks = [];
    return this.bodyLength;
  }

  // Reads the current message's length prefix and metadata once they're buffered
  private readMetadata(): { length: number; rowCount: number } | undefined {
    if (this.bufferedLength < 4) {
      return undefined;
    }
    let prefixLength = 4;
    let metadataLength = this.peek(0, 4).readInt32LE(0);
    if (metadataLength === CONTINUATION_MARKER) {
      if (this.bufferedLength < 8) {
        return undefined;
      }
      prefixLength = 8;
      metadataLength = this.peek(4, 4).readInt32LE(0);
    }
    if (metadataLength === 0 && this.messageIndex > 0) {
      this.state = 'done';
      this.chunks = [];
      return undefined;
    }
    if (metadataLength <= 0) {
      this.state = 'rest';
      return undefined;
    }
    if (this.bufferedLength < prefixLength + metadataLength) {
      return undefined;
    }
    const metadata = decodeMessageMetadata(this.peek(prefixLength, metadataLength), this.messageIndex === 0);
    if (!metadata) {
      this.state = 'rest';
      return undefined;
    }
    return { length: prefixLength + metadataLength + metadata.bodyLength, rowCount: metadata.rowCount };
  }

  // Returns buffered bytes: a view if they lie in one chunk, otherwise a copy
  private peek(offset: number, length: number): Buffer {
    let index = 0;
    let start = offset;
    while (start >= this.chunks[index].length) {
      start -= this.chunks[index].length;
      index += 1;
    }
    if (start + length <= this.chunks[index].length) {
      return this.chunks[index].subarray(start, start + length);
    }
    const bytes = Buffer.allocUnsafe(length);
    let copied = this.chunks[index].copy(bytes, 0, start);
    while (copied < length) {
      index += 1;
      copied += this.chunks[index].copy(bytes, copied, 0, length - copied);
    }
    return bytes;
  }

  // Removes the first `length` buffered bytes, copying them to `target` if given
  private consume(length: number, target?: Buffer) {
    let consumed = 0;
    while (consumed < length) {
      const chunk = this.chunks[0];
      const count = Math.min(chunk.length, length - consumed);
      target?.set(chunk.subarray(0, count), consumed);
      consumed += count;
      if (count === chunk.length) {
        this.chunks.shift();
      } else {
        this.chunks[0] = chunk.subarray(count);
      }
    }
    this.bufferedLength -= length;
  }
}

// The error node-fetch's own body reader fails with: an abort error as is, any other stream error as a
// `FetchError` of type 'system'
function toBodyError(response: Response, error: Error): Error {
  return error.name === 'AbortError'
    ? error
    : new FetchError(`Invalid response body while trying to fetch ${response.url}: ${error.message}`, 'system', error);
}

/**
 * Passes a response body's chunks to `onData` until it ends. Fails like node-fetch's own body reader, also
 * when the body was destroyed before the read started. Only the listeners added here are removed afterwards
 * (see `readBody` for why they must not outlive the read).
 */
async function streamBody(response: Response, body: Readable, onData: (chunk: Buffer) => void): Promise<void> {
  // A destroyed body emits no more events
  if (body.destroyed) {
    throw toBodyError(
      response,
      body.errored ?? Object.assign(new Error('Premature close'), { code: 'ERR_STREAM_PREMATURE_CLOSE' }),
    );
  }
  let onEnd!: () => void;
  let onError!: (error: Error) => void;
  const ended = new Promise<void>((resolve, reject) => {
    onEnd = resolve;
    onError = (error) => reject(toBodyError(response, error));
  });
  body.on('error', onError);
  body.on('data', onData);
  body.on('end', onEnd);
  try {
    await ended;
  } finally {
    body.removeListener('error', onError);
    body.removeListener('data', onData);
    body.removeListener('end', onEnd);
  }
}

export default class CloudFetchResultHandler implements IResultsProvider<ArrowBatch> {
  private readonly context: IClientContext;

  private readonly source: IResultsProvider<TRowSet | undefined>;

  private readonly isLZ4Compressed: boolean;

  private readonly statementId?: string;

  private pendingLinks: Array<TSparkArrowResultLink> = [];

  private downloadTasks: Array<CloudFetchFile> = [];

  // The file `fetchNext` hands out batches from
  private currentFile?: CloudFetchFile;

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
    if (this.currentFile?.hasMore || this.pendingLinks.length > 0 || this.downloadTasks.length > 0) {
      return true;
    }
    return this.source.hasMore();
  }

  public async fetchNext(options: ResultsProviderFetchNextOptions) {
    // Hand out what the current file published since the last call. Once it's finished, move on to the
    // next file if there is more
    const file = this.currentFile;
    let batch = await file?.next();
    if (!batch && (!file || (await this.hasMore()))) {
      const data = await this.source.fetchNext(options);

      data?.resultLinks?.forEach((link) => {
        this.pendingLinks.push(link);
      });

      const clientConfig = this.context.getConfig();
      const freeTaskSlotsCount = clientConfig.cloudFetchConcurrentDownloads - this.downloadTasks.length;

      if (freeTaskSlotsCount > 0) {
        const links = this.pendingLinks.splice(0, freeTaskSlotsCount);
        this.downloadTasks.push(...links.map((link) => this.startDownload(link)));
      }

      this.currentFile = this.downloadTasks.shift();
      batch = await this.currentFile?.next();
    }

    if (!batch) {
      return {
        batches: [],
        rowCount: 0,
      };
    }

    if (this.isLZ4Compressed) {
      batch.batches = batch.batches.map((buffer) => LZ4()!.decode(buffer));
    }
    return batch;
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

  private startDownload(link: TSparkArrowResultLink): CloudFetchFile {
    return new CloudFetchFile(link.rowCount.toNumber(true), (file) => this.downloadLink(link, file));
  }

  private async downloadLink(link: TSparkArrowResultLink, file: CloudFetchFile): Promise<void> {
    if (Date.now() >= link.expiryTime.toNumber()) {
      throw new Error('CloudFetch link has expired');
    }

    const startTime = Date.now();
    const { response, bodyLength } = await this.fetch(link.fileLink, { headers: link.httpHeaders }, file);
    if (!response.ok) {
      throw new Error(`CloudFetch HTTP error ${response.status} ${response.statusText}`);
    }
    // `bodyLength` is always set when `response.ok` is true — `fetch` reads the body
    // inside the retried block on success.
    const downloadTimeMs = Date.now() - startTime;

    this.logDownloadMetrics(link.fileLink, bodyLength!, downloadTimeMs);

    // Emit cloudfetch.chunk telemetry event
    this.emitCloudFetchChunk(this.chunkIndex, downloadTimeMs, bodyLength!);
    this.chunkIndex += 1;
  }

  // Reads a successful response body into `file` and returns its byte length. An uncompressed stream body is
  // published message by message as it arrives; any other body is read whole and published as is.
  private async readBodyInto(response: Response, file?: CloudFetchFile): Promise<number> {
    const { body } = response;
    if (!file || this.isLZ4Compressed || !(body instanceof Readable)) {
      const buffer = await this.readBody(response);
      file?.publish(buffer, Infinity);
      return buffer.byteLength;
    }
    const framer = new ArrowMessageFramer(file);
    await streamBody(response, body, (chunk) => framer.push(chunk));
    return framer.end();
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
    file?: CloudFetchFile,
  ): Promise<{ response: Response; bodyLength?: number }> {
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
    // Aborted only once, by the deadline, so a single controller serves every attempt and backoff.
    const controller = deadlineMs === undefined ? undefined : new AbortController();
    let timeoutError: RetryError | undefined;
    let lastFailure: unknown;
    let timer: NodeJS.Timeout | undefined;

    // Read the body inside the retried block. CloudFetch downloads are large
    // GETs against pre-signed cloud-storage URLs that frequently surface
    // `socket hang up` / "Premature close" once the stream is mid-transfer.
    // Reading the body in here lets the retry policy treat those
    // body-stream failures the same as connect-time failures. A retried
    // attempt reads the body from its start again, and `file` skips what an
    // earlier attempt already published.
    let bodyLength: number | undefined;
    let result: { request: Request; response: Response };
    try {
      const download = retryPolicy.invokeWithRetry(async () => {
        // The timeout error is not retryable, so this also ends the retry loop when the
        // deadline expired during a backoff sleep or aborted the attempt.
        if (timeoutError) {
          throw timeoutError;
        }
        bodyLength = undefined;
        const request = new Request(url, {
          ...requestConfig,
          signal: controller?.signal as unknown as RequestInit['signal'],
        });
        try {
          const response = await fetch(request);
          if (response.ok) {
            bodyLength = await this.readBodyInto(response, file);
          } else {
            lastFailure = { request, response };
          }
          return { request, response };
        } catch (error) {
          if (timeoutError) {
            throw timeoutError;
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
            timeoutError = new RetryError(RetryErrorCode.TimeoutExceeded, lastFailure);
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
    if (bodyLength === undefined && result.response.ok) {
      bodyLength = await this.readBodyInto(result.response, file);
    }
    return { response: result.response, bodyLength };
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
