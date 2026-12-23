import { expect, AssertionError } from 'chai';
import sinon, { SinonStub } from 'sinon';
import { execFileSync } from 'child_process';
import http from 'http';
import https from 'https';
import path from 'path';
import { PassThrough } from 'stream';
import v8 from 'v8';
import vm from 'vm';
import { AddressInfo } from 'net';
import Int64 from 'node-int64';
import { compressFrameSync } from 'lz4-napi';
import { FetchError, Request, Response } from 'node-fetch';
import {
  Dictionary,
  Int32,
  RecordBatch,
  RecordBatchReader,
  Table,
  Utf8,
  makeData,
  tableFromArrays,
  tableToIPC,
  vectorFromArray,
} from 'apache-arrow';
import { ShouldRetryResult } from '../../../lib/connection/contracts/IRetryPolicy';
import { HttpTransactionDetails } from '../../../lib/connection/contracts/IConnectionProvider';
import { LogLevel } from '../../../lib/contracts/IDBSQLLogger';
import CloudFetchResultHandler from '../../../lib/result/CloudFetchResultHandler';
import ArrowResultConverter from '../../../lib/result/ArrowResultConverter';
import ResultsProviderStub from '../.stubs/ResultsProviderStub';
import { TRowSet, TSparkArrowResultLink, TStatusCode, TTableSchema, TTypeId } from '../../../thrift/TCLIService_types';
import { ArrowBatch } from '../../../lib/result/utils';
import RetryError, { RetryErrorCode } from '../../../lib/errors/RetryError';
import TelemetryEventEmitter from '../../../lib/telemetry/TelemetryEventEmitter';

import BaseClientContextStub from '../.stubs/ClientContextStub';
import { ClientConfig } from '../../../lib/contracts/IClientContext';
import ConnectionProviderStub from '../.stubs/ConnectionProviderStub';
import HttpRetryPolicy from '../../../lib/connection/connections/HttpRetryPolicy';
import createLocalhostCertificate from '../.stubs/localhostCertificate';
import * as fixtureArrowNT from '../../fixtures/compatibility/arrow_native_types';

// `WeakRef` is newer than the ES2018 lib this project compiles against.
const { WeakRef } = globalThis as unknown as {
  WeakRef: new <T extends object>(target: T) => { deref(): T | undefined };
};

async function collectGarbage(): Promise<void> {
  v8.setFlagsFromString('--expose-gc');
  const gc = vm.runInNewContext('gc') as () => void;
  for (let i = 0; i < 3; i += 1) {
    // eslint-disable-next-line no-await-in-loop
    await new Promise((resolve) => setImmediate(resolve));
    gc();
  }
}

const sampleArrowSchema = Buffer.from([
  255, 255, 255, 255, 208, 0, 0, 0, 16, 0, 0, 0, 0, 0, 10, 0, 14, 0, 6, 0, 13, 0, 8, 0, 10, 0, 0, 0, 0, 0, 4, 0, 16, 0,
  0, 0, 0, 1, 10, 0, 12, 0, 0, 0, 8, 0, 4, 0, 10, 0, 0, 0, 8, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 24, 0, 0, 0,
  0, 0, 18, 0, 24, 0, 20, 0, 0, 0, 19, 0, 12, 0, 0, 0, 8, 0, 4, 0, 18, 0, 0, 0, 20, 0, 0, 0, 80, 0, 0, 0, 88, 0, 0, 0,
  0, 0, 0, 2, 92, 0, 0, 0, 1, 0, 0, 0, 12, 0, 0, 0, 8, 0, 12, 0, 8, 0, 4, 0, 8, 0, 0, 0, 8, 0, 0, 0, 12, 0, 0, 0, 3, 0,
  0, 0, 73, 78, 84, 0, 22, 0, 0, 0, 83, 112, 97, 114, 107, 58, 68, 97, 116, 97, 84, 121, 112, 101, 58, 83, 113, 108, 78,
  97, 109, 101, 0, 0, 0, 0, 0, 0, 8, 0, 12, 0, 8, 0, 7, 0, 8, 0, 0, 0, 0, 0, 0, 1, 32, 0, 0, 0, 1, 0, 0, 0, 49, 0, 0, 0,
  0, 0, 0, 0,
]);

const sampleArrowBatch = Buffer.from([
  255, 255, 255, 255, 136, 0, 0, 0, 20, 0, 0, 0, 0, 0, 0, 0, 12, 0, 22, 0, 14, 0, 21, 0, 16, 0, 4, 0, 12, 0, 0, 0, 16,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 16, 0, 0, 0, 0, 3, 10, 0, 24, 0, 12, 0, 8, 0, 4, 0, 10, 0, 0, 0, 20, 0, 0, 0, 56, 0,
  0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0,
  0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0,
  0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
]);

const defaultLinkExpiryTime = Date.now() + 24 * 60 * 60 * 1000; // 24hr in future

const sampleRowSet1: TRowSet = {
  startRowOffset: new Int64(0),
  rows: [],
  resultLinks: [
    {
      fileLink: 'http://example.com/result/1',
      expiryTime: new Int64(defaultLinkExpiryTime),
      rowCount: new Int64(1),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    },
    {
      fileLink: 'http://example.com/result/2',
      expiryTime: new Int64(defaultLinkExpiryTime),
      rowCount: new Int64(1),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    },
  ],
};

const sampleRowSet2: TRowSet = {
  startRowOffset: new Int64(0),
  rows: [],
  resultLinks: [
    {
      fileLink: 'http://example.com/result/3',
      expiryTime: new Int64(defaultLinkExpiryTime),
      rowCount: new Int64(1),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    },
    {
      fileLink: 'http://example.com/result/4',
      expiryTime: new Int64(defaultLinkExpiryTime),
      rowCount: new Int64(1),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    },
    {
      fileLink: 'http://example.com/result/5',
      expiryTime: new Int64(defaultLinkExpiryTime),
      rowCount: new Int64(1),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    },
  ],
};

const sampleEmptyRowSet: TRowSet = {
  startRowOffset: new Int64(0),
  rows: [],
  resultLinks: undefined,
};

const sampleExpiredRowSet: TRowSet = {
  startRowOffset: new Int64(0),
  rows: [],
  resultLinks: [
    {
      fileLink: 'http://example.com/result/6',
      expiryTime: new Int64(defaultLinkExpiryTime),
      rowCount: new Int64(1),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    },
    {
      fileLink: 'http://example.com/result/7',
      expiryTime: new Int64(Date.now() - 24 * 60 * 60 * 1000), // 24hr in past
      rowCount: new Int64(1),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    },
  ],
};

function createRowSet(...rowCounts: Array<number>): TRowSet {
  return {
    startRowOffset: new Int64(0),
    rows: [],
    resultLinks: rowCounts.map((rowCount, index) => ({
      fileLink: `http://example.com/result/${index}`,
      expiryTime: new Int64(defaultLinkExpiryTime),
      rowCount: new Int64(rowCount),
      startRowOffset: new Int64(0),
      bytesNum: new Int64(0),
    })),
  };
}

const idThriftSchema: TTableSchema = {
  columns: [
    {
      columnName: 'id',
      typeDesc: { types: [{ primitiveEntry: { type: TTypeId.DOUBLE_TYPE } }] },
      position: 1,
    },
  ],
};

// Record batches of 4, 3 and 3 rows with ids 0 to 9
const idBatches = tableFromArrays({ id: Float64Array.from({ length: 10 }, (unused, index) => index) }).batches[0];
const [batchA, batchB, batchC] = [idBatches.slice(0, 4), idBatches.slice(4, 7), idBatches.slice(7, 10)];

function idRows(start: number, count: number) {
  return Array.from({ length: count }, (unused, index) => ({ id: start + index }));
}

async function fetchAllRows(converter: ArrowResultConverter) {
  const rows: Array<any> = [];
  do {
    // eslint-disable-next-line no-await-in-loop
    rows.push(...(await converter.fetchNext({ limit: 10000 })));
  } while (await converter.hasMore()); // eslint-disable-line no-await-in-loop
  return rows;
}

// Encodes record batches as one Arrow IPC stream and splits it into its messages: the schema, each record
// batch and the end-of-stream marker
function encodeMessages(batches: Array<RecordBatch>): Array<Buffer> {
  const { schema } = batches[0];
  const encode = (items: Array<RecordBatch>) => Buffer.from(tableToIPC(new Table(schema, items), 'stream'));
  const stream = encode(batches);
  const endLength = 8;
  const schemaLength = encode([]).length - endLength;
  const messages = [stream.subarray(0, schemaLength)];
  let offset = schemaLength;
  for (const batch of batches) {
    const length = encode([batch]).length - schemaLength - endLength;
    messages.push(stream.subarray(offset, offset + length));
    offset += length;
  }
  messages.push(stream.subarray(offset));
  expect(messages[messages.length - 1]).to.have.lengthOf(endLength);
  return messages;
}

class ClientContextStub extends BaseClientContextStub {
  public connectionProvider = sinon.stub(new ConnectionProviderStub());

  public invokeWithRetryStub = sinon.stub<[], Promise<HttpTransactionDetails>>();

  constructor(configOverrides: Partial<ClientConfig> = {}) {
    super(configOverrides);

    this.connectionProvider.getRetryPolicy.callsFake(async () => ({
      shouldRetry: async (): Promise<ShouldRetryResult> => {
        return { shouldRetry: false };
      },
      invokeWithRetry: async (): Promise<HttpTransactionDetails> => {
        return this.invokeWithRetryStub();
      },
    }));
  }
}

describe('CloudFetchResultHandler', () => {
  it('should report pending data if there are any', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    case1: {
      result['pendingLinks'] = [];
      result['downloadTasks'] = [];
      expect(await result.hasMore()).to.be.false;
    }

    case2: {
      result['pendingLinks'] = [
        {
          fileLink: '',
          expiryTime: new Int64(0),
          startRowOffset: new Int64(0),
          rowCount: new Int64(0),
          bytesNum: new Int64(0),
        },
      ];
      result['downloadTasks'] = [];
      expect(await result.hasMore()).to.be.true;
    }

    case3: {
      context.invokeWithRetryStub.resolves({ request: new Request('localhost'), response: new Response('') });
      result['pendingLinks'] = [];
      result['downloadTasks'] = [result['startDownload'](sampleRowSet1.resultLinks![0])];
      expect(await result.hasMore()).to.be.true;
    }
  });

  it('should extract links from row sets', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 0 });

    const rowSets = [sampleRowSet1, sampleEmptyRowSet, sampleRowSet2];
    const expectedLinksCount = rowSets.reduce((prev, item) => prev + (item.resultLinks?.length ?? 0), 0);

    const rowSetProvider = new ResultsProviderStub(rowSets, undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(Buffer.concat([sampleArrowSchema, sampleArrowBatch]), { status: 200 }),
    }));

    do {
      await result.fetchNext({ limit: 100000 });
    } while (await rowSetProvider.hasMore());

    expect(result['pendingLinks'].length).to.be.equal(expectedLinksCount);
    expect(result['downloadTasks'].length).to.be.equal(0);
    expect(context.invokeWithRetryStub.called).to.be.false;
  });

  it('should log cloud fetch download speed at debug level', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);
    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    const logStub = sinon.stub(context.logger, 'log');
    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(Buffer.concat([sampleArrowSchema, sampleArrowBatch]), { status: 200 }),
    }));

    await result.fetchNext({ limit: 10000 });

    expect(logStub.calledWith(LogLevel.debug, sinon.match(/Result File Download speed from cloud storage/))).to.be.true;
    expect(logStub.neverCalledWith(LogLevel.info, sinon.match(/Result File Download speed from cloud storage/))).to.be
      .true;
  });

  it('should download batches according to settings', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 3 });
    const clientConfig = context.getConfig();

    const rowSet: TRowSet = {
      startRowOffset: new Int64(0),
      rows: [],
      resultLinks: [...(sampleRowSet1.resultLinks ?? []), ...(sampleRowSet2.resultLinks ?? [])],
    };
    const expectedLinksCount = rowSet.resultLinks?.length ?? 0; // 5
    const rowSetProvider = new ResultsProviderStub([rowSet], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(Buffer.concat([sampleArrowSchema, sampleArrowBatch]), { status: 200 }),
    }));

    expect(await rowSetProvider.hasMore()).to.be.true;

    initialFetch: {
      // `cloudFetchConcurrentDownloads` out of `expectedLinksCount` links should be scheduled immediately
      // first one should be `await`-ed and returned from `fetchNext`
      const { batches } = await result.fetchNext({ limit: 10000 });
      expect(batches.length).to.be.gt(0);
      expect(await rowSetProvider.hasMore()).to.be.false;

      // it should use retry policy for all requests
      expect((context.connectionProvider.getRetryPolicy as SinonStub).called).to.be.true;
      expect(context.invokeWithRetryStub.callCount).to.be.equal(clientConfig.cloudFetchConcurrentDownloads);
      expect(result['pendingLinks'].length).to.be.equal(
        expectedLinksCount - clientConfig.cloudFetchConcurrentDownloads,
      );
      expect(result['downloadTasks'].length).to.be.equal(clientConfig.cloudFetchConcurrentDownloads - 1);
    }

    secondFetch: {
      // It should return previously fetched batch, and schedule one more
      const { batches } = await result.fetchNext({ limit: 10000 });
      expect(batches.length).to.be.gt(0);
      expect(await rowSetProvider.hasMore()).to.be.false;

      // it should use retry policy for all requests
      expect((context.connectionProvider.getRetryPolicy as SinonStub).called).to.be.true;
      expect(context.invokeWithRetryStub.callCount).to.be.equal(clientConfig.cloudFetchConcurrentDownloads + 1);
      expect(result['pendingLinks'].length).to.be.equal(
        expectedLinksCount - clientConfig.cloudFetchConcurrentDownloads - 1,
      );
      expect(result['downloadTasks'].length).to.be.equal(clientConfig.cloudFetchConcurrentDownloads - 1);
    }

    thirdFetch: {
      // Now buffer should be empty, and it should fetch next batches
      const { batches } = await result.fetchNext({ limit: 10000 });
      expect(batches.length).to.be.gt(0);
      expect(await rowSetProvider.hasMore()).to.be.false;

      // it should use retry policy for all requests
      expect((context.connectionProvider.getRetryPolicy as SinonStub).called).to.be.true;
      expect(context.invokeWithRetryStub.callCount).to.be.equal(clientConfig.cloudFetchConcurrentDownloads + 2);
      expect(result['pendingLinks'].length).to.be.equal(
        expectedLinksCount - clientConfig.cloudFetchConcurrentDownloads - 2,
      );
      expect(result['downloadTasks'].length).to.be.equal(clientConfig.cloudFetchConcurrentDownloads - 1);
    }
  });

  it('should not leak unhandled rejections from prefetched downloads when a download fails', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 3 });
    const clientConfig = context.getConfig();

    const rowSet: TRowSet = {
      startRowOffset: new Int64(0),
      rows: [],
      resultLinks: [...(sampleRowSet1.resultLinks ?? []), ...(sampleRowSet2.resultLinks ?? [])],
    };
    const rowSetProvider = new ResultsProviderStub([rowSet], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    // Every download fails like a real CloudFetch ECONNRESET / socket hang up.
    context.invokeWithRetryStub.callsFake(async () => {
      throw Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' });
    });

    // `cloudFetchConcurrentDownloads` downloads are scheduled at once; the head is awaited and
    // surfaces the error, so `fetchNext` rejects.
    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }
    expect(thrown?.code).to.be.equal('ECONNRESET');

    // The consumer typically stops iterating once `fetchNext` throws. The remaining prefetched
    // downloads must NOT reject (which would surface as `unhandledRejection`) — they should be
    // reflected into a settled value with the failure captured, and thrown only when the file is read.
    const remaining = result['downloadTasks'];
    expect(remaining.length).to.be.equal(clientConfig.cloudFetchConcurrentDownloads - 1);
    const settled = await Promise.allSettled(remaining.map((file) => file.next()));
    for (const outcome of settled) {
      expect(outcome.status).to.be.equal('rejected');
      expect((outcome as PromiseRejectedResult).reason.code).to.be.equal('ECONNRESET');
    }
  });

  it('should return a proper row count in a batch', async () => {
    const context = new ClientContextStub();

    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      lz4Compressed: false,
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(Buffer.alloc(0), { status: 200 }),
    }));

    expect(await rowSetProvider.hasMore()).to.be.true;

    const { rowCount } = await result.fetchNext({ limit: 10000 });
    expect(await rowSetProvider.hasMore()).to.be.false;

    // it should use retry policy for all requests
    expect((context.connectionProvider.getRetryPolicy as SinonStub).called).to.be.true;
    expect(context.invokeWithRetryStub.called).to.be.true;
    expect(rowCount).to.equal(1);
  });

  it('should handle LZ4 compressed data', async () => {
    const context = new ClientContextStub();

    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      lz4Compressed: true,
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    const expectedBatch = Buffer.concat([sampleArrowSchema, sampleArrowBatch]);

    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(compressFrameSync(expectedBatch), { status: 200 }),
    }));

    expect(await rowSetProvider.hasMore()).to.be.true;

    const { batches } = await result.fetchNext({ limit: 10000 });
    expect(await rowSetProvider.hasMore()).to.be.false;

    // it should use retry policy for all requests
    expect((context.connectionProvider.getRetryPolicy as SinonStub).called).to.be.true;
    expect(context.invokeWithRetryStub.called).to.be.true;
    expect(batches).to.deep.eq([expectedBatch]);
  });

  it('should handle HTTP errors', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });

    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(Buffer.concat([sampleArrowSchema, sampleArrowBatch]), { status: 500 }),
    }));

    try {
      await result.fetchNext({ limit: 10000 });
      expect.fail('It should throw an error');
    } catch (error) {
      if (error instanceof AssertionError || !(error instanceof Error)) {
        throw error;
      }
      expect(error.message).to.contain('Internal Server Error');
      // it should use retry policy for all requests
      expect((context.connectionProvider.getRetryPolicy as SinonStub).called).to.be.true;
      expect(context.invokeWithRetryStub.callCount).to.be.equal(1);
    }
  });

  it('should add download context and HTTP status to RetryError when retries are exhausted', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => {
      throw new RetryError(RetryErrorCode.AttemptsExceeded, {
        request: new Request('http://example.com/result/1'),
        response: new Response('', { status: 500, statusText: 'Internal Server Error' }),
      });
    });

    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }

    expect(thrown).to.be.instanceOf(RetryError);
    expect(thrown.errorCode).to.be.equal(RetryErrorCode.AttemptsExceeded);
    expect(thrown.message).to.contain('CloudFetch');
    expect(thrown.message).to.contain('HTTP 500');
    expect(thrown.message).to.contain('Internal Server Error');
    expect(thrown.message).to.contain('Max retry count exceeded');
    expect(thrown.stack.split('\n')[0]).to.be.equal(`Error: ${thrown.message}`);
    expect(thrown.stack).to.not.contain('describeDownloadError');
  });

  it('should add download context and HTTP status to RetryError when retry timeout is exceeded', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => {
      throw new RetryError(RetryErrorCode.TimeoutExceeded, {
        request: new Request('http://example.com/result/1'),
        response: new Response('', { status: 503, statusText: 'Service Unavailable' }),
      });
    });

    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }

    expect(thrown).to.be.instanceOf(RetryError);
    expect(thrown.errorCode).to.be.equal(RetryErrorCode.TimeoutExceeded);
    expect(thrown.message).to.be.equal(
      'CloudFetch result download failed: Retry timeout exceeded (last error: HTTP 503: Service Unavailable)',
    );
    expect(thrown.stack.split('\n')[0]).to.be.equal(`Error: ${thrown.message}`);
  });

  it('should add download context and network error cause to RetryError when retries are exhausted', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    const originalError = new RetryError(
      RetryErrorCode.AttemptsExceeded,
      Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' }),
    );
    context.invokeWithRetryStub.callsFake(async () => {
      throw originalError;
    });

    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }

    expect(thrown).to.be.equal(originalError);
    expect(thrown.stack.split('\n')[0]).to.be.equal(`Error: ${thrown.message}`);
    expect(thrown).to.be.instanceOf(RetryError);
    expect(thrown.errorCode).to.be.equal(RetryErrorCode.AttemptsExceeded);
    expect(thrown.message).to.be.equal(
      'CloudFetch result download failed: Max retry count exceeded (last error: network error ECONNRESET)',
    );
  });

  it('should not prefix the same RetryError instance twice when it is re-thrown', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });

    const originalError = new RetryError(
      RetryErrorCode.AttemptsExceeded,
      Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' }),
    );
    context.invokeWithRetryStub.callsFake(async () => {
      throw originalError;
    });

    const expectedMessage =
      'CloudFetch result download failed: Max retry count exceeded (last error: network error ECONNRESET)';

    for (let i = 0; i < 2; i += 1) {
      const result = new CloudFetchResultHandler(context, new ResultsProviderStub([sampleRowSet1], undefined), {
        status: { statusCode: TStatusCode.SUCCESS_STATUS },
      });

      let thrown: any;
      try {
        // eslint-disable-next-line no-await-in-loop
        await result.fetchNext({ limit: 10000 });
      } catch (e) {
        thrown = e;
      }

      expect(thrown).to.be.equal(originalError);
      expect(thrown.message).to.be.equal(expectedMessage);
      expect(thrown.stack.split('\n')[0]).to.be.equal(`Error: ${expectedMessage}`);
    }
  });

  it('should not leak presigned URLs from network errors into the RetryError message', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    const presignedUrl = 'https://storage.example.com/results/chunk-0?sig=SECRET_SIGNATURE&se=2026-11-06';
    const originalError = new RetryError(
      RetryErrorCode.AttemptsExceeded,
      Object.assign(new Error(`request to ${presignedUrl} failed, reason: socket hang up`), {
        code: 'ECONNRESET',
        type: 'system',
      }),
    );
    context.invokeWithRetryStub.callsFake(async () => {
      throw originalError;
    });

    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }

    expect(thrown).to.be.equal(originalError);
    expect(thrown.message).to.contain('ECONNRESET');
    expect(thrown.message).to.not.contain('SECRET_SIGNATURE');
    expect(thrown.message).to.not.contain('storage.example.com');
    expect(thrown.stack.split('\n')[0]).to.not.contain('SECRET_SIGNATURE');
  });

  it('should use the network error type when no code is available', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    const originalError = new RetryError(
      RetryErrorCode.AttemptsExceeded,
      Object.assign(new Error('request to https://storage.example.com/x?sig=SECRET failed'), { type: 'aborted' }),
    );
    context.invokeWithRetryStub.callsFake(async () => {
      throw originalError;
    });

    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }

    expect(thrown).to.be.equal(originalError);
    expect(thrown.message).to.be.equal(
      'CloudFetch result download failed: Max retry count exceeded (last error: network error (aborted))',
    );
  });

  it('should preserve the original node-fetch request/response payload of a RetryError', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    const presignedUrl = 'https://storage.example.com/results/chunk-0?sig=SECRET_SIGNATURE&se=2026-11-06';
    const request = new Request(presignedUrl);
    const response = new Response('', { status: 503, statusText: 'Service Unavailable', url: presignedUrl } as any);
    const payload = { request, response };
    const originalError = new RetryError(RetryErrorCode.AttemptsExceeded, payload);
    context.invokeWithRetryStub.callsFake(async () => {
      throw originalError;
    });

    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }

    expect(thrown).to.be.equal(originalError);
    expect(thrown).to.be.instanceOf(RetryError);
    expect(thrown.errorCode).to.be.equal(RetryErrorCode.AttemptsExceeded);
    expect(thrown.message).to.contain('HTTP 503: Service Unavailable');
    expect(thrown.message).to.not.contain('SECRET_SIGNATURE');
    expect(thrown.payload).to.be.equal(payload);
    expect(thrown.payload.request).to.be.equal(request);
    expect(thrown.payload.response).to.be.equal(response);
    expect(thrown.payload.response).to.be.instanceOf(Response);
  });

  it('should re-throw errors other than RetryError unchanged', async () => {
    const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    const originalError = Object.assign(new Error('unable to verify the first certificate'), {
      code: 'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
    });
    const originalMessage = originalError.message;
    const originalStack = originalError.stack;
    context.invokeWithRetryStub.callsFake(async () => {
      throw originalError;
    });

    let thrown: any;
    try {
      await result.fetchNext({ limit: 10000 });
    } catch (e) {
      thrown = e;
    }

    expect(thrown).to.be.equal(originalError);
    expect(thrown.code).to.be.equal('UNABLE_TO_VERIFY_LEAF_SIGNATURE');
    expect(thrown.message).to.be.equal(originalMessage);
    expect(thrown.stack).to.be.equal(originalStack);
  });

  it('should handle expired links', async () => {
    const context = new ClientContextStub();
    const rowSetProvider = new ResultsProviderStub([sampleExpiredRowSet], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(Buffer.concat([sampleArrowSchema, sampleArrowBatch]), { status: 200 }),
    }));

    // There are two link in the batch - first one is valid and second one is expired
    // The first fetch has to be successful, and the second one should fail
    await result.fetchNext({ limit: 10000 });

    try {
      await result.fetchNext({ limit: 10000 });
      expect.fail('It should throw an error');
    } catch (error) {
      if (error instanceof AssertionError || !(error instanceof Error)) {
        throw error;
      }
      expect(error.message).to.contain('CloudFetch link has expired');
      // it should use retry policy for all requests
      expect((context.connectionProvider.getRetryPolicy as SinonStub).called).to.be.true;
      // Row set contains a one valid and one expired link; only valid link should be requested
      expect(context.invokeWithRetryStub.callCount).to.be.equal(1);
    }
  });

  it('should handle data without LZ4 compression', async () => {
    const context = new ClientContextStub();
    const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);

    const result = new CloudFetchResultHandler(context, rowSetProvider, {
      lz4Compressed: false,
      status: { statusCode: TStatusCode.SUCCESS_STATUS },
    });

    context.invokeWithRetryStub.callsFake(async () => ({
      request: new Request('localhost'),
      response: new Response(sampleArrowBatch, { status: 200 }), // Return only the batch
    }));

    const { batches } = await result.fetchNext({ limit: 10000 });

    // Ensure the batches array matches the expected structure
    expect(batches).to.deep.eq([sampleArrowBatch]);
  });

  [Buffer.alloc(0), Buffer.from([0, 255, 128, 42]), Buffer.from([99, 0, 255, 128, 42, 98]).subarray(1, 5)].forEach(
    (body, index) => {
      it(`should reuse the fallback response buffer without copying (${index})`, async () => {
        const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
        const rowSetProvider = new ResultsProviderStub([sampleRowSet1], undefined);
        const result = new CloudFetchResultHandler(context, rowSetProvider, {
          lz4Compressed: false,
          status: { statusCode: TStatusCode.SUCCESS_STATUS },
        });
        const response = new Response(body, { status: 200 });
        const buffer = sinon.spy(response, 'buffer');
        const arrayBuffer = sinon.spy(response, 'arrayBuffer');
        context.invokeWithRetryStub.resolves({ request: new Request('localhost'), response });

        const { batches, rowCount } = await result.fetchNext({ limit: 10000 });

        expect(batches).to.have.lengthOf(1);
        expect(batches[0]).to.equal(body);
        expect(batches[0].byteLength).to.equal(body.byteLength);
        expect(rowCount).to.equal(1);
        expect(buffer.calledOnce).to.be.true;
        expect(arrayBuffer.called).to.be.false;
      });
    },
  );

  describe('response body retention', () => {
    function createHandler(response: Response) {
      const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
      context.invokeWithRetryStub.resolves({ request: new Request('http://localhost'), response });
      return new CloudFetchResultHandler(context, new ResultsProviderStub([createRowSet(1)], undefined), {
        status: { statusCode: TStatusCode.SUCCESS_STATUS },
      });
    }

    it('releases consumed body listeners without removing existing or later listeners', async () => {
      const body = new PassThrough();
      const response = new Response(body);
      const existing = ['data', 'end', 'error'].map((event) => {
        const listener = sinon.spy();
        body.on(event, listener);
        return listener;
      });
      const later = sinon.spy();
      body.once('data', () => body.on('error', later));
      const errorsBefore = body.listeners('error');
      const handler = createHandler(response);
      setImmediate(() => {
        body.write(sampleArrowSchema);
        body.end(sampleArrowBatch);
      });

      const batch = await handler.fetchNext({ limit: 10000 });
      // The batch is handed out as soon as it arrives; the reader's listeners go once the body ends, which the
      // next fetchNext waits for
      expect(await handler.fetchNext({ limit: 10000 })).to.deep.eq({ batches: [], rowCount: 0 });

      expect(batch.batches).to.deep.eq([sampleArrowSchema, sampleArrowBatch]);
      expect(body.listeners('data')).to.deep.eq([existing[0]]);
      expect(body.listeners('end')).to.deep.eq([existing[1]]);
      expect(body.listeners('error')).to.deep.eq([...errorsBefore, later]);
      body.emit('error', new Error('late stream error'));
      expect(existing[2].calledOnce).to.be.true;
      expect(later.calledOnce).to.be.true;
    });

    it('releases body reader listeners when consumption rejects', async () => {
      const body = new PassThrough();
      const response = new Response(body);
      const errorsBefore = body.listeners('error');
      const handler = createHandler(response);
      setImmediate(() => {
        body.write(sampleArrowSchema);
        body.destroy(new Error('body interrupted'));
      });

      let thrown: any;
      try {
        await handler.fetchNext({ limit: 10000 });
      } catch (error) {
        thrown = error;
      }

      // Same error as node-fetch's own body reader, which the retry policy treats as a network error
      expect(thrown).to.be.instanceOf(FetchError);
      expect(thrown.type).to.eq('system');
      expect(thrown.message).to.eq('Invalid response body while trying to fetch : body interrupted');
      expect(body.listenerCount('data')).to.eq(0);
      expect(body.listenerCount('end')).to.eq(0);
      expect(body.listeners('error')).to.deep.eq(errorsBefore);
    });

    it('handles late body errors without application error handlers or unhandled rejections', function () {
      this.timeout(15000);
      const repoRoot = path.resolve(__dirname, '../../..');
      const handlerPath = path.join(repoRoot, 'lib/result/CloudFetchResultHandler');
      const script = `
        const assert = require('assert').strict;
        const { PassThrough } = require('stream');
        const { Response } = require('node-fetch');
        const Handler = require(${JSON.stringify(handlerPath)}).default;
        (async () => {
          const body = new PassThrough();
          const response = new Response(body);
          const originalErrors = body.listeners('error');
          assert.equal(originalErrors.length, 1);
          const reading = Handler.prototype.readBody.call({}, response);
          body.end(Buffer.from('result bytes'));
          assert.equal((await reading).toString(), 'result bytes');
          assert.equal(response.bodyUsed, true);
          assert.equal(body.listenerCount('data'), 0);
          assert.equal(body.listenerCount('end'), 0);
          await new Promise((resolve) => setImmediate(() => {
            body.emit('error', new Error('late body error'));
            resolve();
          }));
          await new Promise((resolve) => setImmediate(resolve));
          assert.deepEqual(body.listeners('error'), originalErrors);
          process.stdout.write('late body error handled\\n');
        })().catch((error) => { console.error(error); process.exitCode = 1; });
      `;
      const output = execFileSync(
        process.execPath,
        ['--unhandled-rejections=strict', '--require', require.resolve('ts-node/register'), '-e', script],
        { cwd: repoRoot, encoding: 'utf8', timeout: 10000, stdio: 'pipe' },
      );
      expect(output).to.eq('late body error handled\n');
    });

    describe('over HTTPS keep-alive', () => {
      let server: https.Server | undefined;
      let agent: https.Agent | undefined;

      afterEach(async () => {
        agent?.destroy();
        agent = undefined;
        if (server) {
          server.closeAllConnections();
          await new Promise<void>((resolve) => {
            server!.close(() => resolve());
          });
          server = undefined;
        }
      });

      // Real node-fetch, HttpRetryPolicy and a keep-alive https.Agent: the pooled TLS socket keeps its first request
      // alive (see readBody), so only this path shows whether the downloaded body can be collected.
      it('lets the downloaded body be garbage-collected while its TLS socket stays pooled', async function () {
        this.timeout(15000);
        const certificate = createLocalhostCertificate();
        if (!certificate) {
          this.skip(); // openssl is not available
        }
        const payload = Buffer.alloc(1024 * 1024, 7);
        server = https.createServer({ cert: certificate.cert, key: certificate.key }, (req, res) => res.end(payload));
        await new Promise<void>((resolve) => {
          server!.listen(0, '127.0.0.1', () => resolve());
        });
        agent = new https.Agent({ keepAlive: true, ca: certificate.cert });
        const fileLink = `https://127.0.0.1:${(server.address() as AddressInfo).port}/chunk`;

        const context = new BaseClientContextStub({ cloudFetchConcurrentDownloads: 1, retriesTimeout: 10000 });
        sinon.stub(context.connectionProvider, 'getAgent').resolves(agent);
        sinon.stub(context.connectionProvider, 'getRetryPolicy').callsFake(async () => new HttpRetryPolicy(context));

        const downloaded = await (async () => {
          const rowSet: TRowSet = {
            startRowOffset: new Int64(0),
            rows: [],
            resultLinks: [
              {
                fileLink,
                expiryTime: new Int64(defaultLinkExpiryTime),
                rowCount: new Int64(1),
                startRowOffset: new Int64(0),
                bytesNum: new Int64(0),
              },
            ],
          };
          const handler = new CloudFetchResultHandler(context, new ResultsProviderStub([rowSet], undefined), {
            lz4Compressed: false,
            status: { statusCode: TStatusCode.SUCCESS_STATUS },
          });
          const batch = await handler.fetchNext({ limit: 10000 });
          expect(batch.batches).to.have.length(1);
          expect(batch.batches[0].equals(payload)).to.be.true;
          return new WeakRef(batch.batches[0]);
        })();

        expect(Object.values(agent.freeSockets).flat()).to.have.length(1);
        await collectGarbage();
        expect(downloaded.deref()).to.be.undefined;
      });
    });
  });

  describe('streamed record batches', () => {
    // A handler over one stream body per link, and a converter over the handler
    function createPipeline(rowSet: TRowSet, bodies: Array<PassThrough>) {
      const context = new ClientContextStub({ cloudFetchConcurrentDownloads: 1 });
      context.invokeWithRetryStub.callsFake(async () => ({
        request: new Request('http://localhost'),
        response: new Response(bodies.shift()),
      }));
      const source = new ResultsProviderStub([rowSet], undefined);
      const handler = new CloudFetchResultHandler(context, source, {
        lz4Compressed: false,
        status: { statusCode: TStatusCode.SUCCESS_STATUS },
      });
      const converter = new ArrowResultConverter(context, handler, { schema: idThriftSchema });
      return { context, source, handler, converter };
    }

    it('returns the first record batch before the rest of the file arrives', async () => {
      const [schema, messageA, messageB, end] = encodeMessages([batchA, batchB]);
      const first = new PassThrough();
      const second = new PassThrough();
      const { converter } = createPipeline(createRowSet(7, 3), [first, second]);

      first.write(Buffer.concat([schema, messageA]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));

      first.end(Buffer.concat([messageB, end]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(4, 3));

      second.end(Buffer.concat(encodeMessages([batchC])));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(7, 3));
      expect(await converter.hasMore()).to.be.false;
    });

    it('returns an empty body as one empty buffer with the link row count', async () => {
      const body = new PassThrough();
      const { handler } = createPipeline(createRowSet(5), [body]);

      body.end();
      expect(await handler.fetchNext({ limit: 10000 })).to.deep.eq({ batches: [Buffer.alloc(0)], rowCount: 5 });
    });

    it('returns the bytes from an unexpected message on as one buffer with the rows left', async () => {
      const [schema, messageA, end] = encodeMessages([batchA]);
      const body = new PassThrough();
      const { handler } = createPipeline(createRowSet(10), [body]);

      // A second schema where a record batch is expected
      body.write(Buffer.concat([schema, messageA, schema]));
      expect(await handler.fetchNext({ limit: 10000 })).to.deep.eq({ batches: [schema, messageA], rowCount: 4 });

      body.end(end);
      expect(await handler.fetchNext({ limit: 10000 })).to.deep.eq({
        batches: [schema, Buffer.concat([schema, end])],
        rowCount: 6,
      });
    });

    describe('matches the whole-file decode of every type', () => {
      const [fixtureBatch] = RecordBatchReader.from([
        fixtureArrowNT.arrowSchema,
        fixtureArrowNT.rowSets[0].arrowBatches![0].batch,
      ]).readAll();
      const replaceColumns = (replace: (index: number) => any) =>
        new RecordBatch(
          fixtureBatch.schema,
          makeData({
            type: fixtureBatch.data.type,
            length: 1,
            nullCount: 0,
            children: fixtureBatch.schema.fields.map((field, index) => replace(index)),
          }),
        );
      const emptyStrings = replaceColumns((index) => {
        const { type } = fixtureBatch.schema.fields[index];
        return type instanceof Utf8 ? vectorFromArray([''], type).data[0] : fixtureBatch.data.children[index];
      });
      const nulls = replaceColumns((index) => vectorFromArray([null], fixtureBatch.schema.fields[index].type).data[0]);
      const batches = [fixtureBatch, fixtureBatch.slice(0, 0), emptyStrings, nulls, fixtureBatch];
      const messages = encodeMessages(batches);
      const stream = Buffer.concat(messages);
      const rowCount = 4;

      // Offsets at which the body is split into chunks
      const chunkings: Record<string, Array<number>> = {
        'one byte at a time': Array.from({ length: stream.length }, (unused, index) => index),
        'chunks splitting each length prefix': [
          0,
          ...messages.map((message, index) =>
            messages.slice(0, index).reduce((offset, previous) => offset + previous.length, 3),
          ),
        ],
        '64 KB chunks': Array.from({ length: Math.ceil(stream.length / 65536) }, (unused, index) => index * 65536),
      };
      const options = [
        { rowMode: 'object' as const, preserveBigNumericPrecision: false },
        { rowMode: 'object' as const, preserveBigNumericPrecision: true },
        { rowMode: 'array' as const, preserveBigNumericPrecision: false },
        { rowMode: 'array' as const, preserveBigNumericPrecision: true },
      ];

      for (const [name, offsets] of Object.entries(chunkings)) {
        for (const converterOptions of options) {
          it(`${name}, ${JSON.stringify(converterOptions)}`, async () => {
            const context = new BaseClientContextStub();
            const wholeFile = new ArrowResultConverter(
              context,
              new ResultsProviderStub([{ batches: [stream], rowCount }], { batches: [], rowCount: 0 }),
              { schema: fixtureArrowNT.schema },
              converterOptions,
            );
            const expected = await fetchAllRows(wholeFile);
            expect(expected).to.have.lengthOf(rowCount);
            expect(Object.values(expected[1])).to.include('');
            expect(Object.values(expected[2]).every((value) => value === null)).to.be.true;

            const body = new PassThrough();
            const { handler } = createPipeline(createRowSet(rowCount), [body]);
            const fetchNext = sinon.spy(handler, 'fetchNext');
            const streamed = new ArrowResultConverter(
              context,
              handler,
              { schema: fixtureArrowNT.schema },
              converterOptions,
            );
            offsets.forEach((offset, index) => body.write(stream.subarray(offset, offsets[index + 1])));
            body.end();

            expect(await fetchAllRows(streamed)).to.deep.eq(expected);
            const handedOut = await Promise.all(fetchNext.returnValues);
            expect(handedOut[0].batches[0]).to.deep.eq(messages[0]);
            expect(handedOut.reduce((sum, item) => sum + item.rowCount, 0)).to.eq(rowCount);
          });
        }
      }
    });

    it('stops at the link row count inside a later record batch', async () => {
      const [schema, messageA, messageB, messageC, end] = encodeMessages([batchA, batchB, batchC]);
      const body = new PassThrough();
      const { handler, converter } = createPipeline(createRowSet(6), [body]);
      const fetchNext = sinon.spy(handler, 'fetchNext');

      body.write(Buffer.concat([schema, messageA]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));
      body.end(Buffer.concat([messageB, messageC, end]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(4, 2));
      expect(await converter.hasMore()).to.be.false;

      const handedOut = await Promise.all(fetchNext.returnValues);
      expect(handedOut.map((item) => item.rowCount).filter((rowCount) => rowCount > 0)).to.deep.eq([4, 2]);
    });

    it('returns every row of a file with fewer rows than its link row count', async () => {
      const body = new PassThrough();
      const { converter } = createPipeline(createRowSet(100), [body]);
      body.end(Buffer.concat(encodeMessages([batchA, batchB, batchC])));

      expect(await fetchAllRows(converter)).to.deep.eq(idRows(0, 10));
      expect(await converter.hasMore()).to.be.false;
    });

    it('returns a file with a dictionary-encoded column whole', async () => {
      const table = new Table({ name: vectorFromArray(['a', 'b', 'a'], new Dictionary(new Utf8(), new Int32())) });
      const stream = Buffer.from(tableToIPC(table, 'stream'));
      const body = new PassThrough();
      const { handler } = createPipeline(createRowSet(3), [body]);
      body.write(stream.subarray(0, 100));
      body.end(stream.subarray(100));

      expect(await handler.fetchNext({ limit: 10000 })).to.deep.eq({ batches: [stream], rowCount: 3 });
    });

    it('settles overlapping hasMore and fetchNext calls waiting on the same file', async () => {
      const [schema, messageA, messageB, end] = encodeMessages([batchA, batchB]);
      const body = new PassThrough();
      const { converter } = createPipeline(createRowSet(7), [body]);

      body.write(Buffer.concat([schema, messageA]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));
      const pending = Promise.all([converter.hasMore(), converter.hasMore(), converter.fetchNext({ limit: 10000 })]);
      body.end(Buffer.concat([messageB, end]));

      expect(await pending).to.deep.eq([true, true, idRows(4, 3)]);
      expect(await converter.hasMore()).to.be.false;
    });

    it('requests results once per file and downloads the next file once the current one is read', async () => {
      const [schema, messageA, messageB, messageC, end] = encodeMessages([batchA, batchB, batchC]);
      const first = new PassThrough();
      const second = new PassThrough();
      const { context, source, converter } = createPipeline(createRowSet(10, 4), [first, second]);
      const sourceFetchNext = sinon.spy(source, 'fetchNext');

      first.write(Buffer.concat([schema, messageA]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));
      first.write(messageB);
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(4, 3));
      first.end(Buffer.concat([messageC, end]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(7, 3));
      expect(sourceFetchNext.callCount).to.eq(1);
      expect(context.invokeWithRetryStub.callCount).to.eq(1);

      second.end(Buffer.concat([schema, messageA, end]));
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));
      expect(await converter.hasMore()).to.be.false;
      expect(sourceFetchNext.callCount).to.eq(2);
      expect(context.invokeWithRetryStub.callCount).to.eq(2);
    });
  });

  describe('download deadline', () => {
    let server: http.Server | undefined;

    afterEach(async () => {
      if (server) {
        server.closeAllConnections();
        await new Promise<void>((resolve) => {
          server!.close(() => resolve());
        });
        server = undefined;
      }
    });

    async function startServer(handler: http.RequestListener): Promise<string> {
      server = http.createServer(handler);
      await new Promise<void>((resolve) => {
        server!.listen(0, '127.0.0.1', () => resolve());
      });
      return `http://127.0.0.1:${(server.address() as AddressInfo).port}/chunk`;
    }

    // Real `HttpRetryPolicy` and node-fetch against a local server, so the deadline is exercised
    // across actual attempts, backoff sleeps and sockets.
    function createHandler(fileLink: string, configOverrides: Partial<ClientConfig>) {
      const context = new BaseClientContextStub({ cloudFetchConcurrentDownloads: 1, ...configOverrides });
      sinon.stub(context.connectionProvider, 'getRetryPolicy').callsFake(async () => new HttpRetryPolicy(context));
      const rowSet: TRowSet = {
        startRowOffset: new Int64(0),
        rows: [],
        resultLinks: [
          {
            fileLink,
            expiryTime: new Int64(defaultLinkExpiryTime),
            rowCount: new Int64(1),
            startRowOffset: new Int64(0),
            bytesNum: new Int64(0),
          },
        ],
      };
      return new CloudFetchResultHandler(context, new ResultsProviderStub([rowSet], undefined), {
        lz4Compressed: false,
        status: { statusCode: TStatusCode.SUCCESS_STATUS },
      });
    }

    async function fetchWithin(handler: CloudFetchResultHandler, limitMs: number) {
      const startedAt = Date.now();
      let guard: NodeJS.Timeout | undefined;
      const outcome = await Promise.race([
        handler.fetchNext({ limit: 10000 }).then(
          (value) => ({ value, error: undefined as any }),
          (error) => ({ value: undefined, error }),
        ),
        new Promise<'pending'>((resolve) => {
          guard = setTimeout(() => resolve('pending'), limitMs);
        }),
      ]);
      clearTimeout(guard);
      if (outcome === 'pending') {
        throw new AssertionError(`fetchNext did not settle within ${limitMs}ms`);
      }
      return { ...outcome, elapsedMs: Date.now() - startedAt };
    }

    it('should decode a pooled Arrow response read inside the retry callback', async () => {
      const body = Buffer.concat([sampleArrowSchema, sampleArrowBatch]);
      const url = await startServer((req, res) => res.end(body));
      const handler = createHandler(url, { retriesTimeout: 1000 });
      const buffer = sinon.spy(Response.prototype, 'buffer');
      const arrayBuffer = sinon.spy(Response.prototype, 'arrayBuffer');
      const fetchNext = sinon.spy(handler, 'fetchNext');
      const converter = new ArrowResultConverter(new BaseClientContextStub(), handler, {
        schema: {
          columns: [
            {
              columnName: '1',
              typeDesc: { types: [{ primitiveEntry: { type: TTypeId.INT_TYPE } }] },
              position: 1,
            },
          ],
        },
      });

      try {
        expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq([{ 1: 1 }]);
        // The stream body is split into its messages as it arrives instead of being buffered whole
        expect(buffer.called).to.be.false;
        expect(arrayBuffer.called).to.be.false;
        const { batches } = await fetchNext.firstCall.returnValue;
        expect(batches).to.deep.eq([sampleArrowSchema, sampleArrowBatch]);
        // Small messages are copied into pooled buffers, which Arrow decodes in place
        batches.forEach((message) => expect(message.buffer.byteLength).to.be.gt(message.length));
      } finally {
        fetchNext.restore();
        arrayBuffer.restore();
        buffer.restore();
      }
    });

    it('should fail a download whose response headers never arrive with a timeout error', async () => {
      const closedRequests: Array<Promise<void>> = [];
      const url = await startServer((req) => {
        // Accept the GET and never respond
        closedRequests.push(new Promise((resolve) => req.socket.once('close', () => resolve())));
      });
      const handler = createHandler(url, { retriesTimeout: 300 });

      const { error, elapsedMs } = await fetchWithin(handler, 1500);

      expect(error).to.be.instanceOf(RetryError);
      expect(error.errorCode).to.be.equal(RetryErrorCode.TimeoutExceeded);
      expect(error.message).to.be.equal('CloudFetch result download failed: Retry timeout exceeded');
      expect(elapsedMs).to.be.gte(250);
      expect(elapsedMs).to.be.lt(1000);
      // The stalled request is aborted, not left hanging
      expect(closedRequests.length).to.be.equal(1);
      await closedRequests[0];
    });

    it('should fail a download whose response body stalls with a timeout error', async () => {
      const url = await startServer((req, res) => {
        res.writeHead(200, { 'Content-Length': '1000' });
        res.write(Buffer.alloc(10));
        // ...and never send the rest
      });
      const handler = createHandler(url, { retriesTimeout: 300 });

      const { error, elapsedMs } = await fetchWithin(handler, 1500);

      expect(error).to.be.instanceOf(RetryError);
      expect(error.errorCode).to.be.equal(RetryErrorCode.TimeoutExceeded);
      expect(elapsedMs).to.be.lt(1000);
    });

    it('should include retry backoff in the deadline and report the last error', async function () {
      this.timeout(5000);
      let hits = 0;
      const url = await startServer((req, res) => {
        hits += 1;
        res.writeHead(503, 'Service Unavailable');
        res.end();
      });
      // The first backoff (2 * retryDelayMin = 2s) alone outlasts the 300ms budget
      const handler = createHandler(url, { retriesTimeout: 300, retryDelayMin: 1000, retryMaxAttempts: 100 });
      const setTimeoutSpy = sinon.spy(global, 'setTimeout');
      const clearTimeoutSpy = sinon.spy(global, 'clearTimeout');

      let outcome: Awaited<ReturnType<typeof fetchWithin>>;
      let backoffTimers: Array<NodeJS.Timeout>;
      try {
        outcome = await fetchWithin(handler, 1500);
        backoffTimers = setTimeoutSpy
          .getCalls()
          .filter((call) => call.args[1] === 2000)
          .map((call) => call.returnValue);
      } finally {
        setTimeoutSpy.restore();
        clearTimeoutSpy.restore();
      }
      const { error, elapsedMs } = outcome;

      // The deadline cancels the pending backoff sleep instead of leaving its timer to keep Node alive
      expect(backoffTimers).to.have.length(1);
      expect(clearTimeoutSpy.calledWith(backoffTimers[0])).to.be.true;

      expect(error).to.be.instanceOf(RetryError);
      expect(error.errorCode).to.be.equal(RetryErrorCode.TimeoutExceeded);
      expect(error.message).to.be.equal(
        'CloudFetch result download failed: Retry timeout exceeded (last error: HTTP 503: Service Unavailable)',
      );
      expect(elapsedMs).to.be.lt(1000);
      expect(hits).to.be.equal(1);

      // The cancelled backoff ends the retry loop instead of sending another request
      await new Promise((resolve) => {
        setTimeout(resolve, 100);
      });
      expect(hits).to.be.equal(1);
    });

    it('should not fail a download that completes within the deadline', async () => {
      const body = Buffer.concat([sampleArrowSchema, sampleArrowBatch]);
      const url = await startServer((req, res) => {
        // Slow but progressing: send the body in two parts
        res.writeHead(200, { 'Content-Length': `${body.length}` });
        res.write(body.subarray(0, 10));
        setTimeout(() => res.end(body.subarray(10)), 100);
      });
      const handler = createHandler(url, { retriesTimeout: 1000 });

      const { value, error } = await fetchWithin(handler, 1500);

      expect(error).to.be.undefined;
      expect(value?.batches).to.deep.eq([sampleArrowSchema, sampleArrowBatch]);
    });

    it('should clamp a retriesTimeout that is too large for a timer instead of disabling the deadline', async () => {
      const body = Buffer.concat([sampleArrowSchema, sampleArrowBatch]);
      const url = await startServer((req, res) => {
        res.end(body);
      });
      const handler = createHandler(url, { retriesTimeout: 30 * 24 * 60 * 60 * 1000 });
      const setTimeoutSpy = sinon.spy(global, 'setTimeout');
      try {
        const { error } = await fetchWithin(handler, 1500);
        expect(error).to.be.undefined;
        expect(setTimeoutSpy.calledWith(sinon.match.func, 2 ** 31 - 1)).to.be.true;
      } finally {
        setTimeoutSpy.restore();
      }
    });

    it('should not enforce a deadline when retriesTimeout is not positive', async () => {
      const body = Buffer.concat([sampleArrowSchema, sampleArrowBatch]);
      const url = await startServer((req, res) => {
        setTimeout(() => res.end(body), 100);
      });
      const handler = createHandler(url, { retriesTimeout: 0 });

      const { value, error } = await fetchWithin(handler, 1500);

      expect(error).to.be.undefined;
      expect(value?.batches).to.deep.eq([sampleArrowSchema, sampleArrowBatch]);
    });

    describe('when a streamed body fails', () => {
      class RecordingRetryPolicy extends HttpRetryPolicy {
        public readonly networkErrors: Array<any> = [];

        protected isRetryableNetworkError(error: unknown): boolean {
          this.networkErrors.push(error);
          return super.isRetryableNetworkError(error);
        }
      }

      // A converter over a handler for one file at `fileLink`, with a real retry policy
      function createConverter(fileLink: string, rowCount: number, configOverrides: Partial<ClientConfig>) {
        const context = new BaseClientContextStub({ cloudFetchConcurrentDownloads: 1, ...configOverrides });
        const retryPolicy = new RecordingRetryPolicy(context);
        sinon.stub(context.connectionProvider, 'getRetryPolicy').resolves(retryPolicy);
        const emitCloudFetchChunk = sinon.spy();
        context.telemetryEmitter = { emitCloudFetchChunk } as unknown as TelemetryEventEmitter;
        const rowSet = createRowSet(rowCount);
        rowSet.resultLinks![0].fileLink = fileLink;
        const handler = new CloudFetchResultHandler(
          context,
          new ResultsProviderStub([rowSet], undefined),
          { lz4Compressed: false, status: { statusCode: TStatusCode.SUCCESS_STATUS } },
          'statement-1',
        );
        const converter = new ArrowResultConverter(context, handler, { schema: idThriftSchema });
        return { handler, converter, retryPolicy, emitCloudFetchChunk };
      }

      const messages = encodeMessages([batchA, batchB, batchC]);
      const body = Buffer.concat(messages);
      const schemaAndA = Buffer.concat(messages.slice(0, 2));
      const retryConfig = { retryDelayMin: 1, retryDelayMax: 10, retriesTimeout: 5000 };

      it('retries a body that fails with the rest of the rows', async () => {
        let attempts = 0;
        let resetFirstAttempt = () => {};
        const url = await startServer((req, res) => {
          attempts += 1;
          res.writeHead(200, { 'Content-Length': `${body.length}` });
          if (attempts === 1) {
            res.write(schemaAndA);
            resetFirstAttempt = () => res.socket!.resetAndDestroy();
          } else {
            res.end(body);
          }
        });
        const { converter, retryPolicy, emitCloudFetchChunk } = createConverter(url, 10, retryConfig);

        expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));
        resetFirstAttempt();

        expect(await fetchAllRows(converter)).to.deep.eq(idRows(4, 6));
        expect(attempts).to.eq(2);
        expect(retryPolicy.networkErrors).to.have.lengthOf(1);
        expect(retryPolicy.networkErrors[0]).to.be.instanceOf(FetchError);
        expect(retryPolicy.networkErrors[0].type).to.eq('system');
        expect(retryPolicy.networkErrors[0].code).to.eq('ECONNRESET');
        expect(emitCloudFetchChunk.calledOnce).to.be.true;
        expect(emitCloudFetchChunk.firstCall.args[0]).to.include({ chunkIndex: 0, bytes: body.length });
      });

      it('retries a body that failed before it was read', async () => {
        let attempts = 0;
        const url = await startServer((req, res) => {
          attempts += 1;
          res.end(body);
        });
        const { handler, converter, retryPolicy, emitCloudFetchChunk } = createConverter(url, 10, retryConfig);
        // The first body fails and emits all its events before it is read, like a connection that breaks in
        // the same socket read as the response headers
        const readBodyInto = (handler as any).readBodyInto.bind(handler);
        sinon.stub(handler as any, 'readBodyInto').callsFake(async (response: any, file: any) => {
          if (attempts === 1) {
            const responseBody: PassThrough = response.body;
            const closed = new Promise((resolve) => {
              responseBody.once('close', resolve);
            });
            responseBody.destroy(Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }));
            await closed;
          }
          return readBodyInto(response, file);
        });

        const startedAt = Date.now();
        expect(await fetchAllRows(converter)).to.deep.eq(idRows(0, 10));
        expect(Date.now() - startedAt).to.be.lt(1000);
        expect(attempts).to.eq(2);
        expect(retryPolicy.networkErrors).to.have.lengthOf(1);
        expect(retryPolicy.networkErrors[0]).to.be.instanceOf(FetchError);
        expect(retryPolicy.networkErrors[0].type).to.eq('system');
        expect(retryPolicy.networkErrors[0].code).to.eq('ECONNRESET');
        expect(emitCloudFetchChunk.calledOnce).to.be.true;
        expect(emitCloudFetchChunk.firstCall.args[0]).to.include({ chunkIndex: 0, bytes: body.length });
      });

      it('throws the download error once retries are exhausted', async () => {
        let attempts = 0;
        let resetFirstAttempt = () => {};
        const url = await startServer((req, res) => {
          attempts += 1;
          if (attempts === 1) {
            res.writeHead(200, { 'Content-Length': `${body.length}` });
            res.write(schemaAndA);
            resetFirstAttempt = () => res.socket!.resetAndDestroy();
          } else {
            req.socket.resetAndDestroy();
          }
        });
        const { handler, converter } = createConverter(`${url}?sig=SECRET_SIGNATURE`, 10, {
          ...retryConfig,
          retryMaxAttempts: 2,
        });
        const fetchNext = sinon.spy(handler, 'fetchNext');

        expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));
        resetFirstAttempt();
        // Reading ahead fails, but the error is thrown by the next `fetchNext`
        expect(await converter.hasMore()).to.be.true;
        let thrown: any;
        try {
          await converter.fetchNext({ limit: 10000 });
        } catch (error) {
          thrown = error;
        }

        expect(thrown).to.be.instanceOf(RetryError);
        expect(thrown).to.equal(await fetchNext.lastCall.returnValue.catch((error) => error));
        expect(thrown.errorCode).to.eq(RetryErrorCode.AttemptsExceeded);
        expect(thrown.message).to.eq(
          'CloudFetch result download failed: Max retry count exceeded (last error: network error ECONNRESET)',
        );
        expect(thrown.stack).to.not.contain('SECRET_SIGNATURE');
        expect(attempts).to.eq(2);
      });

      it('fails a body that stalls with a timeout error', async () => {
        const url = await startServer((req, res) => {
          res.writeHead(200, { 'Content-Length': `${body.length}` });
          res.write(schemaAndA);
        });
        const { converter } = createConverter(url, 10, { retriesTimeout: 300 });
        const setTimeoutSpy = sinon.spy(global, 'setTimeout');
        const clearTimeoutSpy = sinon.spy(global, 'clearTimeout');

        let thrown: any;
        let deadlineTimers: Array<NodeJS.Timeout>;
        try {
          expect(await converter.fetchNext({ limit: 10000 })).to.deep.eq(idRows(0, 4));
          try {
            await converter.fetchNext({ limit: 10000 });
          } catch (error) {
            thrown = error;
          }
          deadlineTimers = setTimeoutSpy
            .getCalls()
            .filter((call) => call.args[1] === 300)
            .map((call) => call.returnValue);
        } finally {
          setTimeoutSpy.restore();
          clearTimeoutSpy.restore();
        }

        expect(thrown).to.be.instanceOf(RetryError);
        expect(thrown.errorCode).to.eq(RetryErrorCode.TimeoutExceeded);
        expect(deadlineTimers).to.have.lengthOf(1);
        expect(clearTimeoutSpy.calledWith(deadlineTimers[0])).to.be.true;
      });
    });
  });
});
