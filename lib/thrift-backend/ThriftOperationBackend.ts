import { stringify, NIL } from 'uuid';
import {
  TGetOperationStatusResp,
  TOperationHandle,
  TSparkDirectResults,
  TGetResultSetMetadataResp,
  TSparkRowSetType,
  TCloseOperationResp,
  TOperationState,
  TStatus,
  TStatusCode,
  TTableSchema,
} from '../../thrift/TCLIService_types';
import IOperationBackend, { IOperationBackendWaitOptions } from '../contracts/IOperationBackend';
import IClientContext from '../contracts/IClientContext';
import { RowMode } from '../contracts/IDBSQLSession';
import { OperationStatus, OperationState } from '../contracts/OperationStatus';
import { ResultMetadata, ResultFormat } from '../contracts/ResultMetadata';
import Status from '../dto/Status';
import { LogLevel } from '../contracts/IDBSQLLogger';
import OperationStateError, { OperationStateErrorCode } from '../errors/OperationStateError';
import IResultsProvider from '../result/IResultsProvider';
import RowSetProvider from '../result/RowSetProvider';
import JsonResultHandler from '../result/JsonResultHandler';
import ArrowResultHandler from '../result/ArrowResultHandler';
import CloudFetchResultHandler from '../result/CloudFetchResultHandler';
import ArrowResultConverter from '../result/ArrowResultConverter';
import ResultSlicer from '../result/ResultSlicer';
import { definedOrError } from '../utils';
import HiveDriverError from '../errors/HiveDriverError';
import isObjectNotFound from './metadataErrors';
import { synthesizeThriftResultSetMetadata } from './wireSynthesis';
import getResultSchema from './resultSchema';

interface ThriftOperationBackendOptions {
  handle: TOperationHandle;
  directResults?: TSparkDirectResults;
  context: IClientContext;
  functionCatalog?: string | null;
  emptyResultOnNotFound?: TTableSchema;
  rowMode?: RowMode;
}

async function delay(ms?: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function thriftStateToOperationState(state: TOperationState | undefined | null): OperationState {
  switch (state) {
    case TOperationState.INITIALIZED_STATE:
    case TOperationState.PENDING_STATE:
      return OperationState.Pending;
    case TOperationState.RUNNING_STATE:
      return OperationState.Running;
    case TOperationState.FINISHED_STATE:
      return OperationState.Succeeded;
    case TOperationState.CANCELED_STATE:
      return OperationState.Cancelled;
    case TOperationState.CLOSED_STATE:
      return OperationState.Closed;
    case TOperationState.ERROR_STATE:
    case TOperationState.TIMEDOUT_STATE:
      return OperationState.Failed;
    case TOperationState.UKNOWN_STATE:
    default:
      return OperationState.Unknown;
  }
}

function thriftRowSetTypeToResultFormat(type: TSparkRowSetType): ResultFormat {
  switch (type) {
    case TSparkRowSetType.COLUMN_BASED_SET:
      return ResultFormat.ColumnBased;
    case TSparkRowSetType.ARROW_BASED_SET:
      return ResultFormat.ArrowBased;
    case TSparkRowSetType.URL_BASED_SET:
      return ResultFormat.UrlBased;
    default:
      throw new HiveDriverError(`Unsupported result format: ${TSparkRowSetType[type]}`);
  }
}

export default class ThriftOperationBackend implements IOperationBackend {
  private readonly context: IClientContext;

  private readonly functionCatalog?: string | null;

  private readonly emptyResultOnNotFound?: TTableSchema;

  private readonly rowMode?: RowMode;

  private readonly operationHandle: TOperationHandle;

  private readonly _data: RowSetProvider;

  private readonly closeOperation?: TCloseOperationResp;

  private metadata?: TGetResultSetMetadataResp;

  private normalizedMetadata?: TGetResultSetMetadataResp;

  private metadataPromise?: Promise<TGetResultSetMetadataResp>;

  private state: TOperationState = TOperationState.INITIALIZED_STATE;

  private operationStatus?: TGetOperationStatusResp;

  private resultHandler?: ResultSlicer<any>;

  // Closed with the operation, to abort its streamed result downloads
  private cloudFetchResultHandler?: CloudFetchResultHandler;

  // Set as soon as `close()` or `cancel()` is called, before its request completes; fetches then fail with it
  private endError?: OperationStateError;

  constructor({
    handle,
    directResults,
    context,
    functionCatalog,
    emptyResultOnNotFound,
    rowMode,
  }: ThriftOperationBackendOptions) {
    this.operationHandle = handle;
    this.context = context;
    this.functionCatalog = functionCatalog;
    this.emptyResultOnNotFound = emptyResultOnNotFound;
    this.rowMode = rowMode;
    this.setResultMetadata(directResults?.resultSetMetadata);

    const useOnlyPrefetchedResults = Boolean(directResults?.closeOperation);

    if (directResults?.operationStatus) {
      this.processOperationStatusResponse(directResults.operationStatus);
    }

    this._data = new RowSetProvider(
      this.context,
      this.operationHandle,
      [directResults?.resultSet],
      useOnlyPrefetchedResults,
      this.id,
    );
    this.closeOperation = directResults?.closeOperation;
  }

  public get id(): string {
    const operationId = this.operationHandle?.operationId?.guid;
    return operationId ? stringify(operationId) : NIL;
  }

  public get operationType() {
    return this.operationHandle.operationType;
  }

  public get dataProvider() {
    return this._data;
  }

  public hasResultSet(): boolean {
    return Boolean(this.emptyResultOnNotFound || this.operationHandle.hasResultSet);
  }

  public isFinished(): boolean {
    // `state` is updated from every status response this backend processes,
    // including the direct-results status delivered with the execute response.
    return this.state === TOperationState.FINISHED_STATE;
  }

  public async fetchChunk({
    limit,
    disableBuffering,
    isClosed,
  }: {
    limit: number;
    disableBuffering?: boolean;
    isClosed?: () => boolean;
  }): Promise<Array<object>> {
    const resultHandler = await this.getResultHandler();

    // All the library code is Promise-based, however, since Promises are microtasks,
    // enqueueing a lot of promises may block macrotasks execution for a while.
    // Usually, there are no much microtasks scheduled, however, when fetching query
    // results (especially CloudFetch ones) it's quite easy to block event loop for
    // long enough to break a lot of things. For example, with CloudFetch, after first
    // set of files are downloaded and being processed immediately one by one, event
    // loop easily gets blocked for enough time to break connection pool. `http.Agent`
    // stops receiving socket events, and marks all sockets invalid on the next attempt
    // to use them. See these similar issues that helped to debug this particular case -
    // https://github.com/nodejs/node/issues/47130 and https://github.com/node-fetch/node-fetch/issues/1735
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });

    // Mid-flight cancel/close probe. The pre-refactor facade had a
    // `failIfClosed()` between metadata-prep and the data RPC; that guard moved
    // out of the facade when fetchChunk became atomic at this layer. Restore it
    // by polling the facade's flag here and bailing before the data RPC. The
    // facade re-checks `failIfClosed()` after we return and raises the
    // user-visible OperationStateError.
    if (isClosed?.()) {
      return [];
    }
    // The facade's flag is set only once the close or cancel request succeeded; until then, this keeps a fetch that
    // started meanwhile from downloading results
    if (this.endError) {
      throw this.endError;
    }

    const rows = await resultHandler.fetchNext({ limit, disableBuffering });
    if (this.functionCatalog === undefined) {
      return rows;
    }

    // Native GetFunctions leaves FUNCTION_CAT empty; match JDBC and kernel.
    return rows.map((row) => (row === null ? row : { ...row, FUNCTION_CAT: this.functionCatalog }));
  }

  public async hasMore(): Promise<boolean> {
    const resultHandler = await this.getResultHandler();
    return resultHandler.hasMore();
  }

  public async status(progress: boolean): Promise<OperationStatus> {
    const response = await this.thriftStatusResponse(progress);
    return this.adaptOperationStatus(response);
  }

  /**
   * Thrift-specific accessor that returns the raw `TGetOperationStatusResp`.
   *
   * Used internally to drive the Thrift state machine + attach the wire
   * response to `OperationStateError`. Also called by the public
   * `DBSQLOperation.status()` facade (zero-loss fast path) so existing user
   * code that reads `taskStatus`, `numModifiedRows`, etc. continues to work
   * verbatim against the Thrift backend.
   *
   * Not declared on `IOperationBackend` — non-Thrift backends do not
   * implement it. The facade reaches it via `instanceof ThriftOperationBackend`.
   */
  public async thriftStatusResponse(progress: boolean): Promise<TGetOperationStatusResp> {
    if (this.operationStatus) {
      return this.operationStatus;
    }

    const driver = await this.context.getDriver();
    const response = await driver.getOperationStatus({
      operationHandle: this.operationHandle,
      getProgressUpdate: progress,
    });

    return this.processOperationStatusResponse(response);
  }

  public async waitUntilReady(options?: IOperationBackendWaitOptions): Promise<void> {
    if (this.state === TOperationState.FINISHED_STATE) {
      return;
    }

    let isReady = false;

    while (!isReady) {
      // eslint-disable-next-line no-await-in-loop
      const response = await this.thriftStatusResponse(Boolean(options?.progress));

      if (options?.callback) {
        // The backend-facing callback is neutral (OperationStatus). Adapt the
        // Thrift wire response down to the neutral DTO; the facade's wrapper
        // synthesizes back up to TGetOperationStatusResp for the user's
        // public Thrift-shaped callback.
        // eslint-disable-next-line no-await-in-loop
        await Promise.resolve(options.callback(this.adaptOperationStatus(response)));
      }

      switch (response.operationState) {
        case TOperationState.INITIALIZED_STATE:
        case TOperationState.PENDING_STATE:
        case TOperationState.RUNNING_STATE:
          break;

        case TOperationState.FINISHED_STATE:
          isReady = true;
          break;

        case TOperationState.CANCELED_STATE:
          throw new OperationStateError(OperationStateErrorCode.Canceled, response);

        case TOperationState.CLOSED_STATE:
          throw new OperationStateError(OperationStateErrorCode.Closed, response);

        case TOperationState.ERROR_STATE:
          throw new OperationStateError(OperationStateErrorCode.Error, response);
        case TOperationState.TIMEDOUT_STATE:
          throw new OperationStateError(OperationStateErrorCode.Timeout, response);
        case TOperationState.UKNOWN_STATE:
        default:
          throw new OperationStateError(OperationStateErrorCode.Unknown, response);
      }

      if (!isReady) {
        // eslint-disable-next-line no-await-in-loop
        await delay(100);
      }
    }
  }

  public async getResultMetadata(): Promise<ResultMetadata> {
    return this.adaptResultMetadata(await this.resultMetadataResponse());
  }

  public async getSchema(): Promise<TTableSchema | undefined> {
    return (await this.resultMetadataResponse()).schema;
  }

  public getCachedResultMetadata(): ResultMetadata | undefined {
    if (!this.normalizedMetadata) {
      return undefined;
    }
    try {
      return this.adaptResultMetadata(this.normalizedMetadata);
    } catch {
      // Missing or unsupported resultFormat; the fetch path reports that error.
      return undefined;
    }
  }

  /**
   * Thrift-specific accessor for the raw `TGetResultSetMetadataResp`.
   *
   * Called by the public `DBSQLOperation.getMetadata()` facade to preserve
   * the wire response. Internal consumers use the normalized copy.
   *
   * Not declared on `IOperationBackend` — non-Thrift backends do not implement
   * it. The facade reaches it via `instanceof ThriftOperationBackend`.
   */
  public async thriftResultMetadataResponse(): Promise<TGetResultSetMetadataResp> {
    if (this.metadata) {
      return this.metadata;
    }

    if (this.metadataPromise) {
      return this.metadataPromise;
    }

    this.metadataPromise = (async () => {
      const driver = await this.context.getDriver();
      const metadata = await driver.getResultSetMetadata({
        operationHandle: this.operationHandle,
      });
      Status.assert(metadata.status);
      this.setResultMetadata(metadata);
      return metadata;
    })();

    try {
      return await this.metadataPromise;
    } finally {
      this.metadataPromise = undefined;
    }
  }

  public async cancel(): Promise<Status> {
    this.context.getLogger().log(LogLevel.debug, `Cancelling operation with id: ${this.id}`);
    const error = new OperationStateError(OperationStateErrorCode.Canceled);
    const status = await this.endWith(error, async () => {
      const driver = await this.context.getDriver();
      return driver.cancelOperation({
        operationHandle: this.operationHandle,
      });
    });
    // Only once cancelled: after a failed cancel the results can still be read
    this.cloudFetchResultHandler?.close(error);
    return status;
  }

  public async close(): Promise<Status> {
    this.context.getLogger().log(LogLevel.debug, `Closing operation with id: ${this.id}`);
    const error = new OperationStateError(OperationStateErrorCode.Closed);
    // Even if the request below fails: results are fetched only once the operation finished, and a finished operation
    // is closed locally then
    this.cloudFetchResultHandler?.close(error);
    return this.endWith(error, async () => {
      const driver = await this.context.getDriver();
      return (
        this.closeOperation ??
        driver.closeOperation({
          operationHandle: this.operationHandle,
        })
      );
    });
  }

  public async getResultHandler(): Promise<ResultSlicer<any>> {
    const metadata = await this.resultMetadataResponse();
    const resultFormat = definedOrError(metadata.resultFormat);

    if (!this.resultHandler) {
      let resultSource: IResultsProvider<Array<any>> | undefined;

      switch (resultFormat) {
        case TSparkRowSetType.COLUMN_BASED_SET:
          resultSource = new JsonResultHandler(this.context, this._data, metadata, { rowMode: this.rowMode });
          break;
        case TSparkRowSetType.ARROW_BASED_SET:
          resultSource = new ArrowResultConverter(
            this.context,
            new ArrowResultHandler(this.context, this._data, metadata),
            metadata,
            {
              preserveBigNumericPrecision: this.context.getConfig().preserveBigNumericPrecision ?? false,
              disableRowMaterialization: this.context.getConfig().disableRowMaterialization ?? false,
              rowMode: this.rowMode,
            },
          );
          break;
        case TSparkRowSetType.URL_BASED_SET:
          this.cloudFetchResultHandler = new CloudFetchResultHandler(this.context, this._data, metadata, this.id);
          resultSource = new ArrowResultConverter(this.context, this.cloudFetchResultHandler, metadata, {
            preserveBigNumericPrecision: this.context.getConfig().preserveBigNumericPrecision ?? false,
            disableRowMaterialization: this.context.getConfig().disableRowMaterialization ?? false,
            rowMode: this.rowMode,
          });
          break;
        // no default
      }

      if (resultSource) {
        this.resultHandler = new ResultSlicer(this.context, resultSource);
      }
    }

    if (!this.resultHandler) {
      throw new HiveDriverError(`Unsupported result format: ${TSparkRowSetType[resultFormat]}`);
    }

    return this.resultHandler;
  }

  // Sends a close or cancel request: from its start until it fails, if it does, fetches fail with `error`
  private async endWith(error: OperationStateError, request: () => Promise<{ status: TStatus }>): Promise<Status> {
    this.endError = error;
    try {
      const { status } = await request();
      Status.assert(status);
      return new Status(status);
    } catch (requestError) {
      if (this.endError === error) {
        this.endError = undefined;
      }
      throw requestError;
    }
  }

  private processOperationStatusResponse(response: TGetOperationStatusResp) {
    const isError =
      response.operationState === TOperationState.ERROR_STATE ||
      (response.operationState == null && response.status.statusCode === TStatusCode.ERROR_STATUS);
    if (
      this.emptyResultOnNotFound &&
      isError &&
      response.status.statusCode !== TStatusCode.INVALID_HANDLE_STATUS &&
      (isObjectNotFound(response) || isObjectNotFound(response.status))
    ) {
      this.context.getLogger().log(
        LogLevel.debug,
        `Returning empty primary keys for missing object: ${JSON.stringify({
          sqlState: response.sqlState ?? response.status.sqlState,
          message: response.errorMessage ?? response.displayMessage ?? response.status.errorMessage,
        })}`,
      );
      this.setResultMetadata(
        synthesizeThriftResultSetMetadata({
          schema: this.emptyResultOnNotFound,
          resultFormat: ResultFormat.ColumnBased,
          isStagingOperation: false,
        }),
      );
      this.resultHandler = new ResultSlicer(this.context, {
        fetchNext: async () => [],
        hasMore: async () => false,
      });
      response = {
        status: { statusCode: TStatusCode.SUCCESS_STATUS },
        operationState: TOperationState.FINISHED_STATE,
        hasResultSet: true,
      };
    }
    Status.assert(response.status);

    this.state = response.operationState ?? this.state;

    if (typeof response.hasResultSet === 'boolean') {
      this.operationHandle.hasResultSet = response.hasResultSet;
    }

    const isInProgress = [
      TOperationState.INITIALIZED_STATE,
      TOperationState.PENDING_STATE,
      TOperationState.RUNNING_STATE,
    ].includes(this.state);

    if (!isInProgress) {
      this.operationStatus = response;
    }

    return response;
  }

  private adaptOperationStatus(response: TGetOperationStatusResp): OperationStatus {
    return {
      state: thriftStateToOperationState(response.operationState),
      hasResultSet: typeof response.hasResultSet === 'boolean' ? response.hasResultSet : undefined,
      errorMessage: response.errorMessage ?? response.displayMessage ?? undefined,
      sqlState: response.sqlState ?? undefined,
      progressUpdateResponse: response.progressUpdateResponse,
    };
  }

  private setResultMetadata(metadata?: TGetResultSetMetadataResp): void {
    this.metadata = metadata;
    this.normalizedMetadata = metadata ? { ...metadata, schema: getResultSchema(metadata) } : undefined;
  }

  private async resultMetadataResponse(): Promise<TGetResultSetMetadataResp> {
    await this.thriftResultMetadataResponse();
    return definedOrError(this.normalizedMetadata);
  }

  // eslint-disable-next-line class-methods-use-this
  private adaptResultMetadata(response: TGetResultSetMetadataResp): ResultMetadata {
    return {
      schema: response.schema,
      resultFormat: thriftRowSetTypeToResultFormat(definedOrError(response.resultFormat)),
      lz4Compressed: response.lz4Compressed,
      arrowSchema: response.arrowSchema,
      isStagingOperation: Boolean(response.isStagingOperation),
    };
  }
}
