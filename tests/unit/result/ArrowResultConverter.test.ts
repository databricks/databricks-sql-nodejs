import { expect } from 'chai';
import fs from 'fs';
import path from 'path';
import assert from 'assert';
import sinon from 'sinon';
import { Table, tableFromArrays, tableToIPC, RecordBatch, TypeMap, Decimal, vectorFromArray, util } from 'apache-arrow';
import ArrowResultConverter, { bigNumDecimalToString } from '../../../lib/result/ArrowResultConverter';
import { ArrowBatch } from '../../../lib/result/utils';
import ResultsProviderStub from '../.stubs/ResultsProviderStub';
import { TTableSchema, TTypeId } from '../../../thrift/TCLIService_types';

import ClientContextStub from '../.stubs/ClientContextStub';

import thriftSchemaAllNulls from './.stubs/thriftSchemaAllNulls';
import HiveDriverError from '../../../lib/errors/HiveDriverError';
import { LogLevel } from '../../../lib/contracts/IDBSQLLogger';

function createSampleThriftSchema(columnName: string): TTableSchema {
  return {
    columns: [
      {
        columnName,
        typeDesc: {
          types: [
            {
              primitiveEntry: {
                type: TTypeId.INT_TYPE,
              },
            },
          ],
        },
        position: 1,
      },
    ],
  };
}

const sampleThriftSchema = createSampleThriftSchema('1');

const sampleArrowSchema = Buffer.from([
  255, 255, 255, 255, 208, 0, 0, 0, 16, 0, 0, 0, 0, 0, 10, 0, 14, 0, 6, 0, 13, 0, 8, 0, 10, 0, 0, 0, 0, 0, 4, 0, 16, 0,
  0, 0, 0, 1, 10, 0, 12, 0, 0, 0, 8, 0, 4, 0, 10, 0, 0, 0, 8, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 24, 0, 0, 0,
  0, 0, 18, 0, 24, 0, 20, 0, 0, 0, 19, 0, 12, 0, 0, 0, 8, 0, 4, 0, 18, 0, 0, 0, 20, 0, 0, 0, 80, 0, 0, 0, 88, 0, 0, 0,
  0, 0, 0, 2, 92, 0, 0, 0, 1, 0, 0, 0, 12, 0, 0, 0, 8, 0, 12, 0, 8, 0, 4, 0, 8, 0, 0, 0, 8, 0, 0, 0, 12, 0, 0, 0, 3, 0,
  0, 0, 73, 78, 84, 0, 22, 0, 0, 0, 83, 112, 97, 114, 107, 58, 68, 97, 116, 97, 84, 121, 112, 101, 58, 83, 113, 108, 78,
  97, 109, 101, 0, 0, 0, 0, 0, 0, 8, 0, 12, 0, 8, 0, 7, 0, 8, 0, 0, 0, 0, 0, 0, 1, 32, 0, 0, 0, 1, 0, 0, 0, 49, 0, 0, 0,
  0, 0, 0, 0,
]);

const sampleArrowBatch = [
  sampleArrowSchema,
  Buffer.from([
    255, 255, 255, 255, 136, 0, 0, 0, 20, 0, 0, 0, 0, 0, 0, 0, 12, 0, 22, 0, 14, 0, 21, 0, 16, 0, 4, 0, 12, 0, 0, 0, 16,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 16, 0, 0, 0, 0, 3, 10, 0, 24, 0, 12, 0, 8, 0, 4, 0, 10, 0, 0, 0, 20, 0, 0, 0, 56,
    0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0,
    0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0,
    0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
  ]),
];

// Resolve from CWD (always the repo root when mocha runs) rather than
// __dirname. Node 22+'s ESM auto-detection loads .ts specs as ES modules,
// where CJS globals like __dirname are unavailable.
// Loud check for the CWD assumption: this file reads stub fixtures at
// import time, so a wrong CWD must fail clearly rather than producing
// an opaque ENOENT.
if (!fs.existsSync('package.json')) {
  throw new Error(`Expected mocha to be invoked from repo root; CWD=${process.cwd()} has no package.json`);
}
const ARROW_STUBS_DIR = path.resolve('tests/unit/result/.stubs');
const arrowBatchAllNulls = [
  fs.readFileSync(path.join(ARROW_STUBS_DIR, 'arrowSchemaAllNulls.arrow')),
  fs.readFileSync(path.join(ARROW_STUBS_DIR, 'dataAllNulls.arrow')),
];

const emptyItem: ArrowBatch = {
  batches: [],
  rowCount: 0,
};

function createSampleRecordBatch(start: number, count: number) {
  const table = tableFromArrays({
    id: Float64Array.from({ length: count }, (unused, index) => index + start),
  });
  return table.batches[0];
}

function createSampleArrowBatch<T extends TypeMap>(...recordBatches: RecordBatch<T>[]) {
  const table = new Table(recordBatches);
  return Buffer.from(tableToIPC(table));
}

describe('ArrowResultConverter', () => {
  for (const batches of [[], [sampleArrowSchema], sampleArrowBatch]) {
    for (const failOnRowCountMismatch of [undefined, false]) {
      it(`warns and continues after a short Arrow result with ${batches.length} buffers, strict=${failOnRowCountMismatch}`, async () => {
        const context = new ClientContextStub({ failOnRowCountMismatch });
        const log = sinon.spy(context.logger, 'log');
        const source = new ResultsProviderStub(
          [
            { batches, rowCount: 2 },
            { batches: sampleArrowBatch, rowCount: 1 },
          ],
          emptyItem,
        );
        const converter = new ArrowResultConverter(context, source, { schema: sampleThriftSchema });
        const rows = [];
        while (await converter.hasMore()) {
          rows.push(...(await converter.fetchNext({ limit: 10000 })));
        }
        expect(rows).to.deep.equal(batches === sampleArrowBatch ? [{ 1: 1 }, { 1: 1 }] : [{ 1: 1 }]);
        expect(await converter.fetchNext({ limit: 10000 })).to.deep.equal([]);
        expect(await converter.hasMore()).to.be.false;
        expect(log.calledOnce).to.be.true;
        expect(log.firstCall.args).to.deep.equal([
          LogLevel.warn,
          `Arrow row count mismatch: missing ${batches === sampleArrowBatch ? 1 : 2} rows. ` +
            'Returning the available rows; results may be incomplete. ' +
            'Set failOnRowCountMismatch=true to fail the read instead.',
        ]);
      });
    }

    it(`rejects a short Arrow result with ${batches.length} buffers when strict checking is enabled`, async () => {
      const source = sinon.spy(
        new ResultsProviderStub(
          [
            { batches, rowCount: 2 },
            { batches: sampleArrowBatch, rowCount: 1 },
          ],
          emptyItem,
        ),
      );
      const converter = new ArrowResultConverter(new ClientContextStub({ failOnRowCountMismatch: true }), source, {
        schema: sampleThriftSchema,
      });
      const error = await converter.fetchNext({ limit: 10000 }).catch((cause) => cause);
      expect(error).to.be.instanceOf(HiveDriverError);
      expect(error.message).to.include('Arrow row count mismatch');
      const sourceCalls = { fetchNext: source.fetchNext.callCount, hasMore: source.hasMore.callCount };
      const reads = [
        () => converter.hasMore(),
        () => converter.fetchNext({ limit: 10000 }),
        () => converter.hasMore(),
        () => converter.fetchNext({ limit: 10000 }),
      ];
      await Promise.all(reads.map((read) => assert.rejects(read, (cause) => cause === error)));
      expect(source.fetchNext.callCount).to.equal(sourceCalls.fetchNext);
      expect(source.hasMore.callCount).to.equal(sourceCalls.hasMore);
    });
  }

  for (const rowCount of [1, 2]) {
    it(`keeps the declared ${rowCount}-row cap with strict checking enabled`, async () => {
      const context = new ClientContextStub({ failOnRowCountMismatch: true });
      const log = sinon.spy(context.logger, 'log');
      const source = new ResultsProviderStub(
        [{ batches: [createSampleArrowBatch(createSampleRecordBatch(10, 2))], rowCount }],
        emptyItem,
      );
      const converter = new ArrowResultConverter(context, source, { schema: createSampleThriftSchema('id') });
      expect(await converter.fetchNext({ limit: 10000 })).to.deep.equal([{ id: 10 }, { id: 11 }].slice(0, rowCount));
      expect(await converter.hasMore()).to.be.false;
      expect(log.called).to.be.false;
    });
  }

  it('preserves a source failure raised by hasMore', async () => {
    const source = sinon.stub(new ResultsProviderStub<ArrowBatch>([], emptyItem));
    const error = new Error('source failed');
    source.hasMore.onFirstCall().rejects(error);
    source.hasMore.resolves(false);
    const converter = new ArrowResultConverter(new ClientContextStub(), source, { schema: sampleThriftSchema });
    await assert.rejects(
      () => converter.hasMore(),
      (cause) => cause === error,
    );
    await assert.rejects(
      () => converter.fetchNext({ limit: 10000 }),
      (cause) => cause === error,
    );
    await assert.rejects(
      () => converter.hasMore(),
      (cause) => cause === error,
    );
    expect(source.hasMore.calledOnce).to.be.true;
    expect(source.fetchNext.called).to.be.false;
  });

  it('should convert data', async () => {
    const rowSetProvider = new ResultsProviderStub(
      [
        {
          batches: sampleArrowBatch,
          rowCount: 1,
        },
      ],
      emptyItem,
    );
    const result = new ArrowResultConverter(new ClientContextStub(), rowSetProvider, {
      schema: sampleThriftSchema,
    });
    expect(await result.fetchNext({ limit: 10000 })).to.be.deep.eq([{ 1: 1 }]);
  });

  it('should return empty array if no data to process', async () => {
    const rowSetProvider = new ResultsProviderStub([], emptyItem);
    const result = new ArrowResultConverter(new ClientContextStub(), rowSetProvider, {
      schema: sampleThriftSchema,
    });
    expect(await result.fetchNext({ limit: 10000 })).to.be.deep.eq([]);
    expect(await result.hasMore()).to.be.false;
  });

  it('should return empty array if no schema available', async () => {
    const rowSetProvider = new ResultsProviderStub(
      [
        {
          batches: sampleArrowBatch,
          rowCount: 1,
        },
      ],
      emptyItem,
    );
    const result = new ArrowResultConverter(new ClientContextStub(), rowSetProvider, {
      schema: undefined,
    });
    expect(await result.hasMore()).to.be.false;
    expect(await result.fetchNext({ limit: 10000 })).to.be.deep.eq([]);
  });

  it('should detect nulls', async () => {
    const rowSetProvider = new ResultsProviderStub(
      [
        {
          batches: arrowBatchAllNulls,
          rowCount: 1,
        },
      ],
      emptyItem,
    );
    const result = new ArrowResultConverter(new ClientContextStub(), rowSetProvider, {
      schema: thriftSchemaAllNulls,
    });
    expect(await result.fetchNext({ limit: 10000 })).to.be.deep.eq([
      {
        boolean_field: null,

        tinyint_field: null,
        smallint_field: null,
        int_field: null,
        bigint_field: null,

        float_field: null,
        double_field: null,
        decimal_field: null,

        string_field: null,
        char_field: null,
        varchar_field: null,

        timestamp_field: null,
        date_field: null,
        day_interval_field: null,
        month_interval_field: null,

        binary_field: null,

        struct_field: null,
        array_field: null,
      },
    ]);
  });

  it('should respect row count in batch', async () => {
    const rowSetProvider = new ResultsProviderStub(
      [
        // First Arrow batch: contains two record batches of 5 and 5 record,
        // but declared count of rows is 8. It means that result should
        // contain all 5 records from the first record batch, but only 3 records
        // from the second record batch
        {
          batches: [createSampleArrowBatch(createSampleRecordBatch(10, 5), createSampleRecordBatch(20, 5))],
          rowCount: 8,
        },
        // Second Arrow batch: contains one record batch of 5 records.
        // Declared count of rows is 2, and only 2 rows from this batch
        // should be returned in result
        {
          batches: [createSampleArrowBatch(createSampleRecordBatch(30, 5))],
          rowCount: 2,
        },
      ],
      emptyItem,
    );
    const result = new ArrowResultConverter(new ClientContextStub(), rowSetProvider, {
      schema: createSampleThriftSchema('id'),
    });

    const rows1 = await result.fetchNext({ limit: 10000 });
    expect(rows1).to.deep.equal([{ id: 10 }, { id: 11 }, { id: 12 }, { id: 13 }, { id: 14 }]);
    expect(await result.hasMore()).to.be.true;

    const rows2 = await result.fetchNext({ limit: 10000 });
    expect(rows2).to.deep.equal([{ id: 20 }, { id: 21 }, { id: 22 }]);
    expect(await result.hasMore()).to.be.true;

    const rows3 = await result.fetchNext({ limit: 10000 });
    expect(rows3).to.deep.equal([{ id: 30 }, { id: 31 }]);
    expect(await result.hasMore()).to.be.false;
  });

  it('returns null placeholders with exact counts when disableRowMaterialization is set', async () => {
    // Same batch/row-count layout as 'should respect row count in batch', but
    // materialization is off: each fetch must return the identical *count* of
    // rows, every element `null` (no per-cell conversion).
    const rowSetProvider = new ResultsProviderStub(
      [
        {
          batches: [createSampleArrowBatch(createSampleRecordBatch(10, 5), createSampleRecordBatch(20, 5))],
          rowCount: 8,
        },
        {
          batches: [createSampleArrowBatch(createSampleRecordBatch(30, 5))],
          rowCount: 2,
        },
      ],
      emptyItem,
    );
    const result = new ArrowResultConverter(
      new ClientContextStub(),
      rowSetProvider,
      { schema: createSampleThriftSchema('id') },
      { disableRowMaterialization: true },
    );

    const rows1 = await result.fetchNext({ limit: 10000 });
    expect(rows1).to.deep.equal([null, null, null, null, null]);
    expect(await result.hasMore()).to.be.true;

    const rows2 = await result.fetchNext({ limit: 10000 });
    expect(rows2).to.deep.equal([null, null, null]);
    expect(await result.hasMore()).to.be.true;

    const rows3 = await result.fetchNext({ limit: 10000 });
    expect(rows3).to.deep.equal([null, null]);
    expect(await result.hasMore()).to.be.false;
  });

  function bigintThriftSchema(columnName: string): TTableSchema {
    return {
      columns: [
        {
          columnName,
          typeDesc: { types: [{ primitiveEntry: { type: TTypeId.BIGINT_TYPE } }] },
          position: 1,
        },
      ],
    };
  }

  it('preserves BIGINT precision as bigint when preserveBigNumericPrecision is set', async () => {
    // 9007199254740993 = Number.MAX_SAFE_INTEGER + 2 — not exactly
    // representable as a JS number.
    const table = tableFromArrays({ big_value: BigInt64Array.from([BigInt('9007199254740993'), BigInt('5')]) });
    const rowSetProvider = new ResultsProviderStub(
      [{ batches: [createSampleArrowBatch(table.batches[0])], rowCount: 2 }],
      emptyItem,
    );
    const result = new ArrowResultConverter(
      new ClientContextStub(),
      rowSetProvider,
      { schema: bigintThriftSchema('big_value') },
      { preserveBigNumericPrecision: true },
    );
    expect(await result.fetchNext({ limit: 10000 })).to.deep.equal([
      { big_value: BigInt('9007199254740993') },
      { big_value: BigInt('5') },
    ]);
  });

  it('narrows BIGINT to a (lossy) number by default — preserves the Thrift contract', async () => {
    const table = tableFromArrays({ big_value: BigInt64Array.from([BigInt('9007199254740993'), BigInt('5')]) });
    const rowSetProvider = new ResultsProviderStub(
      [{ batches: [createSampleArrowBatch(table.batches[0])], rowCount: 2 }],
      emptyItem,
    );
    const result = new ArrowResultConverter(new ClientContextStub(), rowSetProvider, {
      schema: bigintThriftSchema('big_value'),
    });
    // Default path coerces to `number`; 9007199254740993 rounds to ...992.
    expect(await result.fetchNext({ limit: 10000 })).to.deep.equal([{ big_value: 9007199254740992 }, { big_value: 5 }]);
  });

  it('formats unscaled decimals to exact strings (bigNumDecimalToString)', () => {
    const unscaled = ['1234567890', '-1234567890123456789', '5', '-5', '12345'];
    const values = vectorFromArray(
      unscaled.map((value) => {
        const unsigned = BigInt.asUintN(128, BigInt(value));
        return Uint32Array.from([0, 32, 64, 96], (shift) => Number((unsigned >> BigInt(shift)) & BigInt('4294967295')));
      }),
      new Decimal(0, 38, 128),
    );
    const fromArrow = (index: number) => util.bigNumToBigInt(util.BN.decimal(values.get(index)!));
    expect(bigNumDecimalToString(fromArrow(0), 5)).to.equal('12345.67890');
    expect(bigNumDecimalToString(fromArrow(1), 4)).to.equal('-123456789012345.6789');
    expect(bigNumDecimalToString(fromArrow(2), 2)).to.equal('0.05');
    expect(bigNumDecimalToString(fromArrow(3), 2)).to.equal('-0.05');
    expect(bigNumDecimalToString(fromArrow(4), 0)).to.equal('12345');
    expect(bigNumDecimalToString(BigInt('-1234567890123456789'), 4)).to.equal('-123456789012345.6789');
  });
});
