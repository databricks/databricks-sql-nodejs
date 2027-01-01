import { expect } from 'chai';
import fs from 'fs';
import path from 'path';
import {
  Table,
  tableFromArrays,
  tableToIPC,
  RecordBatch,
  TypeMap,
  DataType,
  Decimal,
  DateDay,
  Int32,
  Int64,
  Utf8,
  makeData,
  vectorFromArray,
  util,
} from 'apache-arrow';
import ArrowResultConverter, { bigNumDecimalToString } from '../../../lib/result/ArrowResultConverter';
import { RowMode } from '../../../lib/contracts/IDBSQLSession';
import { ArrowBatch } from '../../../lib/result/utils';
import ResultsProviderStub from '../.stubs/ResultsProviderStub';
import { TTableSchema, TTypeId } from '../../../thrift/TCLIService_types';

import ClientContextStub from '../.stubs/ClientContextStub';

import thriftSchemaAllNulls from './.stubs/thriftSchemaAllNulls';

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

function createThriftSchema(columns: Array<[string, TTypeId]>): TTableSchema {
  return {
    columns: columns.map(([columnName, type], index) => ({
      columnName,
      typeDesc: { types: [{ primitiveEntry: { type } }] },
      position: index + 1,
    })),
  };
}

// Little-endian 32-bit words of a Decimal128 unscaled value.
function decimalWords(unscaled: string): Uint32Array {
  const unsigned = BigInt.asUintN(128, BigInt(unscaled));
  return Uint32Array.from([0, 32, 64, 96], (shift) => Number((unsigned >> BigInt(shift)) & BigInt('4294967295')));
}

// Round-trips `batch` through Arrow IPC and the converter, as the result handlers do.
async function convertRecordBatch(
  batch: RecordBatch,
  schema: TTableSchema,
  options: { preserveBigNumericPrecision?: boolean; rowMode?: RowMode } = {},
) {
  const rowSetProvider = new ResultsProviderStub(
    [{ batches: [createSampleArrowBatch(batch)], rowCount: batch.numRows }],
    emptyItem,
  );
  const converter = new ArrowResultConverter(new ClientContextStub(), rowSetProvider, { schema }, options);
  return converter.fetchNext({ limit: 10000 });
}

describe('ArrowResultConverter', () => {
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

  const rowModes: Array<RowMode> = ['object', 'array'];

  function decimalRecordBatch(unscaled: Array<string>, scale: number, precision: number) {
    return new RecordBatch({
      d: vectorFromArray(unscaled.map(decimalWords), new Decimal(scale, precision, 128)).data[0],
    });
  }

  it('converts safe-integer DECIMAL values in both precision modes and row modes', async () => {
    // Catches sign-extension / word-order bugs when reading Decimal128 words, and
    // any drift between the string built from the unscaled number and the BigNum path.
    const unscaled = ['0', '1', '-1', '12345', '-12345', '5', '-5', '9007199254740991', '-9007199254740991'];
    const exact = [
      '0.00',
      '0.01',
      '-0.01',
      '123.45',
      '-123.45',
      '0.05',
      '-0.05',
      '90071992547409.91',
      '-90071992547409.91',
    ];
    const batch = decimalRecordBatch(unscaled, 2, 18);
    const schema = createThriftSchema([['d', TTypeId.DECIMAL_TYPE]]);
    for (const rowMode of rowModes) {
      const wrap = (value: unknown) => (rowMode === 'array' ? [value] : { d: value });
      // eslint-disable-next-line no-await-in-loop
      expect(await convertRecordBatch(batch, schema, { rowMode })).to.deep.equal(
        unscaled.map((value) => wrap(Number(value) / 100)),
      );
      // eslint-disable-next-line no-await-in-loop
      expect(await convertRecordBatch(batch, schema, { rowMode, preserveBigNumericPrecision: true })).to.deep.equal(
        exact.map(wrap),
      );
    }
  });

  it('converts DECIMAL values beyond the safe-integer range exactly as the BigNum path', async () => {
    // Catches a fast path that truncates values needing more than 53 bits or exceeding int64.
    const unscaled = ['9007199254740992', '9223372036854775807', '-9223372036854775808', '1' + '0'.repeat(37)];
    for (const scale of [0, 10]) {
      const batch = decimalRecordBatch(unscaled, scale, 38);
      const schema = createThriftSchema([['d', TTypeId.DECIMAL_TYPE]]);
      const fromBigNum = unscaled.map((value) => util.bigNumToBigInt(util.BN.decimal(decimalWords(value))));
      // eslint-disable-next-line no-await-in-loop
      expect(await convertRecordBatch(batch, schema)).to.deep.equal(
        fromBigNum.map((value) => ({ d: Number(value) / 10 ** scale })),
      );
      // eslint-disable-next-line no-await-in-loop
      expect(await convertRecordBatch(batch, schema, { preserveBigNumericPrecision: true })).to.deep.equal(
        fromBigNum.map((value) => ({ d: bigNumDecimalToString(value, scale) })),
      );
    }
  });

  it('decodes STRING values exactly like TextDecoder, including BOM and invalid sequences', async () => {
    // Catches lost leading-BOM stripping and replacement-character differences.
    const cells = [
      [],
      [0x61],
      [...Buffer.from('é漢字')],
      [...Buffer.from('😀')],
      [0xef, 0xbb, 0xbf, 0x78],
      [0xef, 0xbb, 0xbf],
      [0x78, 0xef, 0xbb, 0xbf],
      [0xc3, 0x28],
      [0xed, 0xa0, 0x80],
      [0xf0, 0x9f],
    ];
    const valueOffsets = new Int32Array(cells.length + 1);
    cells.forEach((cell, index) => {
      valueOffsets[index + 1] = valueOffsets[index] + cell.length;
    });
    const data = makeData({
      type: new Utf8(),
      length: cells.length,
      nullCount: 0,
      valueOffsets,
      data: Uint8Array.from(([] as Array<number>).concat(...cells)),
    });
    const decoder = new TextDecoder('utf-8');
    expect(
      await convertRecordBatch(new RecordBatch({ s: data }), createThriftSchema([['s', TTypeId.STRING_TYPE]])),
    ).to.deep.equal(cells.map((cell) => ({ s: decoder.decode(Uint8Array.from(cell)) })));
  });

  it('converts DATE values to Date instances', async () => {
    // Catches a wrong epoch scale or a Date-to-number type change.
    const days = [0, 1, -1, -719162, 2932896];
    const data = makeData({ type: new DateDay(), data: Int32Array.from(days) });
    const rows = await convertRecordBatch(new RecordBatch({ d: data }), createThriftSchema([['d', TTypeId.DATE_TYPE]]));
    expect(rows).to.have.length(days.length);
    rows.forEach((row, index) => {
      expect(row.d).to.be.instanceOf(Date);
      expect(row.d.getTime()).to.equal(86400000 * days[index]);
    });
  });

  it('places nulls at the same rows for every column type, across validity bytes', async () => {
    // Catches validity-bitmap or offset misuse; nulls straddle the byte boundary at row 8.
    const nullRows = new Set([0, 7, 8, 9, 19]);
    const rowIndexes = Array.from({ length: 20 }, (unused, index) => index);
    const column = (type: DataType, make: (index: number) => unknown) =>
      vectorFromArray(
        rowIndexes.map((index) => (nullRows.has(index) ? null : make(index))),
        type,
      ).data[0];
    const batch = new RecordBatch({
      orderkey: column(new Int64(), (index) => BigInt(index * 1000)),
      linenumber: column(new Int32(), (index) => index),
      quantity: column(new Decimal(2, 18, 128), (index) => decimalWords(String(index * 101))),
      comment: column(new Utf8(), (index) => `comment ${index}`),
      shipdate: column(new DateDay(), (index) => new Date(86400000 * (9000 + index))),
    });
    const schema = createThriftSchema([
      ['orderkey', TTypeId.BIGINT_TYPE],
      ['linenumber', TTypeId.INT_TYPE],
      ['quantity', TTypeId.DECIMAL_TYPE],
      ['comment', TTypeId.STRING_TYPE],
      ['shipdate', TTypeId.DATE_TYPE],
    ]);
    const expected = rowIndexes.map((index) =>
      nullRows.has(index)
        ? [null, null, null, null, null]
        : [index * 1000, index, (index * 101) / 100, `comment ${index}`, new Date(86400000 * (9000 + index))],
    );
    expect(await convertRecordBatch(batch, schema, { rowMode: 'array' })).to.deep.equal(expected);
    expect(await convertRecordBatch(batch, schema, { rowMode: 'object' })).to.deep.equal(
      expected.map(([orderkey, linenumber, quantity, comment, shipdate]) => ({
        orderkey,
        linenumber,
        quantity,
        comment,
        shipdate,
      })),
    );
  });

  it('parses STRING values sent for STRUCT, ARRAY and MAP columns as JSON', async () => {
    // Catches the string reader skipping the Thrift-type conversion of complex types.
    const strings = (values: Array<string>) => vectorFromArray(values, new Utf8()).data[0];
    const batch = new RecordBatch({
      struct: strings(['{"a":1}', 'not json']),
      array: strings(['[1,2]', 'not json']),
      map: strings(['{"k":"v"}', 'not json']),
    });
    const schema = createThriftSchema([
      ['struct', TTypeId.STRUCT_TYPE],
      ['array', TTypeId.ARRAY_TYPE],
      ['map', TTypeId.MAP_TYPE],
    ]);
    expect(await convertRecordBatch(batch, schema)).to.deep.equal([
      { struct: { a: 1 }, array: [1, 2], map: { k: 'v' } },
      { struct: {}, array: [], map: {} },
    ]);
  });
});
