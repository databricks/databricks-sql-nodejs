// Copyright (c) 2026 Databricks, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { expect } from 'chai';
import fs from 'fs';
import path from 'path';
import {
  Bool,
  Data,
  DataType,
  Decimal,
  Dictionary,
  Field,
  Float64,
  Int32,
  Int64,
  Interval,
  IntervalUnit,
  List,
  Map_,
  Null,
  RecordBatch,
  RecordBatchReader,
  RecordBatchStreamWriter,
  Schema,
  SparseUnion,
  Struct,
  TimestampMicrosecond,
  Utf8,
  makeData,
  vectorFromArray,
} from 'apache-arrow';
import KernelOperationBackend from '../../../lib/kernel/KernelOperationBackend';
import {
  KernelColumnarArray,
  KernelColumnarBatch,
  canRebuildBatches,
  toRecordBatch,
} from '../../../lib/kernel/KernelColumnarBatch';
import { DURATION_UNIT_METADATA_KEY } from '../../../lib/kernel/KernelArrowIpcDurationFix';
import HiveDriverError from '../../../lib/errors/HiveDriverError';
import { RowMode } from '../../../lib/contracts/IDBSQLSession';
import ClientContextStub from '../.stubs/ClientContextStub';

// ---------------------------------------------------------------------------
// The kernel side of the contract, simulated from IPC-decoded batches.
// ---------------------------------------------------------------------------

// Copies `view` into memory of its own, as the kernel hands out each buffer.
function copy(view: ArrayBufferView): Buffer {
  const buffer = Buffer.alloc(view.byteLength);
  buffer.set(new Uint8Array(view.buffer, view.byteOffset, view.byteLength));
  return buffer;
}

/**
 * Describes an IPC-decoded array (offset 0) as `fetchNextColumnarBatch()`
 * does: buffers in C Data Interface order, with the first `offset` elements
 * skipped through the `offset` field over unsliced buffers and children.
 */
function toColumnarArray(data: Data, offset = 0): KernelColumnarArray {
  const { type } = data;
  const validity = data.nullCount > 0 ? copy(data.nullBitmap) : null;
  let buffers: Array<Buffer | null>;
  if (DataType.isNull(type)) {
    buffers = [];
  } else if (DataType.isUtf8(type) || DataType.isBinary(type)) {
    buffers = [validity, copy(data.valueOffsets), copy(data.values)];
  } else if (DataType.isList(type) || DataType.isMap(type)) {
    buffers = [validity, copy(data.valueOffsets)];
  } else if (DataType.isStruct(type)) {
    buffers = [validity];
  } else {
    buffers = [validity, copy(data.values)];
  }
  const length = data.length - offset;
  return {
    length,
    offset,
    nullCount: DataType.isNull(type) ? length : data.slice(offset, length).nullCount,
    buffers,
    children: data.children.map((child) => toColumnarArray(child)),
  };
}

function toColumnarBatch(batch: RecordBatch, offset = 0): KernelColumnarBatch {
  return {
    numRows: batch.numRows - offset,
    columns: batch.data.children.map((child) => toColumnarArray(child, offset)),
  };
}

function decode(ipc: Buffer): RecordBatch {
  const [batch] = [...RecordBatchReader.from(ipc)];
  return batch;
}

// A `fetchNextBatch()` payload: the schema header and one record batch. As in
// ArrowRowMaterialization.test.ts, the batch is built with unique field names
// (apache-arrow merges same-named columns) and written with the real schema.
function ipcOf(fields: Array<Field>, columns: Array<Data>): Buffer {
  const unique = new Schema(fields.map((f, i) => new Field(`column${i}`, f.type, f.nullable, f.metadata)));
  const data = makeData({ type: new Struct(unique.fields), length: columns[0].length, children: columns });
  const batch = Object.assign(new RecordBatch(unique, data), { schema: new Schema(fields) });
  return Buffer.from(RecordBatchStreamWriter.writeAll([batch]).toUint8Array(true));
}

function column(values: unknown, type: DataType): Data {
  return vectorFromArray(values as any, type).data[0];
}

// ---------------------------------------------------------------------------
// Rows through KernelOperationBackend → KernelResultsProvider →
// ArrowResultConverter, from IPC bytes or from columnar batches.
// ---------------------------------------------------------------------------

class IpcStatementStub {
  public cancelled = false;

  public closed = false;

  constructor(private readonly schemaIpc: Buffer, private readonly batches: Array<Buffer>) {}

  public schema() {
    return { ipcBytes: this.schemaIpc };
  }

  public async fetchNextBatch(): Promise<{ ipcBytes: Buffer } | null> {
    const ipcBytes = this.batches.shift();
    return ipcBytes ? { ipcBytes } : null;
  }

  public async cancel() {
    this.cancelled = true;
  }

  public async close() {
    this.closed = true;
  }
}

class ColumnarStatementStub extends IpcStatementStub {
  constructor(schemaIpc: Buffer, private readonly columnarBatches: Array<KernelColumnarBatch>) {
    super(schemaIpc, []);
  }

  public async fetchNextBatch(): Promise<never> {
    throw new Error('the columnar path must not fetch IPC batches');
  }

  public async fetchNextColumnarBatch(): Promise<KernelColumnarBatch | null> {
    return this.columnarBatches.shift() ?? null;
  }
}

interface FetchOptions {
  rowMode: RowMode;
  preserveBigNumericPrecision: boolean;
  disableRowMaterialization: boolean;
}

const OPTION_SETS: Array<FetchOptions> = [];
for (const rowMode of ['object', 'array'] as const) {
  for (const preserveBigNumericPrecision of [false, true]) {
    for (const disableRowMaterialization of [false, true]) {
      OPTION_SETS.push({ rowMode, preserveBigNumericPrecision, disableRowMaterialization });
    }
  }
}

async function fetchRows(statement: IpcStatementStub, { rowMode, ...config }: FetchOptions): Promise<Array<unknown>> {
  const backend = new KernelOperationBackend({ statement, context: new ClientContextStub(config), rowMode });
  const rows: Array<unknown> = [];
  // eslint-disable-next-line no-await-in-loop
  while (await backend.hasMore()) {
    // eslint-disable-next-line no-await-in-loop
    rows.push(...(await backend.fetchChunk({ limit: 1000 })));
  }
  return rows;
}

/**
 * Asserts that `ipc`, read through `fetchNextColumnarBatch()` with its first
 * `offset` rows skipped through the `offset` field, yields the IPC path's rows
 * minus those first rows, for every row-shaping option.
 */
async function expectIpcParity(schemaIpc: Buffer, ipc: Buffer, rowCount: number, offset = 0) {
  const columnar = toColumnarBatch(decode(ipc), offset);
  for (const options of OPTION_SETS) {
    // eslint-disable-next-line no-await-in-loop
    const ipcRows = await fetchRows(new IpcStatementStub(schemaIpc, [ipc]), options);
    // eslint-disable-next-line no-await-in-loop
    const columnarRows = await fetchRows(new ColumnarStatementStub(schemaIpc, [columnar]), options);
    expect(ipcRows, JSON.stringify(options)).to.have.length(rowCount);
    expect(columnarRows, JSON.stringify(options)).to.deep.equal(ipcRows.slice(offset));
  }
}

// ---------------------------------------------------------------------------
// Inputs.
// ---------------------------------------------------------------------------

function fixture(name: string) {
  const dir = path.join(__dirname, '../../fixtures/compatibility', name);
  const schemaIpc = fs.readFileSync(path.join(dir, 'schema.arrow'));
  return { schemaIpc, ipc: Buffer.concat([schemaIpc, fs.readFileSync(path.join(dir, 'data.arrow'))]) };
}

const ROWS = 10;
const rows = Array.from({ length: ROWS }, (_, i) => i);
const orNull = <T>(i: number, value: T): T | null => (i % 3 === 1 ? null : value);
const strings = ['', 'a', 'héllo', '日本語', '€'];

function field(name: string, type: DataType, metadata: Record<string, string> = {}): Field {
  return new Field(name, type, true, new Map(Object.entries(metadata)));
}

// Decimal128(10, 2) values without nulls: little-endian 32-bit words, sign-extended.
function decimalColumn(unscaled: Array<number>): Data {
  const words = new Uint32Array(unscaled.length * 4);
  unscaled.forEach((value, i) => {
    const high = value < 0 ? 0xffffffff : 0;
    words.set([value >>> 0, high, high, high], i * 4);
  });
  return makeData({ type: new Decimal(2, 10, 128), length: unscaled.length, data: words });
}

const listType = new List(field('element', new Int32()));
const structType = new Struct([field('a', new Int32()), field('b', new Utf8())]);
const mapType = new Map_<Utf8, Int32>(
  new Field('entries', new Struct<any>([new Field('key', new Utf8(), false), field('value', new Int32())]), false),
);
const typedFields = [
  field('bool', new Bool()),
  field('int', new Int32()),
  field('big', new Int64()),
  field('dbl', new Float64()),
  field('dec', new Decimal(2, 10, 128)),
  field('str', new Utf8()),
  field('ts', new TimestampMicrosecond()),
  field('ym', new Interval(IntervalUnit.YEAR_MONTH)),
  // A Duration column as schema() presents it once patched: Int64 + unit marker.
  field('dur', new Int64(), { [DURATION_UNIT_METADATA_KEY]: 'MICROSECOND', 'databricks.type_name': 'INTERVAL' }),
  field('nothing', new Null()),
  field('list', listType),
  field('struct', structType),
  field('map', mapType),
];
const typedIpc = ipcOf(typedFields, [
  column(
    rows.map((i) => orNull(i, i % 2 === 0)),
    new Bool(),
  ),
  column(
    rows.map((i) => orNull(i, i * 10 - 30)),
    new Int32(),
  ),
  column(
    rows.map((i) => orNull(i, BigInt(i) * BigInt(2 ** 40) - BigInt(7))),
    new Int64(),
  ),
  column(
    rows.map((i) => orNull(i, i / 4)),
    new Float64(),
  ),
  decimalColumn(rows.map((i) => i * 125 - 300)),
  column(
    rows.map((i) => orNull(i, strings[i % strings.length])),
    new Utf8(),
  ),
  column(
    rows.map((i) => orNull(i, Date.UTC(2026, 0, i + 1, 12, 30))),
    new TimestampMicrosecond(),
  ),
  column(Int32Array.from(rows.map((i) => i * 7 - 20)), new Interval(IntervalUnit.YEAR_MONTH)),
  column(
    rows.map((i) => orNull(i, BigInt(i * 93_784 - 100_000) * BigInt(1_000_000))),
    new Int64(),
  ),
  column(new Array(ROWS).fill(null), new Null()),
  column(
    rows.map((i) =>
      orNull(
        i,
        rows.slice(0, i % 4).map((j) => i * j),
      ),
    ),
    listType,
  ),
  column(
    rows.map((i) => orNull(i, { a: orNull(i + 1, i), b: strings[(i + 2) % strings.length] })),
    structType,
  ),
  column(
    rows.map((i) => orNull(i, new Map(rows.slice(0, i % 3).map((j) => [`k${j}`, orNull(j, j)])))),
    mapType,
  ),
]);

const duplicateFields = [field('a', new Int32()), field('a', new Utf8()), field('__proto__', new Int32())];
const duplicateIpc = ipcOf(duplicateFields, [
  column([1, null, 3], new Int32()),
  column(['x', 'y', null], new Utf8()),
  column([7, 8, 9], new Int32()),
]);

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

describe('KernelColumnarBatch', () => {
  it('yields the IPC path rows for the compatibility fixture without native types', async () => {
    const { schemaIpc, ipc } = fixture('arrow');
    await expectIpcParity(schemaIpc, ipc, 1);
  });

  it('yields the IPC path rows for the compatibility fixture with native (incl. nested) types', async () => {
    const { schemaIpc, ipc } = fixture('arrow_native_types');
    await expectIpcParity(schemaIpc, ipc, 1);
  });

  // `schema()` reads only the schema header of these payloads.
  it('yields the IPC path rows for nulls, intervals, durations, the Null type and nested types', async () => {
    await expectIpcParity(typedIpc, typedIpc, ROWS);
  });

  it('yields the IPC path rows for duplicate and __proto__ column names', async () => {
    await expectIpcParity(duplicateIpc, duplicateIpc, 3);
  });

  it('applies a non-zero offset to every buffer and child, as the C Data Interface does', async () => {
    // Offset 3 is not byte-aligned in the bitmaps, and the parent offset of the
    // List, Struct and Map columns must reach their children.
    await expectIpcParity(typedIpc, typedIpc, ROWS, 3);
  });

  it('rejects a batch whose column count differs from the schema, naming both counts', async () => {
    const { numRows, columns } = toColumnarBatch(decode(duplicateIpc));
    for (const mismatched of [columns.slice(0, -1), [...columns, columns[0]]]) {
      const statement = new ColumnarStatementStub(duplicateIpc, [{ numRows, columns: mismatched }]);
      // eslint-disable-next-line no-await-in-loop
      const error = await fetchRows(statement, OPTION_SETS[0]).then(
        () => null,
        (err: unknown) => err,
      );
      expect(error).to.be.instanceOf(HiveDriverError);
      expect((error as Error).message).to.equal(
        `kernel result: columnar batch has ${mismatched.length} columns but the result schema has 3`,
      );
    }
  });

  it('rebuilds batches over the native buffers without copying them', () => {
    const values = Buffer.from(Int32Array.from([7, 9]).buffer);
    const batch = toRecordBatch(new Schema([field('x', new Int32())]), {
      numRows: 2,
      columns: [{ length: 2, offset: 0, nullCount: 0, buffers: [null, values], children: [] }],
    });
    const vector = batch.getChildAt(0)!;
    expect(vector.toArray()).to.deep.equal(Int32Array.from([7, 9]));
    expect(vector.data[0].values.buffer).to.equal(values.buffer);
  });

  it('rebuilds only schemas without Dictionary or Union types, at any depth', () => {
    const dictionary = new Dictionary(new Utf8(), new Int32());
    const union = new SparseUnion([0], [field('u', new Int32())]);
    expect(canRebuildBatches(new Schema(typedFields))).to.equal(true);
    expect(canRebuildBatches(new Schema([field('d', dictionary)]))).to.equal(false);
    expect(canRebuildBatches(new Schema([field('l', new List(field('element', dictionary)))]))).to.equal(false);
    expect(canRebuildBatches(new Schema([field('s', new Struct([field('u', union)]))]))).to.equal(false);
  });
});
