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

import { Data, DataType, RecordBatch, Schema, Struct, TypeMap, makeData } from 'apache-arrow';
import HiveDriverError from '../errors/HiveDriverError';

/**
 * One column (or child) of a `KernelColumnarBatch`: the fields of an Arrow C
 * Data Interface `ArrowArray`, as the napi binding's `fetchNextColumnarBatch()`
 * returns them. Defined locally (like `KernelFetchHandle`) because the pinned
 * binding's generated typings predate the method.
 *
 * - `offset` is in elements and applies to every buffer (bit-wise for bitmaps).
 * - `buffers` follow the Arrow columnar-format order. For every type but Null,
 *   `buffers[0]` is the validity bitmap, or `null` when there are no nulls.
 * - Each buffer is a view over native memory that stays valid until it is
 *   garbage-collected, and starts 8-byte aligned, so typed-array views over it
 *   are safe.
 */
export interface KernelColumnarArray {
  length: number;
  offset: number;
  nullCount: number;
  buffers: Array<Buffer | null>;
  children: Array<KernelColumnarArray>;
}

/** One result batch from `fetchNextColumnarBatch()`; `columns[i]` is field `i` of `schema()`. */
export interface KernelColumnarBatch {
  numRows: number;
  columns: Array<KernelColumnarArray>;
}

function isRebuildable(type: DataType): boolean {
  return (
    !DataType.isDictionary(type) &&
    !DataType.isUnion(type) &&
    (type.children ?? []).every((child) => isRebuildable(child.type))
  );
}

/**
 * Whether `toRecordBatch` can rebuild batches of `schema`. Dictionary and Union
 * arrays use other buffer layouts; the kernel emits neither today, so results
 * containing them keep the IPC path.
 */
export function canRebuildBatches(schema: Schema<TypeMap>): boolean {
  return schema.fields.every((field) => isRebuildable(field.type));
}

function toData(type: DataType, array: KernelColumnarArray): Data {
  const { offset, length } = array;
  const [nullBitmap, first, second] = array.buffers;
  const children = array.children.map((child, index) => toData(type.children[index].type, child));
  // These types list their value offsets before their data (if any).
  const hasValueOffsets =
    DataType.isUtf8(type) || DataType.isBinary(type) || DataType.isList(type) || DataType.isMap(type);
  const props = {
    type,
    length: offset + length,
    nullCount: array.nullCount,
    nullBitmap,
    valueOffsets: hasValueOffsets ? first : undefined,
    data: hasValueOffsets ? second : first,
    child: children[0],
    children,
  };
  const data = makeData(props);
  // apache-arrow applies `Data.offset` only to bitmaps and expects the other
  // buffers (and Struct children) to be pre-sliced, whereas the C Data Interface
  // offset applies to all of them. So build the unsliced array and let the
  // zero-copy `slice` apply the offset.
  return offset === 0 ? data : data.slice(offset, length);
}

/**
 * Rebuilds a columnar batch as an apache-arrow `RecordBatch` of `schema` over
 * the native buffers, without copying them. The batch is assembled exactly as
 * apache-arrow's IPC reader assembles a decoded one, so `ArrowResultConverter`
 * sees the same structure as on the IPC path.
 */
export function toRecordBatch(schema: Schema<TypeMap>, batch: KernelColumnarBatch): RecordBatch<TypeMap> {
  // Column `i` is rebuilt as field `i`, so a count mismatch would otherwise
  // surface as an opaque TypeError or as values decoded against the wrong field.
  if (batch.columns.length !== schema.fields.length) {
    throw new HiveDriverError(
      `kernel result: columnar batch has ${batch.columns.length} columns but the result schema has ${schema.fields.length}`,
    );
  }
  const children = schema.fields.map((field, index) => toData(field.type, batch.columns[index]));
  return new RecordBatch(schema, makeData({ type: new Struct(schema.fields), length: batch.numRows, children }));
}
