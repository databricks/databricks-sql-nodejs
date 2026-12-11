// Arrow and CloudFetch payloads require LZ4 frames, so use the native frame APIs.
import HiveDriverError from '../errors/HiveDriverError';

type Lz4Napi = {
  compressFrameSync(data: Buffer): Buffer;
  decompressFrameSync(data: Buffer): Buffer;
};

// Stable interface used across the driver (lib call sites do `LZ4()!.decode(buf)`).
export interface LZ4Codec {
  encode(data: Buffer): Buffer;
  decode(data: Buffer): Buffer;
  decodeChunks(data: Buffer): Array<Buffer>;
}

// lz4-napi stops at the first frame and can accept a missing end marker.
// Bound each complete frame before letting the native codec validate and decode it.
function decodeChunks(data: Buffer, napi: Lz4Napi): Array<Buffer> {
  const decoded: Array<Buffer> = [];
  let offset = 0;
  const advance = (size: number) => {
    offset += size;
    if (offset > data.length) throw new Error('Truncated LZ4 frame');
  };
  do {
    const start = offset;

    try {
      advance(7);
      if (data.readUInt32LE(start) !== 0x184d2204) throw new Error('Invalid LZ4 frame magic');
      const flags = data[start + 4];
      if (flags & 0x08) advance(8);
      if (flags & 0x01) advance(4);

      for (;;) {
        advance(4);
        const blockSize = data.readUInt32LE(offset - 4);
        if (blockSize === 0) break;
        if (blockSize === 0x80000000) throw new Error('Invalid zero-length LZ4 block');
        advance((blockSize & 0x7fffffff) + (flags & 0x10 ? 4 : 0));
      }
      if (flags & 0x04) advance(4);

      // lz4-napi returns owned buffers; Buffer.from would copy every decoded frame.
      decoded.push(napi.decompressFrameSync(data.subarray(start, offset)));
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      throw new HiveDriverError(`LZ4 frame ${decoded.length} at offset ${start}: ${reason}`);
    }
  } while (offset < data.length);
  return decoded;
}

function tryLoadLZ4Module(): LZ4Codec | undefined {
  let napi: Lz4Napi;
  try {
    napi = require('lz4-napi'); // eslint-disable-line global-require
  } catch (err) {
    // lz4-napi ships prebuilds so this should not normally happen, but keep
    // the load-failure-tolerant contract: if it can't load, LZ4 support is
    // reported as unavailable rather than crashing the driver.
    if (err instanceof Error && 'code' in err && err.code === 'MODULE_NOT_FOUND') {
      return undefined;
    }
    // eslint-disable-next-line no-console
    console.warn('LZ4 module (lz4-napi) failed to load; LZ4-compressed results unavailable', err);
    return undefined;
  }

  return {
    encode: (data: Buffer): Buffer => napi.compressFrameSync(data),
    decode: (data: Buffer): Buffer => {
      const chunks = decodeChunks(data, napi);
      return chunks.length === 1 ? chunks[0] : Buffer.concat(chunks);
    },
    decodeChunks: (data: Buffer): Array<Buffer> => decodeChunks(data, napi),
  };
}

// The null means we already tried resolving and it failed.
let resolvedModule: LZ4Codec | null | undefined;

function getResolvedModule(): LZ4Codec | undefined {
  if (resolvedModule === undefined) {
    resolvedModule = tryLoadLZ4Module() ?? null;
  }
  return resolvedModule === null ? undefined : resolvedModule;
}

export default getResolvedModule;
