/**
 * Binary chunk frame layout (32-byte header + raw binary payload):
 *  0..3   ASCII     "SHRU" magic
 *  4      Uint8     Protocol version (1)
 *  5      Uint8     Frame type (0x01 = CHUNK)
 *  6..7   Uint16    Flags (bit 0 = retransmit)
 *  8..11  Uint32    FNV-1a hash of transferId
 * 12..15  Uint32    chunkId (0-based)
 * 16..23  BigUint64 byte offset
 * 24..27  Uint32    payload byte length
 * 28..31  Uint32    CRC-32 of payload
 * 32..N   Bytes     raw chunk bytes
 */

export const PROTOCOL_VERSION = 1;
export const DEFAULT_CHUNK_SIZE = 512 * 1024; // 512 KiB
export const MIN_WINDOW_SIZE = 20;
export const MAX_WINDOW_SIZE = 30;
export const HEADER_SIZE = 32;

const MAGIC = [0x53, 0x48, 0x52, 0x55];
const FRAME_TYPE_CHUNK = 0x01;
const FLAG_RETRANSMIT = 0x01;

const CRC32_TABLE = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
  let c = i;
  for (let k = 0; k < 8; k++) c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
  CRC32_TABLE[i] = c >>> 0;
}

export function crc32(bytes) {
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.length; i++) {
    crc = CRC32_TABLE[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

export function hashTransferId(transferId) {
  let h = 0x811c9dc5;
  for (let i = 0; i < transferId.length; i++) {
    h ^= transferId.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

export function clampWindowSize(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return 25;
  return Math.min(MAX_WINDOW_SIZE, Math.max(MIN_WINDOW_SIZE, Math.round(n)));
}

export function encodeChunkFrame({ transferId, chunkId, offset, payload, retransmit = false }) {
  const bytes = payload instanceof Uint8Array ? payload : new Uint8Array(payload);
  const buffer = new ArrayBuffer(HEADER_SIZE + bytes.length);
  const view = new DataView(buffer);
  const out = new Uint8Array(buffer);

  out.set(MAGIC, 0);
  view.setUint8(4, PROTOCOL_VERSION);
  view.setUint8(5, FRAME_TYPE_CHUNK);
  view.setUint16(6, retransmit ? FLAG_RETRANSMIT : 0, false);
  view.setUint32(8, hashTransferId(transferId), false);
  view.setUint32(12, chunkId >>> 0, false);
  view.setBigUint64(16, BigInt(offset), false);
  view.setUint32(24, bytes.length >>> 0, false);
  view.setUint32(28, crc32(bytes), false);
  out.set(bytes, HEADER_SIZE);
  return buffer;
}

export function decodeChunkFrame(buffer) {
  const raw = buffer instanceof ArrayBuffer
    ? new Uint8Array(buffer)
    : new Uint8Array(buffer.buffer, buffer.byteOffset, buffer.byteLength);

  if (raw.byteLength < HEADER_SIZE) throw new Error('Malformed frame: too short');
  if (raw[0] !== MAGIC[0] || raw[1] !== MAGIC[1] || raw[2] !== MAGIC[2] || raw[3] !== MAGIC[3]) {
    throw new Error('Invalid frame magic');
  }

  const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  if (view.getUint8(4) !== PROTOCOL_VERSION) throw new Error('Unsupported protocol version');
  if (view.getUint8(5) !== FRAME_TYPE_CHUNK) throw new Error('Unexpected frame type');

  const flags = view.getUint16(6, false);
  const transferTag = view.getUint32(8, false);
  const chunkId = view.getUint32(12, false);
  const offset = Number(view.getBigUint64(16, false));
  const size = view.getUint32(24, false);
  const expectedCrc = view.getUint32(28, false);

  if (raw.byteLength !== HEADER_SIZE + size) throw new Error('Payload length mismatch');
  const payload = raw.subarray(HEADER_SIZE, HEADER_SIZE + size);
  const actualCrc = crc32(payload);
  if (actualCrc !== expectedCrc) throw new Error(`CRC-32 mismatch on chunk ${chunkId}`);

  return {
    retransmit: Boolean(flags & FLAG_RETRANSMIT),
    transferTag,
    chunkId,
    offset,
    size,
    payload,
  };
}

export function compressRanges(chunkIds) {
  const sorted = Array.from(chunkIds).sort((a, b) => a - b);
  if (!sorted.length) return [];
  const ranges = [];
  let start = sorted[0];
  let prev = sorted[0];
  for (let i = 1; i < sorted.length; i++) {
    if (sorted[i] === prev + 1) prev = sorted[i];
    else {
      ranges.push([start, prev]);
      start = prev = sorted[i];
    }
  }
  ranges.push([start, prev]);
  return ranges;
}

export function expandRanges(ranges) {
  const set = new Set();
  for (const [start, end] of ranges || []) {
    for (let i = start; i <= end; i++) set.add(i);
  }
  return set;
}