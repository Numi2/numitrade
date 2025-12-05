export const HEADER_LEN = 16;
export const PROTOCOL_VERSION = 1;

export const MsgType = {
  Snapshot: 1,
  Delta: 2,
  Control: 3,
} as const;
export type MsgType = (typeof MsgType)[keyof typeof MsgType];

export const ControlKind = {
  Order: 1,
  Error: 2,
  Resync: 3,
} as const;
export type ControlKind = (typeof ControlKind)[keyof typeof ControlKind];

export type DecodeError = 'length' | 'crc' | 'type';
export type Level = { price: number; qty: number };

export type Frame =
  | { kind: 'snapshot'; seq: number; ts: number; bids: Level[]; asks: Level[] }
  | { kind: 'delta'; seq: number; ts: number; side: 'bid' | 'ask'; price: number; qty: number }
  | { kind: 'control_error'; seq: number; code: number; detail: number }
  | { kind: 'resync'; seq: number; expected: number; code: number };

export type DecodeResult =
  | { ok: true; frame: Frame }
  | { ok: false; error: DecodeError };

export function decodeFrame(buf: ArrayBuffer): DecodeResult {
  if (buf.byteLength < HEADER_LEN) return { ok: false, error: 'length' };
  const view = new DataView(buf);
  const msgType = view.getUint16(0, true);
  const len = view.getUint16(2, true);
  const seq = Number(view.getBigUint64(4, true));
  const crc = view.getUint32(12, true);
  if (buf.byteLength < HEADER_LEN + len) return { ok: false, error: 'length' };
  const bodyBytes = new Uint8Array(buf, HEADER_LEN, len);
  if (computeCrc32(bodyBytes) !== crc) return { ok: false, error: 'crc' };
  const bodyView = new DataView(buf, HEADER_LEN, len);

  if (msgType === MsgType.Snapshot) {
    const frame = decodeSnapshot(bodyView, seq);
    return frame ? { ok: true, frame } : { ok: false, error: 'length' };
  }
  if (msgType === MsgType.Delta) {
    const frame = decodeDelta(bodyView, seq);
    return frame ? { ok: true, frame } : { ok: false, error: 'length' };
  }
  if (msgType === MsgType.Control) {
    const frame = decodeControl(bodyView, seq);
    return frame ? { ok: true, frame } : { ok: false, error: 'type' };
  }
  return { ok: false, error: 'type' };
}

function decodeSnapshot(view: DataView, seq: number): Frame | null {
  if (view.byteLength < 20) return null;
  const snapSeq = Number(view.getBigUint64(0, true));
  const ts = Number(view.getBigUint64(8, true));
  const bidCount = view.getUint16(16, true);
  const askCount = view.getUint16(18, true);
  let offset = 20;
  const bids: Level[] = [];
  for (let i = 0; i < bidCount; i++) {
    if (offset + 16 > view.byteLength) return null;
    const price = Number(view.getBigInt64(offset, true));
    const qty = Number(view.getBigInt64(offset + 8, true));
    bids.push({ price, qty });
    offset += 16;
  }
  const asks: Level[] = [];
  for (let i = 0; i < askCount; i++) {
    if (offset + 16 > view.byteLength) return null;
    const price = Number(view.getBigInt64(offset, true));
    const qty = Number(view.getBigInt64(offset + 8, true));
    asks.push({ price, qty });
    offset += 16;
  }
  return { kind: 'snapshot', seq: snapSeq || seq, ts, bids, asks };
}

function decodeDelta(view: DataView, frameSeq: number): Frame | null {
  if (view.byteLength < 33) return null;
  const side = view.getUint8(0) === 0 ? 'bid' : 'ask';
  const price = Number(view.getBigInt64(1, true));
  const qty = Number(view.getBigInt64(9, true));
  const seq = Number(view.getBigUint64(17, true)) || frameSeq;
  const ts = Number(view.getBigUint64(25, true));
  return { kind: 'delta', side, price, qty, seq, ts };
}

function decodeControl(view: DataView, headerSeq: number): Frame | null {
  if (view.byteLength < 8) return null;
  const version = view.getUint16(0, true);
  const kind = view.getUint8(2);
  if (version !== PROTOCOL_VERSION) return null;
  if (kind === ControlKind.Error) {
    if (view.byteLength < 16) return null;
    const code = view.getUint16(4, true);
    const detail = view.getUint16(6, true);
    const seq = Number(view.getBigUint64(8, true)) || headerSeq;
    return { kind: 'control_error', seq, code, detail };
  }
  if (kind === ControlKind.Resync) {
    if (view.byteLength < 16) return null;
    const code = view.getUint16(4, true);
    const expected = Number(view.getBigUint64(8, true));
    return { kind: 'resync', seq: headerSeq, expected, code };
  }
  return null;
}

export function encodeOrder(
  side: 'bid' | 'ask',
  price: number,
  qty: number,
  seq = 0,
  reduceOnly = false,
): Uint8Array {
  const body = new ArrayBuffer(24);
  const view = new DataView(body);
  view.setUint16(0, PROTOCOL_VERSION, true);
  view.setUint8(2, ControlKind.Order);
  view.setUint8(3, reduceOnly ? 1 : 0); // flags: bit0 reduce-only
  view.setUint8(4, side === 'bid' ? 0 : 1);
  view.setBigInt64(8, BigInt(price), true);
  view.setBigInt64(16, BigInt(qty), true);

  const frame = new ArrayBuffer(HEADER_LEN + body.byteLength);
  const header = new DataView(frame);
  const crc = computeCrc32(new Uint8Array(body));
  header.setUint16(0, MsgType.Control, true);
  header.setUint16(2, body.byteLength, true);
  header.setBigUint64(4, BigInt(seq), true);
  header.setUint32(12, crc, true);
  new Uint8Array(frame).set(new Uint8Array(body), HEADER_LEN);
  return new Uint8Array(frame);
}

// crc32 (IEEE) compatible with Rust crc32fast
const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
      c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
    table[i] = c >>> 0;
  }
  return table;
})();

function computeCrc32(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.length; i++) {
    const idx = (crc ^ bytes[i]) & 0xff;
    crc = (crc >>> 8) ^ CRC_TABLE[idx];
  }
  return (crc ^ 0xffffffff) >>> 0;
}
