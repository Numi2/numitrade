/// <reference lib="webworker" />
import { decodeFrame, encodeOrder, type Frame, type DecodeResult } from '../lib/protocol';
import { loadBookWasm, type WasmBookInstance } from '../wasm/book';

export type WorkerInit = { kind: 'start'; url: string; levels: number } | { kind: 'init'; levels: number };
export type WorkerOrder = { kind: 'order'; side: 'bid' | 'ask'; price: number; qty: number };
export type WorkerBookJson = {
  kind: 'book_json';
  bids: { price: number; qty: number }[];
  asks: { price: number; qty: number }[];
  seq: number;
  ts: number;
};

const STATUS_BYTES = 16;
const IDX_SEQ = 0;
const IDX_STATUS = 1;
const IDX_TS = 2;
const IDX_ERR = 3;
const STATUS_CONNECTED = 1 << 0;
const STATUS_STALE = 1 << 1;

let socket: WebSocket | null = null;
let controlBuf: SharedArrayBuffer;
let bidsBuf: SharedArrayBuffer;
let asksBuf: SharedArrayBuffer;
let control: Int32Array;
let bids: Int32Array;
let asks: Int32Array;
let levelCount = 16;
let snapshotUrl = '';
let lastSeq = 0;
let resyncing = false;
let pending: Frame[] = [];
let wasmBook: WasmBookInstance | null = null;
let wasmReady = false;

function initShared(levels: number) {
  levelCount = levels;
  controlBuf = new SharedArrayBuffer(STATUS_BYTES);
  bidsBuf = new SharedArrayBuffer(levels * 2 * Int32Array.BYTES_PER_ELEMENT);
  asksBuf = new SharedArrayBuffer(levels * 2 * Int32Array.BYTES_PER_ELEMENT);
  control = new Int32Array(controlBuf);
  bids = new Int32Array(bidsBuf);
  asks = new Int32Array(asksBuf);
  postMessage({ kind: 'ready', controlBuf, bidsBuf, asksBuf, levels }, []);
}

function connect(url: string) {
  if (socket) {
    try {
      socket.close();
    } catch {
      // ignore
    }
  }
  resyncing = false;
  pending = [];
  lastSeq = 0;
  snapshotUrl = deriveSnapshotUrl(url);
  socket = new WebSocket(url);
  socket.binaryType = 'arraybuffer';
  socket.onopen = () => {
    setStatusFlag(STATUS_CONNECTED, true);
  };
  socket.onclose = () => setStatusFlag(STATUS_CONNECTED, false);
  socket.onerror = () => {
    setStatusFlag(STATUS_CONNECTED, false);
    setError(1);
  };
  socket.onmessage = (evt) => {
    handleInbound(decodeFrame(evt.data));
  };
  initWasm();
}

async function initWasm() {
  try {
    const mod = await loadBookWasm();
    wasmBook = new mod.WasmBook('SYNTH');
    wasmReady = true;
  } catch (err) {
    console.warn('wasm init failed; using TS merge', err);
    wasmBook = null;
    wasmReady = false;
  }
}

function handleInbound(res: DecodeResult) {
  if (!res.ok) {
    if (res.error === 'crc' || res.error === 'length') {
      triggerResync(res.error === 'crc' ? 2 : 3);
    }
    return;
  }
  const frame = res.frame;
  if (resyncing) {
    if (frame.kind === 'delta' || frame.kind === 'snapshot') {
      bufferFrame(frame);
    }
    return;
  }
  if (frame.kind === 'snapshot') {
    applySnapshot(frame.bids, frame.asks, frame.seq, frame.ts);
    return;
  }
  if (frame.kind === 'delta') {
    if (lastSeq !== 0 && frame.seq !== lastSeq + 1) {
      triggerResync(3);
      return;
    }
    applyDelta(frame);
    return;
  }
  if (frame.kind === 'resync') {
    triggerResync(frame.code);
    return;
  }
  if (frame.kind === 'control_error') {
    setError(frame.code);
    setStatusFlag(STATUS_STALE, true);
  }
}

type Level = { price: number; qty: number } | [number, number];

function normalize(levels: Level[]): { price: number; qty: number }[] {
  return levels.map((l) => {
    if (Array.isArray(l)) {
      return { price: Number(l[0]), qty: Number(l[1]) };
    }
    return { price: Number(l.price), qty: Number(l.qty) };
  });
}

function applySnapshot(bidLevels: Level[], askLevels: Level[], seq: number, ts: number) {
  const bidsObj = normalize(bidLevels);
  const asksObj = normalize(askLevels);
  if (wasmReady && wasmBook) {
    const bidFlat = flattenToBigInt(bidsObj, levelCount);
    const askFlat = flattenToBigInt(asksObj, levelCount);
    wasmBook.apply_snapshot(bidFlat, askFlat, BigInt(seq), BigInt(ts));
    writeFromWasm();
  } else {
    bids.fill(0);
    asks.fill(0);
    writeSide(bids, bidsObj, true);
    writeSide(asks, asksObj, false);
  }
  Atomics.store(control, IDX_SEQ, seq);
  Atomics.store(control, IDX_TS, ts & 0xffff_ffff);
  lastSeq = seq;
  setStatusFlag(STATUS_STALE, false);
  setError(0);
  postMessage({ kind: 'book', seq, ts });
}

function applyDelta(delta: { side: 'bid' | 'ask'; price: number; qty: number; seq: number; ts: number }) {
  if (wasmReady && wasmBook) {
    wasmBook.apply_delta(delta.side === 'bid' ? 0 : 1, BigInt(delta.price), BigInt(delta.qty), BigInt(delta.seq), BigInt(delta.ts));
    writeFromWasm();
  } else {
    const target = delta.side === 'bid' ? bids : asks;
    const price = Math.trunc(delta.price);
    const qty = Math.trunc(delta.qty);
    const idx = findIndex(target, price, delta.side === 'bid');
    if (idx >= 0) {
      target[idx * 2 + 1] = qty;
    } else {
      insertLevel(target, price, qty, delta.side === 'bid');
    }
  }
  Atomics.store(control, IDX_SEQ, delta.seq);
  Atomics.store(control, IDX_TS, delta.ts & 0xffff_ffff);
  lastSeq = delta.seq;
}

function writeSide(arr: Int32Array, levels: { price: number; qty: number }[], desc: boolean) {
  const sorted = [...levels].sort((a, b) => (desc ? b.price - a.price : a.price - b.price));
  const limit = Math.min(sorted.length, levelCount);
  for (let i = 0; i < limit; i++) {
    arr[i * 2] = Math.trunc(sorted[i].price);
    arr[i * 2 + 1] = Math.trunc(sorted[i].qty);
  }
}

function findIndex(arr: Int32Array, price: number, desc: boolean): number {
  for (let i = 0; i < levelCount; i++) {
    const p = arr[i * 2];
    if (p === price) return i;
    if (p === 0) break;
    if (desc && p < price) break;
    if (!desc && p > price) break;
  }
  return -1;
}

function insertLevel(arr: Int32Array, price: number, qty: number, desc: boolean) {
  for (let i = 0; i < levelCount; i++) {
    const p = arr[i * 2];
    if (p === 0) {
      arr[i * 2] = price;
      arr[i * 2 + 1] = qty;
      return;
    }
    const shouldInsert = desc ? price > p : price < p;
    if (shouldInsert) {
      // shift down one slot
      for (let j = levelCount - 1; j > i; j--) {
        arr[j * 2] = arr[(j - 1) * 2];
        arr[j * 2 + 1] = arr[(j - 1) * 2 + 1];
      }
      arr[i * 2] = price;
      arr[i * 2 + 1] = qty;
      return;
    }
  }
}

function handleOrder(msg: WorkerOrder) {
  if (!socket || socket.readyState !== WebSocket.OPEN) return;
  const frame = encodeOrder(msg.side, msg.price, msg.qty, 0);
  socket.send(frame);
}

function triggerResync(code: number) {
  if (resyncing) return;
  resyncing = true;
  setStatusFlag(STATUS_STALE, true);
  setError(code);
  void fetchAndApplySnapshot().finally(() => {
    resyncing = false;
    flushBuffered();
  });
}

async function fetchAndApplySnapshot() {
  try {
    const resp = await fetch(snapshotUrl, { cache: 'no-store' });
    if (!resp.ok) throw new Error(`snapshot http ${resp.status}`);
    const buf = await resp.arrayBuffer();
    const decoded = decodeFrame(buf);
    if (!decoded.ok || decoded.frame.kind !== 'snapshot') {
      throw new Error('invalid snapshot frame');
    }
    applySnapshot(decoded.frame.bids, decoded.frame.asks, decoded.frame.seq, decoded.frame.ts);
  } catch (err) {
    console.warn('resync failed', err);
  }
}

function bufferFrame(frame: Frame) {
  if (pending.length > 2048) {
    pending = [];
    return;
  }
  pending.push(frame);
}

function flushBuffered() {
  if (!pending.length) return;
  pending.sort((a, b) => {
    const sa = a.kind === 'delta' || a.kind === 'snapshot' ? a.seq : 0;
    const sb = b.kind === 'delta' || b.kind === 'snapshot' ? b.seq : 0;
    return sa - sb;
  });
  for (const frame of pending) {
    if (frame.kind === 'snapshot') {
      applySnapshot(frame.bids, frame.asks, frame.seq, frame.ts);
    } else if (frame.kind === 'delta') {
      if (lastSeq !== 0 && frame.seq !== lastSeq + 1) {
        triggerResync(3);
        break;
      }
      applyDelta(frame);
    }
  }
  pending = [];
}

function setStatusFlag(flag: number, enabled: boolean) {
  const current = Atomics.load(control, IDX_STATUS);
  const next = enabled ? current | flag : current & ~flag;
  Atomics.store(control, IDX_STATUS, next);
}

function setError(code: number) {
  Atomics.store(control, IDX_ERR, code);
}

function deriveSnapshotUrl(wsUrl: string): string {
  try {
    const u = new URL(wsUrl);
    u.protocol = u.protocol === 'wss:' ? 'https:' : 'http:';
    u.pathname = '/snapshot';
    u.search = '';
    u.hash = '';
    return u.toString();
  } catch {
    return '/snapshot';
  }
}

function flattenToBigInt(levels: { price: number; qty: number }[], limit: number): BigInt64Array {
  const flat: bigint[] = [];
  const depth = Math.min(levels.length, limit);
  for (let i = 0; i < depth; i++) {
    flat.push(BigInt(Math.trunc(levels[i].price)));
    flat.push(BigInt(Math.trunc(levels[i].qty)));
  }
  return BigInt64Array.from(flat);
}

function writeFromWasm() {
  if (!wasmBook) return;
  const bidFlat = Array.from(wasmBook.top_bids(levelCount)).map((v) => Number(v));
  const askFlat = Array.from(wasmBook.top_asks(levelCount)).map((v) => Number(v));
  bids.fill(0);
  asks.fill(0);
  writeFlatArray(bids, bidFlat);
  writeFlatArray(asks, askFlat);
}

function writeFlatArray(target: Int32Array, flat: number[]) {
  const limit = Math.min(levelCount * 2, flat.length);
  for (let i = 0; i < limit; i++) {
    target[i] = Math.trunc(flat[i]);
  }
}

self.onmessage = (evt: MessageEvent<WorkerInit | WorkerOrder | WorkerBookJson>) => {
  const data = evt.data;
  if (data.kind === 'start') {
    initShared(data.levels);
    connect(data.url);
  } else if (data.kind === 'init') {
    initShared(data.levels);
  } else if (data.kind === 'order') {
    handleOrder(data);
  } else if (data.kind === 'book_json') {
    applySnapshot(data.bids, data.asks, data.seq, data.ts);
  }
};

export default null;

