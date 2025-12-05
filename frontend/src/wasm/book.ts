// Loader for wasm-pack output placed in /public/wasm.
// Build command (run from frontend/):
//   wasm-pack build ../backend/crates/shared_book --target web --out-dir public/wasm
// This produces shared_book.js and shared_book_bg.wasm served statically.

export type WasmModule = {
  default: (input?: RequestInfo | URL | Response | BufferSource | WebAssembly.Module) => Promise<unknown>;
  WasmBook: new (symbol: string) => WasmBookInstance;
};

export type WasmBookInstance = {
  apply_snapshot(bids: BigInt64Array, asks: BigInt64Array, seq: bigint, ts_ns: bigint): void;
  apply_delta(side: number, price: bigint, qty: bigint, seq: bigint, ts_ns: bigint): void;
  top_bids(depth: number): BigInt64Array;
  top_asks(depth: number): BigInt64Array;
};

export async function loadBookWasm(): Promise<WasmModule> {
  const url = new URL('/wasm/shared_book.js', self.location.origin).toString();
  const mod: WasmModule = await import(/* @vite-ignore */ url);
  await mod.default();
  return mod;
}
