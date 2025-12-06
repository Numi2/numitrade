# Numitrade Frontend (placeholder shell)

This UI has been intentionally cleared down to a minimal shell while keeping the reusable building blocks. Use this guide to run it, understand what’s available, and know where to start rebuilding.

## What’s here
- `src/App.tsx`: Tiny placeholder screen so the app builds.
- `src/main.tsx`: Vite/React entry.
- `src/types/domain.ts`: Shared domain types extracted from the old UI (markets, orders, accounts, backtests).
- `src/lib/aiLab.ts`: In-browser backtesting helpers.
- `src/lib/massive.ts`: REST helpers for Massive.
- `src/lib/protocol.ts`: Binary codec for orderbook frames.
- `src/worker/bookWorker.ts`: WebWorker for shared-buffers/WASM orderbook updates.
- `src/wasm/book.ts`: Loader/types for the orderbook WASM module.

## Prereqs
- Node 20+ (npm).
- Optional: `wasm-pack` if you plan to rebuild the orderbook WASM (see `package.json` script `wasm:build`).

## Setup
Create `.env.local` in `frontend/` (not committed):
```
VITE_API_URL=http://localhost:8080
VITE_WS_URL=ws://localhost:8080/ws
VITE_MASSIVE_API_KEY=<your_massive_api_key>
VITE_MASSIVE_WS_URL=wss://delayed.massive.com/stocks
VITE_MASSIVE_REST_BASE=https://api.massive.com
```
Never commit real keys.

Install deps:
```
npm install
```

Run dev server:
```
npm run dev
```

Type-check/build:
```
npm run build
```

## Using the preserved pieces
- Import domain types from `src/types/domain.ts` into new components to avoid retyping backend shapes.
- Use `lib/protocol.ts` and `worker/bookWorker.ts` to keep the existing orderbook path (shared buffers + optional WASM).
- Use `lib/massive.ts` to query Massive REST; it already handles auth headers, timeouts, and parsing.
- Use `lib/aiLab.ts` for quick client-side backtesting or prototyping strategy UIs.

## Rebuild starting points
- Replace `src/App.tsx` with your new layout.
- Wire your routes/components via `src/main.tsx`.
- If you need styles, add your own global CSS (none are currently shipped).

## WASM note
If you need the orderbook WASM artifacts, run:
```
npm run wasm:build
```
This expects `../backend/crates/shared_book` to exist and writes to `public/wasm`.
