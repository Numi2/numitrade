# Changes since last git push

## Overview
- Added a new `synthetic` pricing/risk crate and wired it into the gateway for perpetual-American option indexing.
- Expanded market data and exchange surfaces with Massive REST proxies and frontend helpers.
- Improved backtesting/load testing determinism and matcher reliability; refreshed docs and vision material.

## Backend – Gateway
- Depends on the new `synthetic` crate and builds a `PerpetualAmericanIndexEngine` with a `RealizedVolProvider` and env-driven rate provider; instruments now carry an `INSTRUMENT_ID` alongside the symbol/CCY env knobs.
- New authenticated REST `GET /api/perp-index` returning price, delta, theta, implied vol, mark, strike, and side for the perpetual-American index; defaults strike to the current mark when omitted.
- Refactored account snapshots/funding helpers for less locking and clearer equity/notional aggregation; keeps risk bands/tick sizing configurable via env.

## Backend – Exchange
- Optional Massive REST client created from env; added `/v1/massive/*` proxy routes for reference tickers, ticker details/types, related tickers, historical aggs (with adjusted/sort/limit), grouped aggs (adjusted/include_otc), and daily open/close (adjusted).
- Simplified config (removed separate WS bind), tightened option side handling, and improved on-chain connector timestamp parsing.

## Market Data
- Massive REST client now supports optional params for grouped/historical aggs and adds reference directory, ticker detail/types, related tickers, and daily open/close helpers; exports the new request/response types.
- `MASSIVE_API_KEY` can also be supplied via `MASSIVE_API_PY`/`massive_api_py`; WS harness formatting cleaned up.
- Added tests covering the new REST payloads and metadata parsing.

## Backtest & Load Test
- `BacktestDataStore` supports Massive flatfiles or deterministic synthetic data (single-bar series) for offline/testing; caching helpers made stateless.
- `SimEngine` takes a structured `SimOrderRequest`, tightening margin/notional checks; analytics adjust Sharpe-like calculation and drawdown handling.
- WASM strategy drops fuel bookkeeping; runner updated to the new order API; RNG seeding clarified for reproducibility.
- Load tester switches to a seeded RNG and compact logging setup.

## Matcher & Shared Libraries
- Matcher WAL replay tolerates partial entries, uses slices for fanout, and adds roundtrip/partial WAL tests; submit ACKs now assert positive seq.
- `shared_book` adds `PriceLevel` equality, `BookSide::is_empty`, and simplifies frame parsing; `DelayWheel` now implements `Default`.

## Synthetic Crate (new workspace member)
- New `backend/crates/synthetic` workspace member with instruments/payoffs, lifecycle settlement hooks, perp option pricing/index/funding engines, realized-vol estimator/provider, and a calibration toolkit (historical series builder, grid search scoring).
- Provides `PerpetualAmericanPricer`/`IndexEngine`, `RealizedVolProvider` with floor/cap/premium, risk scheduler scaffolding, and documentation in `synthetic/docs.md`.

## Docs & Frontend
- New root `README.md` summarizing synthetic integration, env knobs, and dev run steps; added `vision.md` product narrative.
- `backend/API.md` documents the Massive proxy routes; RUNBOOKs updated with Massive env aliases and reproducibility notes.
- Frontend helper `frontend/src/lib/massive.ts` exposes typed fetchers for all Massive proxy endpoints (`reference`, `related`, `aggs`, `grouped`, `open-close`) with optional API base/key/trader headers.

## Data/Artifacts
- Added sled cache directory `backend/crates/gateway/data/backtests-test.db/` to persist backtest job metadata/results during dev runs.
