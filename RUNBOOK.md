# NUMITRADE Operations Runbook

## Required environment
- Gateway: `SYMBOL`, `API_KEY`, `MAX_QTY`, `MAX_NOTIONAL`, `IM_BPS`, `MM_BPS`, `MD_SOURCE` (`sim`|`binance`|`massive`), `MD_SYMBOL`, `EVENT_LOG_PATH`, `WAL_PATH`, `SNAPSHOT_PATH`.
- Exchange: `DATABASE_URL`, `RPC_URL`, `MD_SOURCE`, `MD_SYMBOL`, `FUNDING_INTERVAL_SECS`, `MARGIN_POLL_INTERVAL_MS`, `WAL_PATH`, `SNAPSHOT_PATH`.
- Massive market data: `MASSIVE_WS_URL`, `MASSIVE_REST_URL`, `MASSIVE_API_KEY` (or `MASSIVE_API_PY` / `massive_api_py`), `MD_TWAP_NS`, `MD_STALE_NS`.
- Real-backend smoke (frontend): `PLAYWRIGHT_WS_ENDPOINT`, `PLAYWRIGHT_AUTH_TOKEN`, `SMOKE_BASE_URL`, `SMOKE_API_KEY`.
- Load test: `LOAD_ORDERS_PER_SEC`, `LOAD_ACCOUNTS`, optional `LOAD_DURATION_SECS`, `LOAD_SYMBOL`.

## Local dev flow
- Start stack (sim data): `cargo run -p gateway` and `cargo run -p exchange` with `MD_SOURCE=sim`.
- Frontend dev: `npm install` then `npm run dev` in `frontend/`.
- Market data only: `cargo run -p md_fanout`.

## Tests
- Unit/integration: `cargo test --workspace`.
- Mocked E2E: `npm run test:e2e` (uses mocked backend).
- Real-backend smoke: `npm run test:smoke:real` (requires staging URLs + creds).
- Load smoke: `cargo run -p loadtest -- --orders-per-sec 200 --accounts 32 --duration 15`.

## Backtesting RNG reproducibility
- Backtest slippage jitter is driven by the `rng_seed` field on the request; every job persists this seed in sled and echoes it from `/v1/backtests/:id/results`.
- To reproduce a run, resubmit the same spec with the original `rng_seed`; equity curves, fills, and metrics will match bit-for-bit.
- Engine version and risk-free rate are also recorded per job to keep analytics consistent across reruns.

## Load test recipe
- Synthetic market data via simulator; orders fan out across accounts with per-order latency histogram and reject/error counters.
- Metrics printed to stdout and exported via Prometheus registries.

## Incident checklists
- Market data outage: check `marketdata_reconnects_total` and `marketdata_staleness_seconds`; flip to `MD_SOURCE=sim` for isolation; restart md_fanout if stuck; verify upstream creds.
- High reject rate: inspect `orders_rejected_total{reason}` vs `orders_submitted_total`; confirm risk bands and margin settings; widen `PRICE_BAND_BPS` only if staleness is low; drain persistent queues if blocked.
- Liquidation storm: watch `liquidations_total{outcome}` and funding rates; ensure mark/index gap < price band; pause new positions by raising `IM_BPS` and `MM_BPS`; verify balances remain non-negative.

## Observability
- Metrics endpoints: gateway `:9000/metrics`, exchange `:9100/metrics`, load harness logs to stdout.
- Logs: structured JSON via `RUST_LOG`/`RUST_LOG_FORMAT=json` (set by default in binaries); secrets are redacted.

## CI
- Default jobs: `cargo fmt -- --check`, `cargo clippy -- -D warnings`, `cargo test --workspace`, `npm run test:e2e`.
- Optional/nightly: short load test (`cargo run -p loadtest -- --duration 10`), real-backend Playwright smoke.

Keep this file updated when operational commands or env surfaces change.
