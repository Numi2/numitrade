## Overview
Minimal steps to run, test, and smoke-check the system locally or in CI.

### Services
- Backend: `backend/crates/exchange` (HTTP/WS), depends on Postgres URL and market data source.
- Market data: Massive (real) or simulated; Massive requires REST/WS base URLs and API key.
- Frontend: `frontend` (Vite), calls backend HTTP/WS.

### Environment
- Required backend env (typical):
  - `DATABASE_URL` — Postgres connection.
  - `RPC_URL` — chain RPC.
  - `MD_SOURCE` — `sim` or `binance` or `massive`.
  - For Massive: `MASSIVE_API_KEY` (or `MASSIVE_API_PY` / `massive_api_py`), `MASSIVE_API_BASE_URL`, `MASSIVE_WS_BASE_URL`, `MASSIVE_S3_ACCESS_KEY_ID`, `MASSIVE_S3_SECRET_ACCESS_KEY`, `MASSIVE_S3_ENDPOINT`, `MASSIVE_S3_BUCKET`.
  - Optional tuning: `MD_TWAP_NS`, `MD_STALE_NS`, `PRICE_GUARD_BPS`, `FUNDING_INTERVAL_SECS`, `LIQ_INTERVAL_SECS`.
- Frontend:
  - `VITE_API_URL`, `VITE_WS_URL` to point at backend.

### Local test commands
- Backend unit/integration: `cd backend && cargo test -p exchange`
- Frontend mocked E2E: `cd frontend && npm install && npx playwright install chromium && npm run test:e2e`

### Real-backend smoke (requires running backend + market data)
```
cd frontend
REAL_API_BASE="http://localhost:8080" \
REAL_WS_BASE="ws://localhost:8080/ws" \
REAL_MARKET_ID="YOUR_OPTION_ID" \
REAL_API_KEY="..." \
REAL_API_SECRET="..." \
REAL_ORDER_SIZE="1" \
REAL_ORDER_PRICE="1" \
npm run test:smoke:real
```

### CI
- GitHub Actions workflow `.github/workflows/ci.yml` runs:
  - Backend: `cargo test --workspace`
  - Frontend mocked E2E: `npm run test:e2e`
  - Optional real smoke: `npm run test:smoke:real` when `REAL_*` secrets are provided.

### Observability
- Metrics endpoint: `GET /metrics` (Prometheus format) exposes funding/liquidation and marketdata counters.
- Logs: structured logs for funding runs, liquidations, market data reconnects; API key operations logged without secrets.
