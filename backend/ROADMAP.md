# Numitrade backend vision — ZEC/USDC perpetual

## North-star objectives
- Deterministic, single-writer matching with bounded latency (<500µs in-memory, <5ms end-to-end under load).
- Lossless persistence (WAL + periodic snapshots) with sub-second recovery and monotonic sequence numbers.
- First market: `ZEC-USDC-PERP` with robust risk, funding, and fair-marking to beat Thinkorswim/TradingView latency and Binance reliability.

## Phase 1 (immediately build)
- Make symbol configurable (env/CLI) across matcher, gateway, market data.
- Add ZEC/USDC index price from external venues (Binance/ZECUSDT + USDTUSDC, Kraken/ZECUSD as fallback) with weighted/median aggregation.
- Enforce contract spec below at order entry; expose in `/api/instruments`.
- Funding + mark price pipeline (1s TWAP, 8h funding window, per-second accrual to allow frequent settlement).
- Persistence hardening: WAL fsync on ack path, snapshot rotation, CRC validated replay.
- Observability: Prometheus metrics already present; add spans, per-endpoint latency histograms, and queue depth gauges.

## Instrument spec — `ZEC-USDC-PERP`
- Contract: 1 ZEC notional.
- Quote currency: USDC.
- Tick size: 0.01 USDC.
- Qty step: 0.001 ZEC.
- Leverage: up to 20x cross; isolated up to 50x.
- Initial / maintenance margin tiers (notional USD):
  - Tier 1: 0–50k, IM 5%, MM 2.5%
  - Tier 2: 50k–250k, IM 7.5%, MM 4%
  - Tier 3: 250k–1m, IM 10%, MM 5%
- Max order qty: 50k ZEC; max order notional: 1m USDC.
- Price bands: reject orders outside ±3% of last mark; widen to ±10% if book depth < 100 ZEC each side.
- Funding: every 8h; clamp rate to ±0.75% per interval; accrue continuously from premium vs index.
- Fees (v0): taker 7bps, maker -1bps rebate; expose via `/api/fees`.

## Architecture adjustments
- **Symbol plumbing**: accept `SYMBOL` env (default `ZEC-USDC-PERP`) in matcher/gateway/marketdata. Use in WAL/snapshot filenames to avoid collisions.
- **Multi-market readiness**: run one matcher instance per instrument; gateway routes via `/:symbol/*` namespaces for REST/WS; fanout channels namespaced by symbol.
- **Index & mark service**: new task in `marketdata` crate:
  - Connectors for REST/WebSocket venues (start with Binance, Kraken).
  - Compute median bid/ask and a 30s fair-price TWAP.
  - Publish `MarketEvent::Index { symbol, px, ts_ns }` and `MarketEvent::Mark { ... }`.
- **Risk service**:
  - Validate tick/step/bands.
  - Margin check per account (cross/isolated) with per-tier params.
  - Notional and position limits; reject or reduce to max-acceptable.
  - Price protection for IOC/FOK respecting latest mark.
- **Funding engine**:
  - Maintain running premium between mark and index mid.
  - Accrue funding continuously; settle to accounts each second (credit/debit).
  - Emit funding events to persistence and `/ws-funding`.
- **Persistence**:
  - Keep WAL per symbol; include header with symbol + version.
  - Snapshot after N deltas or T seconds; upload snapshots to object storage in ops flow.
  - Event log append for audit (orders, execs, funding, liquidations).
- **Liquidations**:
  - Background monitor on positions; trigger partial/full close using IOC with a protection band.
  - Mark bankrupt events and pass to insurance fund accounting.

## API surface (v0.2 proposal)
- `GET /api/instruments` → contract spec, fees, margin tiers.
- `POST /api/:symbol/orders` body `{side, qty, price?, tif?, order_type?, client_id?, reduce_only?, isolated_leverage?}`
  - Enforce qty/price step, price bands, reduce-only, and leverage caps.
- `POST /api/:symbol/orders/:id/cancel`
- `POST /api/:symbol/orders/:id/replace`
- `GET /api/:symbol/book?depth=K` (authorized)
- `GET /api/:symbol/mark` → `{mark_px, index_px, ts_ns}`
- `GET /api/:symbol/funding` → last rate, next timestamp, accrued since last settlement.
- WebSockets:
  - `/ws-feed/:symbol` full deltas; `/ws-feed-top/:symbol` coalesced top-N; `/ws-trade/:symbol` trades; `/ws-md/:symbol` raw index/mark; `/ws-funding/:symbol` funding ticks; `/ws-oe/:symbol` for order entry binary protocol.
- Authentication: API key (header/Bearer); rate limits per IP/key and per-route.

## Operational plan
- Metrics: queue depths, WAL fsync latency, snapshot duration, funding calc time, index source freshness, rejection reasons, API p99/p999, WebSocket backpressure drops.
- Alarms: stale index (>3s), high rejection rate (>5%), delta queue > 75%, WAL error, snapshot failure, price band hits > 10% of orders.
- Deployment: stateless gateway; matcher pinned to dedicated core; persistence on fast disk with fsync; periodic snapshot upload; blue/green for gateway.
- Security: TLS termination, HMAC signing (planned), audit log for admin actions, secrets via env/secret store.
- Compliance: retain order/fill/funding events for 5y; deterministic replay via snapshot + WAL.

## Next steps for backend team
1) Wire `SYMBOL` across gateway/matcher/marketdata; derive WAL/snapshot paths per symbol.
2) Implement instrument registry (`shared/instrument.rs`) backed by static config for `ZEC-USDC-PERP`.
3) Add risk validation against instrument config (tick/step/band/max notionals).
4) Build index adapter (start with Binance ZECUSDT, derive USDC via USDTUSDC) and mark publisher.
5) Implement funding calculator + `/ws-funding` + persistence of funding events.
6) Namespaced REST/WS routes and auth per symbol.
7) Liquidation monitor using mark price and margin tiers.
8) Expand metrics/alarms and add latency histograms to gateway.
