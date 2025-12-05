# Numitrade DEX execution notes

This folder tracks the concrete execution of the ZEC/USDC perpetual roadmap for the exchange stack. Items completed so far are implemented directly in the Rust backend; future DEX-facing features (UI, additional services) should be staged here.

## What’s implemented now
- Symbol plumbing via `SYMBOL` env with default `ZEC-USDC-PERP` across gateway, matcher spawn, and simulated market data.
- Symbol-scoped persistence paths: WAL/snapshot defaults now include the symbol, and event log defaults to `data/<SYMBOL>-events.log`.
- Simulated feed can start at configurable price via `SIM_START_PX`.

## How to run locally
```
cd backend
SYMBOL=ZEC-USDC-PERP SIM_START_PX=120 cargo run -p gateway
```
The gateway listens on `0.0.0.0:9000`; WebSocket endpoints remain `/ws-feed`, `/ws-feed-top`, `/ws-trade`, `/ws-md`, `/ws-oe`.

## Next execution steps (aligned to roadmap)
- Expose instrument registry and contract specs via `/api/instruments`.
- Enforce tick/qty steps, price bands, and notional limits at order entry based on instrument config.
- Add external index/mark price adapters (Binance/Kraken) and publish mark/funding streams.
- Namespaced REST/WS routes per symbol for multi-market readiness.
- Persistence hardening: WAL fsync on ack path, CRC replay validation, snapshot rotation to object storage.

## New smart-contract package (this folder)
- Solidity contracts live in `contracts/src`:
  - `CollateralVault`: USDC margin vault with market-authorized PnL/fee adjustments.
  - `PerpMarket`: per-market engine with leverage/maintenance checks, funding, liquidation.
  - `OracleRegistry`: price + staleness guard (mock/testnet friendly).
  - `MatcherRegistry`: allowlist of off-chain matchers/relays that can call `trade`.
  - `PredictionBinary`: binary up/down rounds on oracle prices (e.g., TSLA index).
  - `OptionsDesk`: synthetic European options with per-series overrides and reentrancy guards.
- Contract defaults: 500x max leverage (configurable), 7.5% maintenance, maker/taker 2/6 bps, 0.5% liquidation penalty. Options writer margin default 5% of capped payoff (~20x). Funding is keeper-pushed.
- Build/deploy with Foundry/Hardhat (framework-agnostic). See `contracts/README.md` for wiring steps and risk parameters.
