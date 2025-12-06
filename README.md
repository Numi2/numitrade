## Numitrade – Perpetual American wiring (dev)

- Gateway now links to the synthetic crate for perpetual-American pricing and realized-vol inference. Market data events update realized vol; env-configured rates feed the index engine.
- New authenticated REST: `/api/perp-index?strike=<f64>&side=call|put` returning price, delta, theta, implied_vol, mark, strike, side.
- Env knobs (examples): `SYMBOL=ZEC-USDC-PERP`, `INSTRUMENT_ID=1`, `CCY=USD`, `RISK_FREE_BPS=0`, `CARRY_BPS=0`, `API_KEY=...`, `MD_SOURCE=sim|binance|massive`, `MD_SYMBOL=<symbol>`, `SIM_START_PX=100`.
- Protocol alignment: orderbook feed continues to use shared_book framing (Snapshot/Delta/Control) with the same header, CRC32, and payload layouts consumed by the frontend protocol client.
- Dev run: `cd backend && cargo run -p gateway` (ensure envs set). Hit `/api/perp-index` or subscribe to `/ws-feed`/`/ws-feed-top` for books, `/ws-trade` for fills.
- Vol behavior: realized vol floors/caps via `RealizedVolConfig::default()` (floor 10%, cap 500%, risk_premium 1.2). Carry maps to `CARRY_BPS`, risk-free to `RISK_FREE_BPS`.


Changes made:
Added offline vol calibration toolkit with historical series builder alias, loss evaluation, grid search, and property-style tests in vol/calibration.rs; exported helpers via vol/mod.rs.
Strengthened realized-vol estimation and provider with clamp monotonicity tests and zero-vol behavior checks.
Funding engine extended: renamed/clamped config, EMA smoothing with snapshot/restore, anchor helper functions, payment scaling/smoothing tests in perp/funding.rs.
Risk layer rebuilt scheduler into tiered priority queues with bucketed cache and priority classifier; added gamma cap checks and refined margin status states in risk/mod.rs and risk/scheduler.rs.
Perpetual pricer guarded against negative outputs and added invariance tests for bounds in pricing/perpetual_american.rs.
Added serde_json and proptest dependencies in Cargo.toml.

