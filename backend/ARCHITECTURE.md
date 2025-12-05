## Numitrade Options Backend Architecture

### Components
- `exchange` (new core service): Axum-based HTTP + WebSocket server exposing `/v1` REST and `/ws` streams. Hosts matching, risk checks, DB, and chain connectivity.
- `matching engine`: In-memory price-time books per `option_id` using `BTreeMap` + FIFO queues. Emits book/trade broadcasts and records fills + order state to Postgres.
- `risk engine`: Reads series metadata + user positions and checks pre-trade margin using vault equity from chain plus capped max payoff per series.
- `chain connector`: Ethers-based client for `OptionsDesk` and `CollateralVault`. Consumes fill stream, submits on-chain `trade` calls, watches `SeriesCreated` events to seed DB, and fetches `marginBalance` for account views.
- `database`: Postgres via SQLx. Tables for users, API keys, series, orders, trades, and positions snapshots (see schema below).
- `websockets`: Broadcast orderbook deltas and public trades (`channel=book|trades`, optional `option_id` filter).

### Data Flow
1. Client authenticates with API key/secret (generated via `/v1/auth/api-keys`). `X-Api-Key` + `X-Api-Secret` headers are required on trading/account endpoints.
2. Order submit:
   - REST → risk engine (expiry + margin check) → matcher.
   - Matcher matches against opposite side by price-time; fills generate DB trades, position updates, WS fanout, and on-chain actions enqueued to the chain connector.
3. On-chain:
   - Chain connector dequeues fills, resolves trader wallet from DB, and sends `OptionsDesk.trade(trader, seriesId, sizeDelta, priceX18, isMaker=false)`.
   - `marginBalance` is read from `CollateralVault` for account/margin views.
   - `SeriesCreated` events hydrate/refresh `series` table (strike, expiry, call/put, max payoff).
4. Book/market data:
   - `/v1/orderbook?option_id=...` returns aggregated levels; `/v1/trades` returns recent fills.
   - WebSocket `/ws?channel=book|trades&option_id=...` streams updates.

### Failure Handling
- Matcher and DB writes are synchronous; on-chain submission is async best-effort (logged on failure).
- IOC orders that do not fully match are canceled; GTC rests in book.
- Risk rejects expired series or insufficient equity.
- Chain event stream errors are logged and retried on next poll.

### Schema (Postgres)
- `users(id, wallet_address, created_at)`
- `api_keys(id, user_id, api_key, api_secret_hash, permissions[], created_at)`
- `series(option_id, underlying_symbol, expiry, strike_x8, is_call, status, max_payoff_x18)`
- `orders(id, user_id, option_id, side, order_type, price_x8, size, remaining_size, status, time_in_force, created_at, updated_at)`
- `trades(id, taker_order_id, maker_order_id, option_id, price_x8, size, taker_side, timestamp, taker_user_id, maker_user_id)`
- `positions_snapshot(user_id, option_id, net_size, avg_entry_x8, realized_pnl_x8, updated_at)`

### Deployment
- Required env: `DATABASE_URL`, `RPC_URL`, `OPTIONS_DESK`, `VAULT`, `RELAYER_KEY`, optional `CHAIN_ID`, `HTTP_BIND`, `WS_BIND`.
- Service listens on `HTTP_BIND` for REST+WS.

### Planned Extensions
- Settlement keeper to call `settleSeries`/`settlePosition`.
- Liquidation bot using vault balances and oracle marks.
- Better mark price sourcing (oracle registry) and maintenance margin bands.
- Signature-based user auth for order entry and per-order risk attribution.
