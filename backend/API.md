## REST API (base `/v1`)

All trading/account routes require `X-Api-Key` and `X-Api-Secret` headers.

- `POST /auth/api-keys`
  - Body: `{"wallet_address":"0x...","permissions":["read","trade"]}`
  - Returns generated `api_key` + `api_secret`.
- `GET /markets`
  - Lists option series metadata (strike, expiry, call/put, status, max_payoff).
- `GET /orderbook?option_id=...&depth=10`
  - Aggregated bids/asks plus sequence.
- `GET /trades?option_id=...&limit=50`
  - Recent public trades for series.
- `POST /orders`
  - Headers: auth.
  - Body:
    ```json
    {
      "option_id": "1",
      "side": "BUY",
      "type": "LIMIT",
      "price": "123.45",
      "size": "10",
      "time_in_force": "GTC"
    }
    ```
  - Performs risk check then matches; returns order id + fills.
- `DELETE /orders/{id}`
  - Cancel open/partial order.
- `GET /orders/open`
  - Open/partial orders for API key user.
- `GET /fills`
  - User fills (maker+taker).
- `GET /account/balances`
  - `{ equity_x8 }` from `CollateralVault.marginBalance`.
- `GET /account/positions`
  - Net size, avg entry, realized PnL per option.
- `GET /account/margin`
  - Equity and computed initial/maintenance requirement.

## WebSocket ( `/ws` )

Query params: `channel=book|trades`, optional `option_id`.

- Book channel payload:
  ```json
  {"option_id":"1","bids":[[price,qty],...],"asks":[[price,qty],...],"seq":12}
  ```
- Trades channel payload:
  ```json
  {"trade":{"option_id":"1","price_x8":12345000000,"size":1,"taker_side":"BUY",...}}
  ```

## On-Chain Integration

- Fills enqueue `OptionsDesk.trade(trader, seriesId, sizeDelta, priceX18, isMaker=false)` via relayer key.
- `SeriesCreated` events hydrate `series` table automatically.
- Margin/equity uses `CollateralVault.marginBalance`.

## Massive Market Data Proxies (base `/v1/massive`)

These routes proxy Massive data server-side (Bearer token from env `MASSIVE_API_KEY` / `MASSIVE_API_PY` / `massive_api_py`). No Massive creds are exposed to the browser; call them from the frontend using `VITE_API_URL` base.

- `GET /reference/tickers` — mirrors Massive `/v3/reference/tickers`; supports filters (`ticker`, `type`, `market`, `exchange`, `cusip`, `cik`, `date`, `search`, `active`, `ticker.gte`, `ticker.gt`, `ticker.lte`, `ticker.lt`, `order`, `limit`, `sort`).
- `GET /reference/tickers/{ticker}` — mirrors `/v3/reference/tickers/{ticker}` with optional `date`.
- `GET /reference/tickers/types` — mirrors `/v3/reference/tickers/types`; optional `asset_class`, `locale`.
- `GET /related/{ticker}` — mirrors `/v1/related-companies/{ticker}`.
- `GET /aggs/{ticker}/range/{multiplier}/{timespan}/{from}/{to}` — mirrors `/v2/aggs/ticker/...`; optional `adjusted`, `sort`, `limit`.
- `GET /grouped/{date}` — mirrors `/v2/aggs/grouped/locale/us/market/stocks/{date}`; optional `adjusted`, `include_otc`.
- `GET /open-close/{ticker}/{date}` — mirrors `/v1/open-close/{ticker}/{date}`; optional `adjusted`.

Frontend helper: `frontend/src/lib/massive.ts` exports typed fetchers for all routes (accepts optional `apiBase`, `apiKey`, `traderId`, `signal`).
