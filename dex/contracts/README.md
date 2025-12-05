## Synthetic Options Desk (L2 / Solidity ^0.8.20)

Production-grade clearing layer for cash-settled European options on oracle-priced indices (TSLA, AAPL, BTC, etc.). Settlement is in USDC (6 decimals). Focus is correctness, risk controls, and observability; compatible with off-chain orderbooks / AMMs that trade the ERC1155 receipts.

### Contracts
- `OracleManager` – symbol → oracle mapping with staleness guard. Oracles must return price (8 decimals) and timestamp; `getPriceStrict` reverts if stale or zero.
- `OptionToken` – ERC1155 for all long options (token ID encodes series). Mint/burn gated by `MarginEngine` (`MINTER_ROLE`).
- `ProductRegistry` – risk-managed series factory. Validates oracle availability, future expiry, strike bounds; stores `OptionSeries` and emits `SeriesCreated`.
- `MarginEngine` – central clearinghouse:
  - USDC deposits/withdrawals.
  - Net positions per option (int: long/short), cross-margin checks, liquidations.
  - Settlement + redemption for expired series.
  - Fees: protocol (write), settlement (redeem), liquidation penalty (70% liquidator / 30% insurance).
- `InsuranceFund` – holds penalties/fees, backstops shortfall on liquidation.
- Tests + mocks: `MockUSDC` (6 decimals), `MockOracle`.

### Data model
```
OptionSeries {
  underlying: bytes32 (lower 96 bits of keccak(symbol))
  expiry: uint64 (unix)
  strike: uint64 (price * 1e8)
  isCall: bool
}
```
Token IDs use the bit layout documented in `src/libraries/OptionEncoding.sol`:
- bit 0: `isCall`
- bits 1–64: `strike`
- bits 65–128: `expiry`
- bits 129–224: underlying key (96 bits)

Units and conversions:
- Prices/strikes: 8 decimals.
- Collateral: 6 decimals (USDC).
- Amount: integer contracts (1 token = 1 option).
- Price → USDC: `usd = priceX8 * amount / 1e2`.
- Settlement payout stored per option in USDC units.

### Margin, valuation, liquidation
- Mark value = intrinsic + `timeValueBps` buffer (default 5% of spot) → `value6 = markX8 * amount / 1e2`.
- Intrinsic: call `max(0, S - K)`, put `max(0, K - S)` using `getPriceStrict`.
- Initial/maintenance (shorts only): `margin = max(notional * marginBps, intrinsic)`, `notional = max(spot, strike) * amount / 1e2`.
- Liquidation: if equity < maintenance, close all positions at oracle mark; seize penalty (default 5% of positive equity, 70/30 split). Underwater pulls from insurance; leftover is recorded as shortfall.

### Lifecycle (per series)
1) Governance/Risk registers oracle in `OracleManager`.
2) Risk manager `createSeries(symbol, expiry, strike, isCall)` in `ProductRegistry`.
3) Trader deposits USDC into `MarginEngine`.
4) Writer `writeOptions(optionId, amount, to)` → short recorded, ERC1155 minted to `to`.
5) Options trade freely; margin tracked only for writers (transfers are not hooked in v1).
6) After expiry buffer, anyone calls `settleExpiredSeries` → settlement price + payout per option fixed.
7) Long holder `redeem` (burn ERC1155) → receives payout minus settlement fee.
8) Writers withdraw remaining collateral once healthy.

### Events
- Collateral: `Deposit`, `Withdraw`.
- Series: `SeriesCreated`, `SeriesSettled`.
- Positions: `OptionsWritten`, `OptionsBurned`.
- Settlement: `Redeemed`.
- Liquidation: `Liquidated`.

### Tests (Foundry layout)
`test/MarginEngine.t.sol` covers:
- Series lifecycle: deposit → write → settle → redeem → withdraw (healthy margin).
- Stale oracle rejection on settlement.
- Liquidation path when shorts are underwater.

### Run
Forge is not installed in this workspace; once available:
```
cd dex/contracts
forge test
```
Remappings live in `foundry.toml` for bundled OpenZeppelin and forge-std stubs.

### Integration helpers
- TypeScript SDK (under `dex/sdk`): `encodeOptionId`, `decodeOptionId`, `symbolToKey`, plus ProductRegistry discovery helpers (`listSeriesForSymbol`, `getSeriesMetadata`). Uses ethers v6; install via `npm install` then `npm run build`.
- Minimal ABI is bundled for ProductRegistry; pass your signer/provider and registry address to `buildProductRegistry`.

### Subgraph / indexer plan (off-chain reconstruction)
- Data sources: `MarginEngine` events (`Deposit`, `Withdraw`, `OptionsWritten`, `OptionsBurned`, `SeriesSettled`, `Redeemed`, `Liquidated`) and `OptionToken` ERC1155 transfers for long ownership. Price settlement data comes from `SeriesSettled`.
- Core entities: `Account`, `OptionSeries`, `Position` (net short/long with running collateral impact), `Redemption`, `Liquidation`, `CollateralFlow` (deposit/withdraw/fee/penalty), `Settlement`.
- Derivations:
  - Net shorts per account from `OptionsWritten`/`OptionsBurned` keyed by optionId.
  - Long balances from ERC1155 TransferSingle/Batch; intrinsic PnL recognized at redemption via `Redeemed`.
  - Equity snapshots can be recomputed off-chain with oracle prices for analytics; on-chain health is authoritative.
- Performance considerations: maintain per-account per-option aggregates to avoid heavy joins; emit daily/hourly snapshots via a subgraph cron if needed.
- Backfill strategy: index from deployment block; for multiple underlyings, namespace by optionId and underlying key to simplify queries.
