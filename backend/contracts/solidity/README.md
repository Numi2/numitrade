# Numitrade Perps & Options  Low-Latency Stack

Contracts live in this folder and are designed for a matcher-first, ultra-low-latency flow where execution is decided off-chain, while risk, settlement, and price integrity are enforced on-chain.

## Contracts

- `PerpInterfaces.sol`
  - Minimal ERC20, oracle, matcher-registry interfaces.
  - `PerpMath` helper and `ReentrancyGuard`.

- `ZecUsdcPerp.sol`
  - Isolated-margin perpetual engine for ZEC/USDC.
  - Off-chain matcher calls `trade(sizeDelta, price, maxSlippageBps)`; slippage checked against oracle mark.
  - Funding: `pushFundingRate(int256 rateX18)` updates per-second signed rate; funding is accrued on interactions.
  - Risk: maintenance 5%, leverage guard 20x notional vs margin, slippage cap 1.2%.
  - Lifecycle: `deposit`, `withdraw` (safety checked), `trade`, `liquidate`.
  - Events: `Deposit`, `Withdraw`, `Trade`, `FundingUpdated`, `Liquidation`, plus admin updates.
  - Admin/risk: `setOracle`, `setMatcherRegistry`, `setRiskGuardian`.
  - Matcher allowlist via `IMatcherRegistry`; current flow attributes trades to `tx.origin` (adjust if you prefer explicit trader argument).

- `PerpAmm.sol`
  - Constant-product vAMM for ZEC/USDC pricing and impact, meant to pair with the matcher.
  - Virtual base reserves, real USDC quotes; fees in bps.
  - Swaps: `swapQuoteForBase` (USDC in, virtual base out) and `swapBaseForQuote` (virtual base in, USDC out).
  - LP: `addLiquidity`, `removeLiquidity`; minimal LP token accounting.
  - Views: `markPrice`, `getQuoteOut`, `getBaseOut`.

## Intended Architecture

- Frontend hits matcher/backends; matcher enforces risk locally and calls `trade` on `ZecUsdcPerp` with signed intents.
- Oracle supplies 8-dec price; contract converts to 6-dec USDC. Keep oracle fresh to avoid slippage reverts.
- Funding keepers push rates; accrual happens on interaction (`trade`, `withdraw`, `liquidate`).
- AMM supplies on-chain price curve; matcher can consult `getQuoteOut/getBaseOut` to quote impact or settle deltas.

## Deployment Notes

- Deploy order: USDC token (or mock) → oracle → matcher-registry → `ZecUsdcPerp` (ctor: usdc, oracle, registry, riskGuardian) → `PerpAmm` (ctor: usdc, initBase, initQuote, feeBps).
- Set risk guardian to multisig; keep matcher registry updatable for circuit-breakers.
- Pick initial reserves so `markPrice` ≈ oracle at T0; e.g., baseReserves=1e10 (virtual) and quoteReserves = baseReserves * oraclePrice / 1e6.
- Gateway/matcher env: `PRICE_GUARD_BPS` (bps band vs mark), `MAX_QTY`, `MAX_NOTIONAL`, `WAL_PATH`, `SNAPSHOT_PATH`, `SNAPSHOT_EVERY`. The gateway mark oracle currently derives mid/last from market data; wire to Chainlink/AMM marks in prod.
- Order API can carry optional `tp`/`sl` (not yet persisted on-chain) and a `trader` tag; matcher stores them for downstream OE/strategy attribution.

## What’s Next

- **Explicit trader arg:** Replace `tx.origin` attribution in `trade` with a signed `trader` param (EIP-712) to avoid origin coupling.
- **Cross-margin mode:** Add optional portfolio margin vs isolated-only.
- **Auto-funding keeper:** Cron/gelato job to call `pushFundingRate` + a read-only view for pending funding.
- **Insurance fund:** Skim liquidation penalties and negative PnL to a fund; backstop bad debt.
- **Fee routing:** Route AMM fees and liquidation penalties to protocol treasury/insurance.
- **Multiple markets:** Clone `ZecUsdcPerp` per instrument; consider a factory and shared registry/oracle router.
- **Oracle resilience:** Add twap/medianization and stale-price guards.
- **Audits/tests:** Add Foundry/Hardhat tests for slippage, liquidation edge cases, funding accrual, and AMM invariants.
