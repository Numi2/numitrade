use std::collections::HashMap;

use anyhow::Result;
use chrono::NaiveDate;
use futures::future::join_all;
use tokio::task::JoinHandle;

use crate::strategy::{OrderRequest, StrategyContextView, StrategyLimits, WasmStrategy};
use crate::{
    analytics, merge_events, BacktestDataStore, BacktestSpec, DataMode, HistoricalEvent, SimClock,
    SimEngine, SimOrderRequest, StrategyResult,
};

pub struct BacktestRunner {
    datastore: BacktestDataStore,
}

impl BacktestRunner {
    pub fn new(datastore: BacktestDataStore) -> Self {
        Self { datastore }
    }

    pub async fn run(&self, spec: BacktestSpec) -> Result<Vec<StrategyResult>> {
        let mut handles: Vec<JoinHandle<Result<StrategyResult>>> = Vec::new();
        for strat in spec.strategies.clone() {
            let datastore = self.datastore.clone();
            let spec_clone = spec.clone();
            handles.push(tokio::spawn(async move {
                run_single(datastore, spec_clone, strat).await
            }));
        }
        let results = join_all(handles).await;
        let mut out = Vec::new();
        for res in results {
            out.push(res??);
        }
        Ok(out)
    }
}

async fn run_single(
    datastore: BacktestDataStore,
    spec: BacktestSpec,
    strategy: crate::StrategySpec,
) -> Result<StrategyResult> {
    let start_ns = spec.start.timestamp_nanos_opt().unwrap_or(0) as u64;
    let clock = SimClock::new(start_ns);
    let mut engine = SimEngine::new(
        &["default".to_string()],
        spec.initial_capital,
        spec.universe.clone(),
        clock.clone(),
        spec.fee_slippage.clone(),
        spec.rng_seed.unwrap_or(42),
    );
    let mut equity_curve = Vec::new();
    let mut leverage = Vec::new();
    let dates = build_dates(spec.start.naive_utc().date(), spec.end.naive_utc().date());
    let mut trades_map = HashMap::new();
    let mut bars_map = HashMap::new();
    let mut snapshots = Vec::new();
    for inst in &spec.universe {
        match spec.data_mode {
            DataMode::Trades => {
                let (trades, snap) = datastore.load_trades(&inst.symbol, &dates).await?;
                trades_map.insert(inst.symbol.clone(), trades);
                snapshots.extend(snap);
            }
            DataMode::Bars => {
                let (bars, snap) = datastore.load_bars(&inst.symbol, &dates).await?;
                bars_map.insert(inst.symbol.clone(), bars);
                snapshots.extend(snap);
            }
        }
    }
    let events = merge_events(trades_map, bars_map, spec.data_mode.clone());
    let ctx_view = StrategyContextView {
        now_ns: clock.now(),
        positions: engine.positions(),
    };
    let mut wasm = strategy
        .wasm_bytes
        .as_ref()
        .map(|bytes| WasmStrategy::new(bytes, StrategyLimits::default()))
        .transpose()?;
    if let Some(ws) = wasm.as_mut() {
        let init_orders = ws.handle_bar(
            &ctx_view,
            &marketdata::BarRecord {
                symbol: spec.universe[0].symbol.clone(),
                open: 0,
                high: 0,
                low: 0,
                close: 0,
                volume: 0,
                start_ts: clock.now(),
                end_ts: clock.now(),
                exchange: None,
            },
        )?;
        apply_orders(&mut engine, init_orders)?;
    }
    // Capture initial state after strategy initialization/orders so equity reflects any spent cash/positions.
    let (eq0, lev0) = engine.portfolio_point();
    equity_curve.push(eq0);
    leverage.push(lev0);
    for ev in events {
        engine.apply_event(ev.clone());
        match (&mut wasm, ev) {
            (Some(ws), HistoricalEvent::Bar(bar)) => {
                let ctx = StrategyContextView {
                    now_ns: clock.now(),
                    positions: engine.positions(),
                };
                let orders = ws.handle_bar(&ctx, &bar)?;
                apply_orders(&mut engine, orders)?;
            }
            (Some(ws), HistoricalEvent::Trade(tr)) => {
                let ctx = StrategyContextView {
                    now_ns: clock.now(),
                    positions: engine.positions(),
                };
                let orders = ws.handle_bar(
                    &ctx,
                    &marketdata::BarRecord {
                        symbol: tr.symbol.clone(),
                        open: tr.price,
                        high: tr.price,
                        low: tr.price,
                        close: tr.price,
                        volume: tr.size as u64,
                        start_ts: tr.ts_ns,
                        end_ts: tr.ts_ns,
                        exchange: tr.exchange.clone(),
                    },
                )?;
                apply_orders(&mut engine, orders)?;
            }
            _ => {}
        }
        let (eq_pt, lev_pt) = engine.portfolio_point();
        equity_curve.push(eq_pt);
        leverage.push(lev_pt);
    }
    let fills = engine.fills().to_vec();
    let pnl_by_symbol = engine.pnl_per_instrument();
    let analytics = analytics::compute_analytics(
        &equity_curve,
        &leverage,
        &fills,
        &pnl_by_symbol,
        spec.risk_free_rate,
    );
    Ok(StrategyResult {
        id: strategy.id,
        version: strategy.version,
        trades: fills,
        equity_curve,
        return_series: analytics.return_series,
        drawdowns: analytics.drawdown_series,
        leverage,
        metrics: analytics.metrics,
        data_snapshot: snapshots,
        pnl_per_instrument: pnl_by_symbol,
        rng_seed: spec.rng_seed,
        engine_version: spec.engine_version,
    })
}

fn apply_orders(engine: &mut SimEngine, orders: Vec<OrderRequest>) -> Result<()> {
    for order in orders {
        engine.submit_order(SimOrderRequest {
            account: "default".into(),
            symbol: order.symbol.clone(),
            side: order.side,
            qty: order.qty,
            price: order.price,
            tif: order.tif,
            order_type: order.order_type,
        })?;
    }
    Ok(())
}

fn build_dates(start: NaiveDate, end: NaiveDate) -> Vec<NaiveDate> {
    let mut dates = Vec::new();
    let mut current = start;
    while current <= end {
        dates.push(current);
        if let Some(next) = current.succ_opt() {
            current = next;
        } else {
            break;
        }
    }
    dates
}
