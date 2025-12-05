use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::sync::Arc;

use crate::config::MassiveConfig;
use crate::errors::ProviderError;
use crate::flatfiles::FlatFileIngestor;
use crate::rest::MassiveRestClient;
use crate::simulated::{spawn_binance_provider, spawn_simulated_provider};
use crate::types::{Bar, IndexPrice, MarketSnapshot, QuoteEvent, SpotPriceSample, TradeEvent};
use crate::ws::{MassiveWsClient, StreamEvent};
use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use shared::{now_ns, InProcBus, MarketEvent};
use std::env;
use tokio::sync::{broadcast, mpsc, RwLock};
use tokio::task::JoinHandle;
use tracing::warn;

pub type MarketdataHandle = Arc<dyn MarketDataProvider>;

#[derive(Clone)]
pub enum MarketdataMode {
    Simulated { start_price: i64 },
    Binance,
    Massive(MassiveConfig),
}

#[derive(Clone)]
pub struct MarketdataConfig {
    pub symbols: Vec<String>,
    pub mode: MarketdataMode,
}

impl MarketdataConfig {
    pub fn single(symbol: String, mode: MarketdataMode) -> Self {
        Self {
            symbols: vec![symbol],
            mode,
        }
    }
}

#[async_trait]
pub trait MarketDataProvider: Send + Sync {
    fn subscribe_events(&self) -> broadcast::Receiver<MarketEvent>;
    fn subscribe_index(&self) -> broadcast::Receiver<IndexPrice>;
    async fn get_latest_price(&self, symbol: &str) -> Result<SpotPriceSample, ProviderError>;
    async fn get_snapshot(&self, symbol: &str) -> Result<MarketSnapshot, ProviderError>;
    async fn get_intraday_bars(
        &self,
        symbol: &str,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        resolution: &str,
    ) -> Result<Vec<Bar>, ProviderError>;
    async fn backfill_from_flatfiles(
        &self,
        date_range: RangeInclusive<NaiveDate>,
        symbols: &[String],
    ) -> Result<(), ProviderError>;
    fn name(&self) -> &'static str;
}

pub async fn spawn_marketdata(
    cfg: MarketdataConfig,
) -> Result<(MarketdataHandle, JoinHandle<()>), ProviderError> {
    match cfg.mode {
        MarketdataMode::Simulated { start_price } => Ok(spawn_simulated_provider(
            cfg.symbols.first().cloned().unwrap_or_else(|| "SIM".into()),
            start_price,
        )),
        MarketdataMode::Binance => Ok(spawn_binance_provider(
            cfg.symbols
                .first()
                .cloned()
                .unwrap_or_else(|| "BTCUSDT".into()),
        )),
        MarketdataMode::Massive(config) => MassiveProvider::start(config, cfg.symbols).await,
    }
}

#[derive(Clone)]
pub struct MassiveProvider {
    rest: MassiveRestClient,
    ws: MassiveWsClient,
    flatfiles: FlatFileIngestor,
    bus: Arc<InProcBus<MarketEvent>>,
    index_bus: Arc<InProcBus<IndexPrice>>,
    state: Arc<RwLock<HashMap<String, SymbolState>>>,
    twap_ns: u64,
    stale_ns: u64,
}

#[derive(Default, Clone)]
struct SymbolState {
    best_bid: Option<(i64, u64)>,
    best_ask: Option<(i64, u64)>,
    last_trade: Option<TradeEvent>,
    twap: Vec<(i64, u64)>,
}

impl MassiveProvider {
    pub async fn start(
        cfg: MassiveConfig,
        symbols: Vec<String>,
    ) -> Result<(MarketdataHandle, JoinHandle<()>), ProviderError> {
        let rest = MassiveRestClient::new(&cfg)?;
        let ws = MassiveWsClient::new(&cfg).map_err(ProviderError::Ws)?;
        let flatfiles = FlatFileIngestor::new(&cfg).await?;
        let twap_ns = env::var("MD_TWAP_NS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60_000_000_000);
        let stale_ns = env::var("MD_STALE_NS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5_000_000_000);
        let provider = Arc::new(Self {
            rest,
            ws,
            flatfiles,
            bus: Arc::new(InProcBus::new(4096)),
            index_bus: Arc::new(InProcBus::new(256)),
            state: Arc::new(RwLock::new(HashMap::new())),
            twap_ns,
            stale_ns,
        });

        let task = provider.clone().spawn_ws(symbols);
        Ok((provider, task))
    }

    fn spawn_ws(self: Arc<Self>, symbols: Vec<String>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let (tx, mut rx) = mpsc::channel(2048);
            let ws_client = self.ws.clone();
            let channels: Vec<String> = symbols
                .iter()
                .flat_map(|s| vec![format!("AM.{s}"), format!("T.{s}")])
                .collect();
            let ws_task = tokio::spawn(async move {
                if let Err(e) = ws_client.subscribe(&channels).await {
                    warn!("failed to seed Massive WS subscriptions: {e}");
                }
                let _ = ws_client.run(tx).await;
            });

            while let Some(evt) = rx.recv().await {
                self.handle_stream_event(evt).await;
            }
            let _ = ws_task.await;
        })
    }

    async fn handle_stream_event(&self, evt: StreamEvent) {
        match evt {
            StreamEvent::Trade(trade) => {
                let market_event: MarketEvent = trade.clone().into();
                let _ = self.bus.publish(market_event);
                self.update_state_trade(trade).await;
            }
            StreamEvent::Quote(quote) => {
                let market_event: MarketEvent = quote.clone().into();
                let _ = self.bus.publish(market_event);
                self.update_state_quote(quote).await;
            }
            StreamEvent::AggBar(bar) => {
                let synthetic_trade = TradeEvent {
                    symbol: bar.symbol.clone(),
                    price: bar.close,
                    qty: bar.volume as i64,
                    ts_ns: bar.end_ts,
                    side: None,
                };
                // Use agg bar to refresh mark/index even if no live trades.
                self.update_state_trade(synthetic_trade).await;
            }
            StreamEvent::Index(ix) => {
                let market_event: MarketEvent = ix.clone().into();
                let _ = self.bus.publish(market_event.clone());
                let _ = self.index_bus.publish(ix);
            }
        }
    }

    async fn update_state_trade(&self, trade: TradeEvent) {
        let mut guard = self.state.write().await;
        let state = guard.entry(trade.symbol.clone()).or_default();
        state.last_trade = Some(trade.clone());
        state.twap.push((trade.price, trade.ts_ns));
        // prune trades outside TWAP window
        let window = self.twap_ns;
        state
            .twap
            .retain(|(_, ts)| trade.ts_ns.saturating_sub(*ts) <= window);
        drop(guard);
        self.publish_index(&trade.symbol).await;
    }

    async fn update_state_quote(&self, quote: QuoteEvent) {
        let mut guard = self.state.write().await;
        let state = guard.entry(quote.symbol.clone()).or_default();
        state.best_bid = Some((quote.bid_px, quote.ts_ns));
        state.best_ask = Some((quote.ask_px, quote.ts_ns));
        drop(guard);
        self.publish_index(&quote.symbol).await;
    }

    async fn publish_index(&self, symbol: &str) {
        if let Some(ix) = self.compute_index(symbol).await {
            let _ = self.index_bus.publish(ix.clone());
            let ev: MarketEvent = ix.into();
            let _ = self.bus.publish(ev);
        }
    }

    async fn compute_index(&self, symbol: &str) -> Option<IndexPrice> {
        let guard = self.state.read().await;
        let state = guard.get(symbol)?;
        let ts = state
            .best_bid
            .map(|(_, ts)| ts)
            .into_iter()
            .chain(state.best_ask.map(|(_, ts)| ts))
            .chain(state.last_trade.as_ref().map(|t| t.ts_ns))
            .max()
            .unwrap_or_else(now_ns);
        let now = now_ns();
        if now.saturating_sub(ts) > self.stale_ns {
            return None;
        }

        let mut mid_px: Option<i64> = None;
        if let (Some((bid, _)), Some((ask, _))) = (state.best_bid, state.best_ask) {
            mid_px = Some((bid + ask) / 2);
        }
        let base_px = mid_px.or_else(|| state.last_trade.as_ref().map(|t| t.price))?;
        let mark_px = if !state.twap.is_empty() {
            let sum: i128 = state.twap.iter().map(|(p, _)| *p as i128).sum();
            (sum / state.twap.len() as i128) as i64
        } else {
            base_px
        };
        Some(IndexPrice {
            symbol: symbol.to_string(),
            index_px: base_px,
            mark_px,
            ts_ns: ts,
        })
    }
}

#[async_trait]
impl MarketDataProvider for MassiveProvider {
    fn subscribe_events(&self) -> broadcast::Receiver<MarketEvent> {
        self.bus.subscribe()
    }

    fn subscribe_index(&self) -> broadcast::Receiver<IndexPrice> {
        self.index_bus.subscribe()
    }

    async fn get_latest_price(&self, symbol: &str) -> Result<SpotPriceSample, ProviderError> {
        let quote = self.rest.last_quote(symbol).await?;
        Ok(SpotPriceSample {
            exchange: "massive".into(),
            bid: quote.bid_px,
            ask: quote.ask_px,
            ts_ns: quote.ts_ns,
        })
    }

    async fn get_snapshot(&self, symbol: &str) -> Result<MarketSnapshot, ProviderError> {
        Ok(self.rest.snapshot(symbol).await?)
    }

    async fn get_intraday_bars(
        &self,
        symbol: &str,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        resolution: &str,
    ) -> Result<Vec<Bar>, ProviderError> {
        let from_str = from.format("%Y-%m-%d").to_string();
        let to_str = to.format("%Y-%m-%d").to_string();
        self.rest
            .historical_aggs(symbol, 1, resolution, &from_str, &to_str)
            .await
            .map_err(ProviderError::Rest)
    }

    async fn backfill_from_flatfiles(
        &self,
        date_range: RangeInclusive<NaiveDate>,
        symbols: &[String],
    ) -> Result<(), ProviderError> {
        self.flatfiles
            .backfill_range(date_range, symbols, |_trade| Ok(()))
            .await?;
        Ok(())
    }

    fn name(&self) -> &'static str {
        "massive"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulated::spawn_simulated_provider;
    use futures::SinkExt;
    use shared::Side;
    use tokio::net::TcpListener;
    use tokio::time::{sleep, timeout, Duration};
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;

    async fn start_mock_ws_server(batches: Vec<Vec<String>>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for batch in batches {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                for msg in batch {
                    ws.send(Message::Text(msg)).await.unwrap();
                    sleep(Duration::from_millis(20)).await;
                }
                let _ = ws.close(None).await;
            }
        });
        format!("ws://{}", addr)
    }

    fn dummy_cfg(ws: &str) -> MassiveConfig {
        MassiveConfig {
            api_key: "test".into(),
            rest_base_url: "http://localhost:9".into(),
            ws_base_url: ws.into(),
            s3_access_key_id: "ak".into(),
            s3_secret_access_key: "sk".into(),
            s3_endpoint: "http://localhost:9".into(),
            s3_bucket: "bucket".into(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn massive_provider_handles_reconnect_and_emits_index() {
        let ts1 = now_ns();
        let ts2 = ts1 + 1_000_000;
        let status_msg = r#"[{"ev":"status","status":"connected","message":"Connected"},{"ev":"status","status":"auth_success","message":"ok"}]"#.to_string();
        let quote_msg = format!(
            r#"[{{"ev":"XS","sym":"BTCUSD","bp":100.0,"bs":2,"ap":101.0,"as":3,"t":{ts}}}]"#,
            ts = ts1
        );
        let trade_msg = format!(
            r#"[{{"ev":"T","sym":"BTCUSD","p":102.0,"s":1,"t":{ts}}}]"#,
            ts = ts2
        );
        let ws_url = start_mock_ws_server(vec![vec![status_msg, quote_msg], vec![trade_msg]]).await;

        let (handle, task) = MassiveProvider::start(dummy_cfg(&ws_url), vec!["BTCUSD".into()])
            .await
            .unwrap();

        let mut idx_rx = handle.subscribe_index();
        let mut ev_rx = handle.subscribe_events();

        let ix = timeout(Duration::from_secs(3), idx_rx.recv())
            .await
            .expect("index published")
            .expect("index ok");
        assert_eq!(ix.symbol, "BTCUSD");
        assert!(ix.index_px > 0);
        assert!(ix.mark_px > 0);

        // After reconnect, trade should still propagate.
        let trade_event = timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(ev) = ev_rx.recv().await {
                    if let MarketEvent::Trade(t) = ev {
                        break t;
                    }
                }
            }
        })
        .await
        .expect("trade event after reconnect");
        assert_eq!(trade_event.symbol, "BTCUSD");
        assert_eq!(trade_event.side, Side::Bid);

        task.abort();
    }

    #[tokio::test]
    async fn simulated_provider_reports_stale_before_first_tick() {
        let (handle, task) = spawn_simulated_provider("SIM".into(), 100);
        let res = handle.get_latest_price("SIM").await;
        assert!(res.is_err(), "expected stale price error");
        task.abort();
    }
}
