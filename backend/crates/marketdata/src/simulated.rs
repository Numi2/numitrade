use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::errors::ProviderError;
use crate::provider::{MarketDataProvider, MarketdataHandle};
use crate::types::{Bar, IndexPrice, MarketSnapshot, QuoteEvent, SpotPriceSample};
use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use shared::{now_ns, InProcBus, MarketEvent, Quote, Side, Trade};
use tokio::sync::{broadcast, RwLock};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;

#[derive(Clone)]
pub struct SimulatedProvider {
    bus: Arc<InProcBus<MarketEvent>>,
    index_bus: Arc<InProcBus<IndexPrice>>,
    latest: Arc<RwLock<Option<SpotPriceSample>>>,
}

#[derive(Clone)]
pub struct BinanceProvider {
    bus: Arc<InProcBus<MarketEvent>>,
    index_bus: Arc<InProcBus<IndexPrice>>,
    latest: Arc<RwLock<HashMap<String, SpotPriceSample>>>,
}

pub fn spawn_simulated_provider(
    symbol: String,
    start_price: i64,
) -> (MarketdataHandle, JoinHandle<()>) {
    let bus = Arc::new(InProcBus::new(1024));
    let index_bus = Arc::new(InProcBus::new(64));
    let latest = Arc::new(RwLock::new(None));
    let provider = Arc::new(SimulatedProvider {
        bus: bus.clone(),
        index_bus: index_bus.clone(),
        latest: latest.clone(),
    });
    let task_symbol = symbol.clone();
    let task = tokio::spawn(async move {
        let mut px = start_price.max(1);
        let mut step: i64 = 2;
        let mut side = Side::Bid;
        loop {
            let ts = now_ns();
            let quote = MarketEvent::Quote(Quote {
                symbol: task_symbol.clone(),
                bid_px: px,
                bid_sz: 5,
                ask_px: px + 1,
                ask_sz: 5,
                ts_ns: ts,
            });
            let _ = bus.publish(quote.clone());
            let trade = MarketEvent::Trade(Trade {
                symbol: task_symbol.clone(),
                side: side.clone(),
                price: px,
                qty: 1,
                ts_ns: ts,
            });
            let _ = bus.publish(trade);

            let mut guard = latest.write().await;
            *guard = Some(SpotPriceSample {
                exchange: "simulator".into(),
                bid: px,
                ask: px + 1,
                ts_ns: ts,
            });
            drop(guard);
            let _ = index_bus.publish(IndexPrice {
                symbol: task_symbol.clone(),
                index_px: px,
                mark_px: px,
                ts_ns: ts,
            });

            if px > start_price + 50 || px < start_price - 50 {
                step = -step;
                side = match side {
                    Side::Bid => Side::Ask,
                    Side::Ask => Side::Bid,
                };
            }
            px = (px + step).max(1);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    (provider, task)
}

#[derive(serde::Deserialize)]
struct BinanceBookTicker {
    #[serde(rename = "b")]
    bid: String,
    #[serde(rename = "a")]
    ask: String,
}

pub fn spawn_binance_provider(symbol: String) -> (MarketdataHandle, JoinHandle<()>) {
    let bus = Arc::new(InProcBus::new(1024));
    let index_bus = Arc::new(InProcBus::new(64));
    let latest = Arc::new(RwLock::new(HashMap::new()));
    let provider = Arc::new(BinanceProvider {
        bus: bus.clone(),
        index_bus: index_bus.clone(),
        latest: latest.clone(),
    });
    let symbol_lower = symbol.to_lowercase();
    let task_symbol = symbol_lower.clone();
    let task = tokio::spawn(async move {
        let mut backoff_ms = 1_000u64;
        loop {
            let url = format!(
                "wss://stream.binance.com:9443/ws/{}@bookTicker",
                symbol_lower
            );
            match connect_async(&url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 1_000;
                    while let Some(msg) = ws.next().await {
                        match msg {
                            Ok(tokio_tungstenite::tungstenite::Message::Text(txt)) => {
                                if let Ok(parsed) = serde_json::from_str::<BinanceBookTicker>(&txt)
                                {
                                    let bid =
                                        (parsed.bid.parse::<f64>().unwrap_or(0.0) * 1e8) as i64;
                                    let ask =
                                        (parsed.ask.parse::<f64>().unwrap_or(0.0) * 1e8) as i64;
                                    let ts = now_ns();
                                    let _ = bus.publish(MarketEvent::Quote(Quote {
                                        symbol: task_symbol.clone(),
                                        bid_px: bid,
                                        bid_sz: 1,
                                        ask_px: ask,
                                        ask_sz: 1,
                                        ts_ns: ts,
                                    }));
                                    {
                                        let mut guard = latest.write().await;
                                        guard.insert(
                                            task_symbol.clone(),
                                            SpotPriceSample {
                                                exchange: "binance".into(),
                                                bid,
                                                ask,
                                                ts_ns: ts,
                                            },
                                        );
                                    }
                                    let mid = (bid + ask) / 2;
                                    let _ = index_bus.publish(IndexPrice {
                                        symbol: task_symbol.clone(),
                                        index_px: mid,
                                        mark_px: mid,
                                        ts_ns: ts,
                                    });
                                }
                            }
                            Ok(tokio_tungstenite::tungstenite::Message::Ping(p)) => {
                                let _ = ws
                                    .send(tokio_tungstenite::tungstenite::Message::Pong(p))
                                    .await;
                            }
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                }
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(30_000);
                }
            }
        }
    });
    (provider, task)
}

#[async_trait]
impl MarketDataProvider for SimulatedProvider {
    fn subscribe_events(&self) -> broadcast::Receiver<MarketEvent> {
        self.bus.subscribe()
    }

    fn subscribe_index(&self) -> broadcast::Receiver<IndexPrice> {
        self.index_bus.subscribe()
    }

    async fn get_latest_price(&self, _symbol: &str) -> Result<SpotPriceSample, ProviderError> {
        self.latest
            .read()
            .await
            .clone()
            .ok_or_else(|| ProviderError::Other("no simulated price yet".into()))
    }

    async fn get_snapshot(&self, symbol: &str) -> Result<MarketSnapshot, ProviderError> {
        let price = self.get_latest_price(symbol).await?;
        Ok(MarketSnapshot {
            symbol: symbol.to_string(),
            last_trade: None,
            quote: Some(QuoteEvent {
                symbol: symbol.to_string(),
                bid_px: price.bid,
                bid_sz: 1,
                ask_px: price.ask,
                ask_sz: 1,
                ts_ns: price.ts_ns,
            }),
            ts_ns: price.ts_ns,
        })
    }

    async fn get_intraday_bars(
        &self,
        _symbol: &str,
        _from: chrono::DateTime<chrono::Utc>,
        _to: chrono::DateTime<chrono::Utc>,
        _resolution: &str,
    ) -> Result<Vec<Bar>, ProviderError> {
        Err(ProviderError::Other(
            "intraday bars not available in simulated mode".into(),
        ))
    }

    async fn backfill_from_flatfiles(
        &self,
        _date_range: std::ops::RangeInclusive<chrono::NaiveDate>,
        _symbols: &[String],
    ) -> Result<(), ProviderError> {
        Err(ProviderError::Other(
            "flatfiles not available in simulated mode".into(),
        ))
    }

    fn name(&self) -> &'static str {
        "simulated"
    }
}

#[async_trait]
impl MarketDataProvider for BinanceProvider {
    fn subscribe_events(&self) -> broadcast::Receiver<MarketEvent> {
        self.bus.subscribe()
    }

    fn subscribe_index(&self) -> broadcast::Receiver<IndexPrice> {
        self.index_bus.subscribe()
    }

    async fn get_latest_price(&self, symbol: &str) -> Result<SpotPriceSample, ProviderError> {
        self.latest
            .read()
            .await
            .get(symbol)
            .cloned()
            .ok_or_else(|| ProviderError::Other("no binance price yet".into()))
    }

    async fn get_snapshot(&self, symbol: &str) -> Result<MarketSnapshot, ProviderError> {
        let price = self.get_latest_price(symbol).await?;
        Ok(MarketSnapshot {
            symbol: symbol.to_string(),
            last_trade: None,
            quote: Some(QuoteEvent {
                symbol: symbol.to_string(),
                bid_px: price.bid,
                bid_sz: 1,
                ask_px: price.ask,
                ask_sz: 1,
                ts_ns: price.ts_ns,
            }),
            ts_ns: price.ts_ns,
        })
    }

    async fn get_intraday_bars(
        &self,
        _symbol: &str,
        _from: chrono::DateTime<chrono::Utc>,
        _to: chrono::DateTime<chrono::Utc>,
        _resolution: &str,
    ) -> Result<Vec<Bar>, ProviderError> {
        Err(ProviderError::Other(
            "intraday bars not available in binance mode".into(),
        ))
    }

    async fn backfill_from_flatfiles(
        &self,
        _date_range: std::ops::RangeInclusive<chrono::NaiveDate>,
        _symbols: &[String],
    ) -> Result<(), ProviderError> {
        Err(ProviderError::Other(
            "flatfiles not available in binance mode".into(),
        ))
    }

    fn name(&self) -> &'static str {
        "binance"
    }
}
