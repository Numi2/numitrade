use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use shared::{IndexValue, MarketEvent, Quote, Side, Trade};

/// Integer price scale used across Massive integrations (1e8).
pub const PRICE_SCALE: f64 = 1e8;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpotPriceSample {
    pub exchange: String,
    pub bid: i64,
    pub ask: i64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexPrice {
    pub symbol: String,
    pub index_px: i64,
    pub mark_px: i64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Bar {
    pub symbol: String,
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: u64,
    pub start_ts: u64,
    pub end_ts: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketSnapshot {
    pub symbol: String,
    pub last_trade: Option<TradeEvent>,
    pub quote: Option<QuoteEvent>,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeEvent {
    pub symbol: String,
    pub price: i64,
    pub qty: i64,
    pub ts_ns: u64,
    pub side: Option<Side>,
}

impl From<TradeEvent> for Trade {
    fn from(value: TradeEvent) -> Self {
        Trade {
            symbol: value.symbol,
            side: value.side.unwrap_or(Side::Bid),
            price: value.price,
            qty: value.qty,
            ts_ns: value.ts_ns,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuoteEvent {
    pub symbol: String,
    pub bid_px: i64,
    pub bid_sz: i64,
    pub ask_px: i64,
    pub ask_sz: i64,
    pub ts_ns: u64,
}

impl From<QuoteEvent> for Quote {
    fn from(value: QuoteEvent) -> Self {
        Quote {
            symbol: value.symbol,
            bid_px: value.bid_px,
            bid_sz: value.bid_sz,
            ask_px: value.ask_px,
            ask_sz: value.ask_sz,
            ts_ns: value.ts_ns,
        }
    }
}

impl From<QuoteEvent> for MarketEvent {
    fn from(value: QuoteEvent) -> Self {
        MarketEvent::Quote(value.into())
    }
}

impl From<TradeEvent> for MarketEvent {
    fn from(value: TradeEvent) -> Self {
        MarketEvent::Trade(value.into())
    }
}

impl From<IndexPrice> for MarketEvent {
    fn from(value: IndexPrice) -> Self {
        MarketEvent::Index(IndexValue {
            symbol: value.symbol,
            index_px: value.index_px,
            mark_px: value.mark_px,
            ts_ns: value.ts_ns,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlatFileObject {
    pub key: String,
    pub size: i64,
    pub last_modified: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeRecord {
    pub symbol: String,
    pub price: i64,
    pub size: i64,
    pub ts_ns: u64,
    pub exchange: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuoteRecord {
    pub symbol: String,
    pub bid_px: i64,
    pub bid_sz: i64,
    pub ask_px: i64,
    pub ask_sz: i64,
    pub ts_ns: u64,
    pub exchange: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BarRecord {
    pub symbol: String,
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: u64,
    pub start_ts: u64,
    pub end_ts: u64,
    pub exchange: Option<String>,
}
