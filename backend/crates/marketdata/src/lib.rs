//! Massive market data provider wiring REST, WebSocket, and S3 flat files.
//! This module exposes a unified provider used by risk, funding, and UI stacks.

mod config;
mod errors;
mod flatfiles;
mod provider;
mod rest;
mod simulated;
mod types;
mod ws;

pub use config::MassiveConfig;
pub use errors::{FlatFileError, ProviderError, RestError, WsError};
pub use flatfiles::{FlatFileClient, FlatFileIngestor};
pub use provider::{
    spawn_marketdata, MarketDataProvider, MarketdataConfig, MarketdataHandle, MarketdataMode,
    MassiveProvider,
};
pub use rest::{
    DailyOpenCloseParams, DailyOpenCloseResponse, GroupedAggsParams, HistoricalAggsParams,
    MassiveRestClient, ReferenceTicker, ReferenceTickerDetails, ReferenceTickerDetailsRequest,
    ReferenceTickerDetailsResponse, ReferenceTickerType, ReferenceTickerTypesRequest,
    ReferenceTickerTypesResponse, ReferenceTickersRequest, ReferenceTickersResponse,
    RelatedTicker, RelatedTickersResponse,
};
pub use types::{
    Bar, BarRecord, FlatFileObject, IndexPrice, MarketSnapshot, QuoteEvent, SpotPriceSample,
    TradeEvent, TradeRecord, PRICE_SCALE,
};
pub use ws::{MassiveWsClient, StreamEvent};
