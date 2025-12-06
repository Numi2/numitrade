use std::time::Duration;

use crate::config::MassiveConfig;
use crate::errors::RestError;
use crate::types::{Bar, MarketSnapshot, QuoteEvent, TradeEvent, PRICE_SCALE};
use reqwest::{Client, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde::Serialize;
use tracing::debug;

const MAX_RETRIES: usize = 4;

#[derive(Clone)]
pub struct MassiveRestClient {
    http: Client,
    api_key: String,
    base_url: Url,
}

impl MassiveRestClient {
    pub fn new(cfg: &MassiveConfig) -> Result<Self, RestError> {
        let http = Client::builder()
            .gzip(true)
            .build()
            .map_err(RestError::Transport)?;
        let base_url = Url::parse(&cfg.rest_base_url).map_err(|e| RestError::HttpStatus {
            status: StatusCode::BAD_REQUEST,
            message: format!("invalid base url: {e}"),
        })?;
        Ok(Self {
            http,
            api_key: cfg.api_key.clone(),
            base_url,
        })
    }

    fn price_to_i64(price: f64) -> i64 {
        (price * PRICE_SCALE).round() as i64
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, RestError> {
        let mut backoff = Duration::from_millis(200);
        let mut attempts = 0;
        loop {
            let mut url = self.base_url.clone();
            url = url.join(path).map_err(|e| RestError::HttpStatus {
                status: StatusCode::BAD_REQUEST,
                message: format!("invalid path {path}: {e}"),
            })?;
            let resp = self
                .http
                .get(url)
                .query(query)
                .header("Authorization", format!("Bearer {}", self.api_key))
                .send()
                .await;
            match resp {
                Ok(r) => {
                    let status = r.status();
                    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                        if attempts < MAX_RETRIES {
                            let retry_after = r
                                .headers()
                                .get("retry-after")
                                .and_then(|v| v.to_str().ok())
                                .and_then(|s| s.parse::<u64>().ok())
                                .map(Duration::from_secs);
                            debug!(
                                status = status.as_u16(),
                                "Massive REST retrying after {backoff:?}"
                            );
                            tokio::time::sleep(retry_after.unwrap_or(backoff)).await;
                            backoff = (backoff * 2).min(Duration::from_secs(5));
                            attempts += 1;
                            continue;
                        } else {
                            return Err(RestError::RateLimited { retry_after: None });
                        }
                    }
                    if !status.is_success() {
                        let body = r.text().await.unwrap_or_default();
                        return Err(RestError::HttpStatus {
                            status,
                            message: body,
                        });
                    }
                    let body = r.text().await.map_err(RestError::Transport)?;
                    let parsed = serde_json::from_str(&body)?;
                    return Ok(parsed);
                }
                Err(e) => {
                    if e.is_timeout() && attempts < MAX_RETRIES {
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(5));
                        attempts += 1;
                        continue;
                    }
                    return Err(RestError::Transport(e));
                }
            }
        }
    }

    pub async fn last_trade(&self, ticker: &str) -> Result<TradeEvent, RestError> {
        let path = format!("/v2/last/trade/{ticker}");
        let resp: LastTradeResponse = self.get_json(&path, &[]).await?;
        Ok(map_last_trade(resp))
    }

    pub async fn last_quote(&self, ticker: &str) -> Result<QuoteEvent, RestError> {
        let path = format!("/v2/last/nbbo/{ticker}");
        let resp: LastQuoteResponse = self.get_json(&path, &[]).await?;
        Ok(map_last_quote(resp))
    }

    pub async fn snapshot(&self, ticker: &str) -> Result<MarketSnapshot, RestError> {
        let path = format!("/v2/snapshot/locale/us/markets/stocks/tickers/{ticker}");
        let resp: SnapshotResponse = self.get_json(&path, &[]).await?;
        Ok(map_snapshot(resp))
    }

    pub async fn grouped_aggs(&self, date: &str) -> Result<Vec<Bar>, RestError> {
        self.grouped_aggs_with(date, GroupedAggsParams::default()).await
    }

    /// Daily grouped aggregates with optional query params (adjusted, include_otc).
    pub async fn grouped_aggs_with(
        &self,
        date: &str,
        params: GroupedAggsParams,
    ) -> Result<Vec<Bar>, RestError> {
        let path = format!("/v2/aggs/grouped/locale/us/market/stocks/{date}");
        let query = params.into_params();
        let resp: AggResponse = self.get_json(&path, &query).await?;
        Ok(map_agg(resp))
    }

    pub async fn historical_aggs(
        &self,
        ticker: &str,
        multiplier: u32,
        timespan: &str,
        from: &str,
        to: &str,
    ) -> Result<Vec<Bar>, RestError> {
        self.historical_aggs_with(
            ticker,
            multiplier,
            timespan,
            from,
            to,
            HistoricalAggsParams::default(),
        )
        .await
    }

    /// Historical aggregates with optional query params (adjusted, sort, limit).
    pub async fn historical_aggs_with(
        &self,
        ticker: &str,
        multiplier: u32,
        timespan: &str,
        from: &str,
        to: &str,
        params: HistoricalAggsParams,
    ) -> Result<Vec<Bar>, RestError> {
        let path = format!("/v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{from}/{to}");
        let query = params.into_params();
        let resp: AggResponse = self.get_json(&path, &query).await?;
        Ok(map_agg(resp))
    }

    /// Reference tickers directory (stocks/indices/forex/crypto/otc).
    pub async fn reference_tickers(
        &self,
        query: ReferenceTickersRequest,
    ) -> Result<ReferenceTickersResponse, RestError> {
        let params = query.into_params();
        let resp: ReferenceTickersResponse = self.get_json("/v3/reference/tickers", &params).await?;
        Ok(resp)
    }

    /// Detailed reference data for a single ticker.
    pub async fn reference_ticker_details(
        &self,
        ticker: &str,
        query: ReferenceTickerDetailsRequest,
    ) -> Result<ReferenceTickerDetailsResponse, RestError> {
        let params = query.into_params();
        let path = format!("/v3/reference/tickers/{ticker}");
        let resp: ReferenceTickerDetailsResponse = self.get_json(&path, &params).await?;
        Ok(resp)
    }

    /// Supported ticker types (classification metadata).
    pub async fn reference_ticker_types(
        &self,
        query: ReferenceTickerTypesRequest,
    ) -> Result<ReferenceTickerTypesResponse, RestError> {
        let params = query.into_params();
        let resp: ReferenceTickerTypesResponse =
            self.get_json("/v3/reference/tickers/types", &params).await?;
        Ok(resp)
    }

    /// Related tickers derived from news coverage and returns similarity.
    pub async fn related_tickers(
        &self,
        ticker: &str,
    ) -> Result<RelatedTickersResponse, RestError> {
        let path = format!("/v1/related-companies/{ticker}");
        let resp: RelatedTickersResponse = self.get_json(&path, &[]).await?;
        Ok(resp)
    }

    /// Daily open/close with optional adjustment.
    pub async fn daily_open_close(
        &self,
        ticker: &str,
        date: &str,
        params: DailyOpenCloseParams,
    ) -> Result<DailyOpenCloseResponse, RestError> {
        let path = format!("/v1/open-close/{ticker}/{date}");
        let query = params.into_params();
        let resp: DailyOpenCloseResponse = self.get_json(&path, &query).await?;
        Ok(resp)
    }
}

#[derive(Debug, Deserialize)]
struct LastTradeResponse {
    #[serde(default)]
    results: Option<LastTradeResult>,
}

#[derive(Debug, Deserialize)]
struct LastTradeResult {
    #[serde(rename = "T")]
    ticker: String,
    #[serde(rename = "p")]
    price: f64,
    #[serde(rename = "s")]
    size: i64,
    #[serde(rename = "t")]
    ts: u64,
}

#[derive(Debug, Deserialize)]
struct LastQuoteResponse {
    #[serde(default)]
    results: Option<LastQuoteResult>,
}

#[derive(Debug, Deserialize)]
struct LastQuoteResult {
    #[serde(rename = "T")]
    ticker: String,
    #[serde(rename = "p")]
    bid_px: f64,
    #[serde(rename = "s")]
    bid_sz: i64,
    #[serde(rename = "P")]
    ask_px: f64,
    #[serde(rename = "S")]
    ask_sz: i64,
    #[serde(rename = "t")]
    ts: u64,
}

#[derive(Debug, Deserialize)]
struct SnapshotResponse {
    ticker: String,
    #[serde(default)]
    last_quote: Option<LastQuoteResult>,
    #[serde(default)]
    last_trade: Option<LastTradeResult>,
    #[serde(default)]
    updated: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct AggResponse {
    pub adjusted: Option<bool>,
    #[serde(rename = "queryCount")]
    pub query_count: Option<u64>,
    #[serde(rename = "resultsCount")]
    pub results_count: Option<u64>,
    pub next_url: Option<String>,
    pub request_id: Option<String>,
    pub ticker: Option<String>,
    #[serde(default)]
    results: Vec<AggBar>,
}

#[derive(Debug, Deserialize)]
struct AggBar {
    #[serde(rename = "T")]
    ticker: Option<String>,
    #[serde(rename = "o")]
    open: f64,
    #[serde(rename = "h")]
    high: f64,
    #[serde(rename = "l")]
    low: f64,
    #[serde(rename = "c")]
    close: f64,
    #[serde(rename = "v")]
    volume: f64,
    #[serde(rename = "t")]
    start_ts: u64,
    #[serde(rename = "y")]
    end_ts: Option<u64>,
}

fn map_last_trade(resp: LastTradeResponse) -> TradeEvent {
    let result = resp.results.unwrap_or(LastTradeResult {
        ticker: "UNKNOWN".into(),
        price: 0.0,
        size: 0,
        ts: 0,
    });
    TradeEvent {
        symbol: result.ticker,
        price: MassiveRestClient::price_to_i64(result.price),
        qty: result.size,
        ts_ns: result.ts * 1_000_000,
        side: None,
    }
}

fn map_last_quote(resp: LastQuoteResponse) -> QuoteEvent {
    let result = resp.results.unwrap_or(LastQuoteResult {
        ticker: "UNKNOWN".into(),
        bid_px: 0.0,
        bid_sz: 0,
        ask_px: 0.0,
        ask_sz: 0,
        ts: 0,
    });
    QuoteEvent {
        symbol: result.ticker,
        bid_px: MassiveRestClient::price_to_i64(result.bid_px),
        bid_sz: result.bid_sz,
        ask_px: MassiveRestClient::price_to_i64(result.ask_px),
        ask_sz: result.ask_sz,
        ts_ns: result.ts * 1_000_000,
    }
}

fn map_snapshot(resp: SnapshotResponse) -> MarketSnapshot {
    MarketSnapshot {
        symbol: resp.ticker,
        last_trade: resp.last_trade.map(map_last_trade_result),
        quote: resp.last_quote.map(map_last_quote_result),
        ts_ns: resp.updated.unwrap_or_default() * 1_000_000,
    }
}

fn map_last_trade_result(result: LastTradeResult) -> TradeEvent {
    TradeEvent {
        symbol: result.ticker,
        price: MassiveRestClient::price_to_i64(result.price),
        qty: result.size,
        ts_ns: result.ts * 1_000_000,
        side: None,
    }
}

fn map_last_quote_result(result: LastQuoteResult) -> QuoteEvent {
    QuoteEvent {
        symbol: result.ticker,
        bid_px: MassiveRestClient::price_to_i64(result.bid_px),
        bid_sz: result.bid_sz,
        ask_px: MassiveRestClient::price_to_i64(result.ask_px),
        ask_sz: result.ask_sz,
        ts_ns: result.ts * 1_000_000,
    }
}

fn map_agg(resp: AggResponse) -> Vec<Bar> {
    resp.results
        .into_iter()
        .map(|r| Bar {
            symbol: r.ticker.unwrap_or_else(|| "UNKNOWN".into()),
            open: MassiveRestClient::price_to_i64(r.open),
            high: MassiveRestClient::price_to_i64(r.high),
            low: MassiveRestClient::price_to_i64(r.low),
            close: MassiveRestClient::price_to_i64(r.close),
            volume: r.volume as u64,
            start_ts: r.start_ts * 1_000_000,
            end_ts: r.end_ts.unwrap_or(r.start_ts) * 1_000_000,
        })
        .collect()
}

/// Optional parameters for historical aggregates.
#[derive(Debug, Default, Clone, Serialize)]
pub struct HistoricalAggsParams {
    pub adjusted: Option<bool>,
    pub sort: Option<String>,
    pub limit: Option<u32>,
}

impl HistoricalAggsParams {
    fn into_params(self) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if let Some(v) = self.adjusted {
            params.push(("adjusted", v.to_string()));
        }
        if let Some(v) = self.sort {
            params.push(("sort", v));
        }
        if let Some(v) = self.limit {
            params.push(("limit", v.to_string()));
        }
        params
    }
}

/// Optional parameters for grouped daily aggregates.
#[derive(Debug, Default, Clone, Serialize)]
pub struct GroupedAggsParams {
    pub adjusted: Option<bool>,
    pub include_otc: Option<bool>,
}

impl GroupedAggsParams {
    fn into_params(self) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if let Some(v) = self.adjusted {
            params.push(("adjusted", v.to_string()));
        }
        if let Some(v) = self.include_otc {
            params.push(("include_otc", v.to_string()));
        }
        params
    }
}

/// Query parameters for `/v3/reference/tickers`.
#[derive(Debug, Default, Clone, Serialize)]
pub struct ReferenceTickersRequest {
    pub ticker: Option<String>,
    #[serde(rename = "type")]
    pub ticker_type: Option<String>,
    pub market: Option<String>,
    pub exchange: Option<String>,
    pub cusip: Option<String>,
    pub cik: Option<String>,
    pub date: Option<String>,
    pub search: Option<String>,
    pub active: Option<bool>,
    #[serde(rename = "ticker.gte")]
    pub ticker_gte: Option<String>,
    #[serde(rename = "ticker.gt")]
    pub ticker_gt: Option<String>,
    #[serde(rename = "ticker.lte")]
    pub ticker_lte: Option<String>,
    #[serde(rename = "ticker.lt")]
    pub ticker_lt: Option<String>,
    pub order: Option<String>,
    pub limit: Option<u32>,
    pub sort: Option<String>,
}

impl ReferenceTickersRequest {
    fn into_params(self) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if let Some(v) = self.ticker { params.push(("ticker", v)); }
        if let Some(v) = self.ticker_type { params.push(("type", v)); }
        if let Some(v) = self.market { params.push(("market", v)); }
        if let Some(v) = self.exchange { params.push(("exchange", v)); }
        if let Some(v) = self.cusip { params.push(("cusip", v)); }
        if let Some(v) = self.cik { params.push(("cik", v)); }
        if let Some(v) = self.date { params.push(("date", v)); }
        if let Some(v) = self.search { params.push(("search", v)); }
        if let Some(v) = self.active { params.push(("active", v.to_string())); }
        if let Some(v) = self.ticker_gte { params.push(("ticker.gte", v)); }
        if let Some(v) = self.ticker_gt { params.push(("ticker.gt", v)); }
        if let Some(v) = self.ticker_lte { params.push(("ticker.lte", v)); }
        if let Some(v) = self.ticker_lt { params.push(("ticker.lt", v)); }
        if let Some(v) = self.order { params.push(("order", v)); }
        if let Some(v) = self.limit { params.push(("limit", v.to_string())); }
        if let Some(v) = self.sort { params.push(("sort", v)); }
        params
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReferenceTickersResponse {
    pub count: Option<u64>,
    pub next_url: Option<String>,
    pub request_id: Option<String>,
    pub results: Option<Vec<ReferenceTicker>>,
    pub status: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReferenceTicker {
    pub active: Option<bool>,
    pub base_currency_name: Option<String>,
    pub base_currency_symbol: Option<String>,
    pub cik: Option<String>,
    pub composite_figi: Option<String>,
    pub currency_name: Option<String>,
    pub currency_symbol: Option<String>,
    pub delisted_utc: Option<String>,
    pub last_updated_utc: Option<String>,
    pub locale: Option<String>,
    pub market: Option<String>,
    pub name: Option<String>,
    pub primary_exchange: Option<String>,
    pub share_class_figi: Option<String>,
    pub ticker: Option<String>,
    #[serde(rename = "type")]
    pub ticker_type: Option<String>,
}

/// Query parameters for `/v3/reference/tickers/{ticker}`.
#[derive(Debug, Default, Clone, Serialize)]
pub struct ReferenceTickerDetailsRequest {
    pub date: Option<String>,
}

impl ReferenceTickerDetailsRequest {
    fn into_params(self) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if let Some(v) = self.date {
            params.push(("date", v));
        }
        params
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReferenceTickerDetailsResponse {
    pub count: Option<u64>,
    pub request_id: Option<String>,
    pub results: Option<ReferenceTickerDetails>,
    pub status: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReferenceTickerDetails {
    pub active: Option<bool>,
    pub address: Option<ReferenceAddress>,
    pub branding: Option<ReferenceBranding>,
    pub cik: Option<String>,
    pub composite_figi: Option<String>,
    pub currency_name: Option<String>,
    pub delisted_utc: Option<String>,
    pub description: Option<String>,
    pub homepage_url: Option<String>,
    pub list_date: Option<String>,
    pub locale: Option<String>,
    pub market: Option<String>,
    pub market_cap: Option<f64>,
    pub name: Option<String>,
    pub phone_number: Option<String>,
    pub primary_exchange: Option<String>,
    pub round_lot: Option<u64>,
    pub share_class_figi: Option<String>,
    pub share_class_shares_outstanding: Option<f64>,
    pub sic_code: Option<String>,
    pub sic_description: Option<String>,
    pub ticker: Option<String>,
    pub ticker_root: Option<String>,
    pub ticker_suffix: Option<String>,
    pub total_employees: Option<u64>,
    #[serde(rename = "type")]
    pub ticker_type: Option<String>,
    pub weighted_shares_outstanding: Option<f64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReferenceAddress {
    pub address1: Option<String>,
    pub city: Option<String>,
    pub postal_code: Option<String>,
    pub state: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReferenceBranding {
    pub icon_url: Option<String>,
    pub logo_url: Option<String>,
}

/// Query parameters for `/v3/reference/tickers/types`.
#[derive(Debug, Default, Clone, Serialize)]
pub struct ReferenceTickerTypesRequest {
    pub asset_class: Option<String>,
    pub locale: Option<String>,
}

impl ReferenceTickerTypesRequest {
    fn into_params(self) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if let Some(v) = self.asset_class {
            params.push(("asset_class", v));
        }
        if let Some(v) = self.locale {
            params.push(("locale", v));
        }
        params
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReferenceTickerTypesResponse {
    pub count: Option<u64>,
    pub request_id: Option<String>,
    pub results: Option<Vec<ReferenceTickerType>>,
    pub status: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ReferenceTickerType {
    pub asset_class: Option<String>,
    pub code: Option<String>,
    pub description: Option<String>,
    pub locale: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct RelatedTickersResponse {
    pub request_id: Option<String>,
    pub results: Option<Vec<RelatedTicker>>,
    pub status: Option<String>,
    #[serde(alias = "stock_symbol")]
    pub ticker: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct RelatedTicker {
    pub ticker: Option<String>,
}

/// Optional params for daily open/close.
#[derive(Debug, Default, Clone, Serialize)]
pub struct DailyOpenCloseParams {
    pub adjusted: Option<bool>,
}

impl DailyOpenCloseParams {
    fn into_params(self) -> Vec<(&'static str, String)> {
        let mut params = Vec::new();
        if let Some(v) = self.adjusted {
            params.push(("adjusted", v.to_string()));
        }
        params
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DailyOpenCloseResponse {
    #[serde(rename = "afterHours")]
    pub after_hours: Option<f64>,
    pub close: Option<f64>,
    pub from: Option<String>,
    pub high: Option<f64>,
    pub low: Option<f64>,
    pub open: Option<f64>,
    #[serde(rename = "otc")]
    pub is_otc: Option<bool>,
    #[serde(rename = "preMarket")]
    pub pre_market: Option<f64>,
    pub status: Option<String>,
    #[serde(rename = "symbol")]
    pub ticker: Option<String>,
    pub volume: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_last_trade() {
        let body = r#"{
            "results": {
                "T": "AAPL",
                "p": 188.1234,
                "s": 25,
                "t": 1699990000000,
                "side": "B"
            }
        }"#;
        let parsed: LastTradeResponse = serde_json::from_str(body).unwrap();
        let evt = map_last_trade(parsed);
        assert_eq!(evt.symbol, "AAPL");
        assert_eq!(evt.qty, 25);
    }

    #[test]
    fn parses_last_quote() {
        let body = r#"{
            "results": {
                "T": "ETHUSD",
                "p": 3500.12,
                "s": 10,
                "P": 3500.55,
                "S": 12,
                "t": 1699990001000
            }
        }"#;
        let parsed: LastQuoteResponse = serde_json::from_str(body).unwrap();
        let quote = map_last_quote(parsed);
        assert_eq!(quote.symbol, "ETHUSD");
        assert_eq!(quote.bid_sz, 10);
        assert_eq!(quote.ask_sz, 12);
    }

    #[test]
    fn parses_agg() {
        let body = r#"{
            "results": [{
                "T": "AAPL",
                "o": 100.0,
                "h": 110.0,
                "l": 90.0,
                "c": 105.0,
                "v": 1234,
                "t": 1700000000000
            }]
        }"#;
        let parsed: AggResponse = serde_json::from_str(body).unwrap();
        let bars = map_agg(parsed);
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].open, MassiveRestClient::price_to_i64(100.0));
    }

    #[test]
    fn parses_reference_tickers_response() {
        let body = r#"{
            "count": 1,
            "next_url": "https://api.massive.com/v3/reference/tickers?cursor=abc",
            "request_id": "req123",
            "results": [{
                "active": true,
                "cik": "0001090872",
                "composite_figi": "BBG000BWQYZ5",
                "currency_name": "usd",
                "last_updated_utc": "2021-04-25T00:00:00Z",
                "locale": "us",
                "market": "stocks",
                "name": "Agilent Technologies Inc.",
                "primary_exchange": "XNYS",
                "share_class_figi": "BBG001SCTQY4",
                "ticker": "A",
                "type": "CS"
            }],
            "status": "OK"
        }"#;
        let parsed: ReferenceTickersResponse = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.count, Some(1));
        let ticker = parsed.results.unwrap().first().cloned().unwrap();
        assert_eq!(ticker.ticker.as_deref(), Some("A"));
        assert_eq!(ticker.ticker_type.as_deref(), Some("CS"));
    }

    #[test]
    fn parses_reference_ticker_details_response() {
        let body = r#"{
            "request_id": "31d59dda-80e5-4721-8496-d0d32a654afe",
            "results": {
                "active": true,
                "address": {
                    "address1": "One Apple Park Way",
                    "city": "Cupertino",
                    "postal_code": "95014",
                    "state": "CA"
                },
                "branding": {
                    "icon_url": "https://api.massive.com/v1/reference/company-branding/d3d3LmFwcGxlLmNvbQ/images/2022-01-10_icon.png",
                    "logo_url": "https://api.massive.com/v1/reference/company-branding/d3d3LmFwcGxlLmNvbQ/images/2022-01-10_logo.svg"
                },
                "cik": "0000320193",
                "composite_figi": "BBG000B9XRY4",
                "currency_name": "usd",
                "description": "Apple designs a wide variety of consumer electronic devices...",
                "homepage_url": "https://www.apple.com",
                "list_date": "1980-12-12",
                "locale": "us",
                "market": "stocks",
                "market_cap": 2771126040150,
                "name": "Apple Inc.",
                "phone_number": "(408) 996-1010",
                "primary_exchange": "XNAS",
                "round_lot": 100,
                "share_class_figi": "BBG001S5N8V8",
                "share_class_shares_outstanding": 16406400000,
                "sic_code": "3571",
                "sic_description": "ELECTRONIC COMPUTERS",
                "ticker": "AAPL",
                "ticker_root": "AAPL",
                "total_employees": 154000,
                "type": "CS",
                "weighted_shares_outstanding": 16334371000
            },
            "status": "OK"
        }"#;
        let parsed: ReferenceTickerDetailsResponse = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.status.as_deref(), Some("OK"));
        let details = parsed.results.unwrap();
        assert_eq!(details.ticker.as_deref(), Some("AAPL"));
        assert_eq!(details.primary_exchange.as_deref(), Some("XNAS"));
        assert_eq!(details.branding.as_ref().and_then(|b| b.logo_url.as_deref()), Some("https://api.massive.com/v1/reference/company-branding/d3d3LmFwcGxlLmNvbQ/images/2022-01-10_logo.svg"));
    }

    #[test]
    fn parses_reference_ticker_types_response() {
        let body = r#"{
            "count": 1,
            "request_id": "31d59dda-80e5-4721-8496-d0d32a654afe",
            "results": [{
                "asset_class": "stocks",
                "code": "CS",
                "description": "Common Stock",
                "locale": "us"
            }],
            "status": "OK"
        }"#;
        let parsed: ReferenceTickerTypesResponse = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.count, Some(1));
        let t = parsed.results.unwrap().first().cloned().unwrap();
        assert_eq!(t.code.as_deref(), Some("CS"));
        assert_eq!(t.asset_class.as_deref(), Some("stocks"));
    }

    #[test]
    fn parses_related_tickers_response() {
        let body = r#"{
            "request_id": "31d59dda-80e5-4721-8496-d0d32a654afe",
            "results": [
                {"ticker": "MSFT"},
                {"ticker": "GOOGL"},
                {"ticker": "AMZN"}
            ],
            "status": "OK",
            "stock_symbol": "AAPL"
        }"#;
        let parsed: RelatedTickersResponse = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.status.as_deref(), Some("OK"));
        assert_eq!(parsed.ticker.as_deref(), Some("AAPL"));
        let tickers: Vec<_> = parsed
            .results
            .unwrap()
            .into_iter()
            .filter_map(|t| t.ticker)
            .collect();
        assert!(tickers.contains(&"MSFT".to_string()));
        assert!(tickers.contains(&"GOOGL".to_string()));
        assert!(tickers.contains(&"AMZN".to_string()));
    }

    #[test]
    fn parses_historical_aggs_metadata() {
        let body = r#"{
            "adjusted": true,
            "queryCount": 2,
            "resultsCount": 2,
            "ticker": "AAPL",
            "next_url": "https://api.massive.com/v2/aggs/ticker/AAPL/range/1/day/1578114000000/2020-01-10?cursor=bGltaXQ9MiZzb3J0PWFzYw",
            "results": [{
                "T": "AAPL",
                "o": 74.06,
                "h": 75.15,
                "l": 73.7975,
                "c": 75.0875,
                "v": 135647456,
                "t": 1577941200000,
                "y": 1577941200000
            }]
        }"#;
        let parsed: AggResponse = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.adjusted, Some(true));
        assert_eq!(parsed.query_count, Some(2));
        assert_eq!(parsed.results_count, Some(2));
        assert_eq!(parsed.ticker.as_deref(), Some("AAPL"));
        assert!(parsed.next_url.is_some());
        assert_eq!(parsed.results.len(), 1);
    }

    #[test]
    fn parses_grouped_aggs_response() {
        let body = r#"{
            "adjusted": true,
            "queryCount": 3,
            "resultsCount": 3,
            "results": [{
                "T": "VSAT",
                "o": 34.9,
                "h": 35.47,
                "l": 34.21,
                "c": 34.24,
                "v": 312583,
                "t": 1602705600000,
                "vw": 34.4736
            }],
            "status": "OK"
        }"#;
        let parsed: AggResponse = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.adjusted, Some(true));
        assert_eq!(parsed.query_count, Some(3));
        assert_eq!(parsed.results_count, Some(3));
        assert_eq!(parsed.results.len(), 1);
    }

    #[test]
    fn parses_daily_open_close_response() {
        let body = r#"{
            "afterHours": 322.1,
            "close": 325.12,
            "from": "2023-01-09",
            "high": 326.2,
            "low": 322.3,
            "open": 324.66,
            "preMarket": 324.5,
            "status": "OK",
            "symbol": "AAPL",
            "volume": 26122646
        }"#;
        let parsed: DailyOpenCloseResponse = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.status.as_deref(), Some("OK"));
        assert_eq!(parsed.ticker.as_deref(), Some("AAPL"));
        assert_eq!(parsed.close, Some(325.12));
        assert_eq!(parsed.open, Some(324.66));
        assert_eq!(parsed.after_hours, Some(322.1));
        assert_eq!(parsed.pre_market, Some(324.5));
    }
}
