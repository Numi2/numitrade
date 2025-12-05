use std::time::Duration;

use crate::config::MassiveConfig;
use crate::errors::RestError;
use crate::types::{Bar, MarketSnapshot, QuoteEvent, TradeEvent, PRICE_SCALE};
use reqwest::{Client, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde::Deserialize;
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
        let path = format!("/v2/aggs/grouped/locale/us/market/stocks/{date}");
        let resp: AggResponse = self.get_json(&path, &[]).await?;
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
        let path = format!("/v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{from}/{to}");
        let resp: AggResponse = self.get_json(&path, &[]).await?;
        Ok(map_agg(resp))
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
    #[serde(rename = "x")]
    exchange: Option<String>,
    #[serde(rename = "side")]
    side: Option<String>,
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
        exchange: None,
        side: None,
    });
    TradeEvent {
        symbol: result.ticker,
        price: MassiveRestClient::price_to_i64(result.price),
        qty: result.size,
        ts_ns: result.ts * 1_000_000,
        side: match result.side.as_deref() {
            Some("B") => Some(shared::Side::Bid),
            Some("A") | Some("S") => Some(shared::Side::Ask),
            _ => None,
        },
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
        side: match result.side.as_deref() {
            Some("B") => Some(shared::Side::Bid),
            Some("A") | Some("S") => Some(shared::Side::Ask),
            _ => None,
        },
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
}
