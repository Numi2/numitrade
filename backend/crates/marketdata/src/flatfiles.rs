use std::ops::RangeInclusive;
use std::time::Duration;

use crate::config::MassiveConfig;
use crate::errors::FlatFileError;
use crate::types::{BarRecord, FlatFileObject, QuoteRecord, TradeRecord, PRICE_SCALE};
use async_compression::tokio::bufread::GzipDecoder;
use aws_config::BehaviorVersion;
use aws_sdk_s3::{config::Region, Client};
use chrono::{DateTime, NaiveDate, Utc};
use futures::StreamExt;
use serde::Deserialize;
use tokio::io::{AsyncRead, BufReader};

#[derive(Clone)]
pub struct FlatFileClient {
    client: Client,
    bucket: String,
}

impl FlatFileClient {
    pub async fn new(cfg: &MassiveConfig) -> Result<Self, FlatFileError> {
        let credentials = aws_credential_types::Credentials::new(
            cfg.s3_access_key_id.clone(),
            cfg.s3_secret_access_key.clone(),
            None,
            None,
            "massive",
        );
        let shared_config = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(credentials)
            .endpoint_url(cfg.s3_endpoint.clone())
            .load()
            .await;
        let client = Client::new(&shared_config);
        Ok(Self {
            client,
            bucket: cfg.s3_bucket.clone(),
        })
    }

    pub async fn list_flatfiles(&self, prefix: &str) -> Result<Vec<FlatFileObject>, FlatFileError> {
        let resp = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .send()
            .await
            .map_err(|e| FlatFileError::S3(e.to_string()))?;
        let mut out = Vec::new();
        for obj in resp.contents() {
            if let Some(key) = obj.key() {
                out.push(FlatFileObject {
                    key: key.to_string(),
                    size: obj.size().unwrap_or(0),
                    last_modified: obj.last_modified().and_then(|dt| dt.to_millis().ok()).map(
                        |ms| {
                            let ts = std::time::UNIX_EPOCH + Duration::from_millis(ms as u64);
                            DateTime::<Utc>::from(ts)
                        },
                    ),
                });
            }
        }
        Ok(out)
    }

    pub async fn latest_for_prefix(
        &self,
        prefix: &str,
    ) -> Result<Option<FlatFileObject>, FlatFileError> {
        let mut files = self.list_flatfiles(prefix).await?;
        files.sort_by_key(|f| f.last_modified);
        Ok(files.pop())
    }

    pub async fn download_stream(
        &self,
        key: &str,
    ) -> Result<impl AsyncRead + Unpin, FlatFileError> {
        let resp = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| FlatFileError::S3(e.to_string()))?;
        let reader = resp.body.into_async_read();
        let buf = BufReader::new(reader);
        let decoder = GzipDecoder::new(buf);
        Ok(decoder)
    }

    pub async fn stream_trades<F>(&self, key: &str, mut on_record: F) -> Result<(), FlatFileError>
    where
        F: FnMut(TradeRecord) -> Result<(), FlatFileError> + Send,
    {
        let reader = self.download_stream(key).await?;
        parse_trade_records(reader, &mut on_record).await
    }

    pub async fn stream_quotes<F>(&self, key: &str, mut on_record: F) -> Result<(), FlatFileError>
    where
        F: FnMut(QuoteRecord) -> Result<(), FlatFileError> + Send,
    {
        let reader = self.download_stream(key).await?;
        parse_quote_records(reader, &mut on_record).await
    }

    pub async fn stream_bars<F>(&self, key: &str, mut on_record: F) -> Result<(), FlatFileError>
    where
        F: FnMut(BarRecord) -> Result<(), FlatFileError> + Send,
    {
        let reader = self.download_stream(key).await?;
        parse_bar_records(reader, &mut on_record).await
    }
}

#[derive(Clone)]
pub struct FlatFileIngestor {
    client: FlatFileClient,
}

impl FlatFileIngestor {
    pub async fn new(cfg: &MassiveConfig) -> Result<Self, FlatFileError> {
        Ok(Self {
            client: FlatFileClient::new(cfg).await?,
        })
    }

    pub async fn list_flatfiles(&self, prefix: &str) -> Result<Vec<FlatFileObject>, FlatFileError> {
        self.client.list_flatfiles(prefix).await
    }

    pub async fn ingest_for_date<F>(
        &self,
        date: NaiveDate,
        symbols: &[String],
        mut on_trade: F,
    ) -> Result<(), FlatFileError>
    where
        F: FnMut(TradeRecord) -> Result<(), FlatFileError> + Send,
    {
        let prefix = format!("stocks/trades/{date}/");
        let files = self.list_flatfiles(&prefix).await?;
        for file in files {
            for symbol in symbols {
                if file.key.contains(symbol) {
                    self.client.stream_trades(&file.key, &mut on_trade).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn backfill_range<F>(
        &self,
        date_range: RangeInclusive<NaiveDate>,
        symbols: &[String],
        mut on_trade: F,
    ) -> Result<(), FlatFileError>
    where
        F: FnMut(TradeRecord) -> Result<(), FlatFileError> + Send,
    {
        let mut current = *date_range.start();
        let end = *date_range.end();
        while current <= end {
            self.ingest_for_date(current, symbols, &mut on_trade)
                .await?;
            if let Some(next) = current.succ_opt() {
                current = next;
            } else {
                break;
            }
        }
        Ok(())
    }
}

async fn parse_trade_records<R, F>(reader: R, on_record: &mut F) -> Result<(), FlatFileError>
where
    R: AsyncRead + Unpin + Send,
    F: FnMut(TradeRecord) -> Result<(), FlatFileError>,
{
    let mut deserializer = csv_async::AsyncDeserializer::from_reader(reader);
    let mut records = deserializer.deserialize::<TradeCsv>();
    while let Some(row) = records.next().await {
        let row = row?;
        let record = TradeRecord {
            symbol: row.symbol,
            price: (row.price * PRICE_SCALE).round() as i64,
            size: row.size,
            ts_ns: row.ts_ns,
            exchange: row.exchange,
        };
        on_record(record)?;
    }
    Ok(())
}

async fn parse_quote_records<R, F>(reader: R, on_record: &mut F) -> Result<(), FlatFileError>
where
    R: AsyncRead + Unpin + Send,
    F: FnMut(QuoteRecord) -> Result<(), FlatFileError>,
{
    let mut deserializer = csv_async::AsyncDeserializer::from_reader(reader);
    let mut records = deserializer.deserialize::<QuoteCsv>();
    while let Some(row) = records.next().await {
        let row = row?;
        let record = QuoteRecord {
            symbol: row.symbol,
            bid_px: (row.bid * PRICE_SCALE).round() as i64,
            ask_px: (row.ask * PRICE_SCALE).round() as i64,
            bid_sz: row.bid_size,
            ask_sz: row.ask_size,
            ts_ns: row.ts_ns,
            exchange: row.exchange,
        };
        on_record(record)?;
    }
    Ok(())
}

async fn parse_bar_records<R, F>(reader: R, on_record: &mut F) -> Result<(), FlatFileError>
where
    R: AsyncRead + Unpin + Send,
    F: FnMut(BarRecord) -> Result<(), FlatFileError>,
{
    let mut deserializer = csv_async::AsyncDeserializer::from_reader(reader);
    let mut records = deserializer.deserialize::<BarCsv>();
    while let Some(row) = records.next().await {
        let row = row?;
        let record = BarRecord {
            symbol: row.symbol,
            open: (row.open * PRICE_SCALE).round() as i64,
            high: (row.high * PRICE_SCALE).round() as i64,
            low: (row.low * PRICE_SCALE).round() as i64,
            close: (row.close * PRICE_SCALE).round() as i64,
            volume: row.volume as u64,
            start_ts: row.start_ts,
            end_ts: row.end_ts.unwrap_or(row.start_ts),
            exchange: row.exchange,
        };
        on_record(record)?;
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct TradeCsv {
    symbol: String,
    price: f64,
    size: i64,
    #[serde(rename = "ts", alias = "timestamp", alias = "ts_ns")]
    ts_ns: u64,
    #[serde(default)]
    exchange: Option<String>,
}

#[derive(Debug, Deserialize)]
struct QuoteCsv {
    symbol: String,
    bid: f64,
    ask: f64,
    #[serde(rename = "bid_size", alias = "bidSz")]
    bid_size: i64,
    #[serde(rename = "ask_size", alias = "askSz")]
    ask_size: i64,
    #[serde(rename = "ts", alias = "timestamp", alias = "ts_ns")]
    ts_ns: u64,
    #[serde(default)]
    exchange: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BarCsv {
    symbol: String,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    #[serde(rename = "start", alias = "start_ts")]
    start_ts: u64,
    #[serde(rename = "end", alias = "end_ts")]
    end_ts: Option<u64>,
    #[serde(default)]
    exchange: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{write::GzEncoder, Compression};
    use futures::io::Cursor;
    use std::io::Write;
    use tokio_util::compat::FuturesAsyncReadCompatExt;

    async fn gzip_bytes(data: &str) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data.as_bytes()).unwrap();
        encoder.finish().unwrap()
    }

    #[tokio::test]
    async fn parses_trade_csv() {
        let csv = "symbol,price,size,ts\nAAPL,100.5,10,1\n";
        let gz = gzip_bytes(csv).await;
        let reader = GzipDecoder::new(BufReader::new(Cursor::new(gz).compat()));
        let mut seen = 0;
        parse_trade_records(reader, &mut |rec| {
            seen += 1;
            assert_eq!(rec.symbol, "AAPL");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(seen, 1);
    }
}
