use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use crate::config::MassiveConfig;
use crate::errors::WsError;
use crate::types::{Bar, IndexPrice, QuoteEvent, TradeEvent, PRICE_SCALE};
use futures::{SinkExt, StreamExt};
use once_cell::sync::Lazy;
use prometheus::{register_int_counter_vec, IntCounterVec};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex, RwLock};
use tokio_tungstenite::{
    connect_async, MaybeTlsStream,
    tungstenite::Message,
    WebSocketStream,
};
use tracing::{debug, info, warn};
use url::Url;

use shared::now_ns;

#[derive(Debug, Clone)]
pub enum StreamEvent {
    Trade(TradeEvent),
    Quote(QuoteEvent),
    AggBar(Bar),
    Index(IndexPrice),
}

#[derive(Debug, Clone, Default)]
pub struct WsHealth {
    pub connected: bool,
    pub last_message_ns: Option<u64>,
    pub last_status: Option<String>,
}

#[derive(Debug)]
enum WsCommand {
    Subscribe(Vec<String>),
    Unsubscribe(Vec<String>),
}

#[derive(Clone)]
pub struct MassiveWsClient {
    base_url: Url,
    api_key: String,
    subscriptions: Arc<RwLock<HashSet<String>>>,
    cmd_tx: Arc<mpsc::UnboundedSender<WsCommand>>,
    cmd_rx: Arc<Mutex<Option<mpsc::UnboundedReceiver<WsCommand>>>>,
    health: Arc<RwLock<WsHealth>>,
}

static MARKETDATA_CONNECTS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "marketdata_connects_total",
        "Successful connections to upstream market data sources",
        &["source"]
    )
    .expect("metric registration")
});

static MARKETDATA_RECONNECTS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "marketdata_reconnects_total",
        "Reconnects to upstream market data sources",
        &["source"]
    )
    .expect("metric registration")
});

static MARKETDATA_CONNECT_ERRORS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "marketdata_connect_errors_total",
        "Connection errors to upstream market data sources",
        &["source"]
    )
    .expect("metric registration")
});

#[derive(Default)]
struct DecodedFrame {
    statuses: Vec<StatusEvent>,
    events: Vec<StreamEvent>,
}

#[derive(Debug, Clone)]
struct StatusEvent {
    status: String,
    message: Option<String>,
}

type WsWrite = futures::stream::SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

impl MassiveWsClient {
    pub fn new(cfg: &MassiveConfig) -> Result<Self, WsError> {
        let base_url = Url::parse(&cfg.ws_base_url)
            .map_err(|e| WsError::Connect(format!("invalid WS url: {e}")))?;
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        Ok(Self {
            base_url,
            api_key: cfg.api_key.clone(),
            subscriptions: Arc::new(RwLock::new(HashSet::new())),
            cmd_tx: Arc::new(cmd_tx),
            cmd_rx: Arc::new(Mutex::new(Some(cmd_rx))),
            health: Arc::new(RwLock::new(WsHealth::default())),
        })
    }

    /// Current connection health snapshot.
    pub async fn health(&self) -> WsHealth {
        self.health.read().await.clone()
    }

    /// Add subscriptions and enqueue a subscribe command.
    pub async fn subscribe(&self, channels: &[String]) -> Result<(), WsError> {
        let mut added = Vec::new();
        {
            let mut guard = self.subscriptions.write().await;
            for ch in channels {
                if guard.insert(ch.clone()) {
                    added.push(ch.clone());
                }
            }
        }
        if !added.is_empty() {
            self.cmd_tx
                .send(WsCommand::Subscribe(added))
                .map_err(|e| WsError::Stream(format!("command send failed: {e}")))?;
        }
        Ok(())
    }

    /// Remove subscriptions and enqueue an unsubscribe command (best effort if upstream ignores it).
    pub async fn unsubscribe(&self, channels: &[String]) -> Result<(), WsError> {
        let mut removed = Vec::new();
        {
            let mut guard = self.subscriptions.write().await;
            for ch in channels {
                if guard.remove(ch) {
                    removed.push(ch.clone());
                }
            }
        }
        if !removed.is_empty() {
            self.cmd_tx
                .send(WsCommand::Unsubscribe(removed))
                .map_err(|e| WsError::Stream(format!("command send failed: {e}")))?;
        }
        Ok(())
    }

    /// Spawn the websocket loop. Assumes desired subscriptions were enqueued via `subscribe`.
    pub async fn run(&self, tx: mpsc::Sender<StreamEvent>) -> Result<(), WsError> {
        let mut cmd_rx = self
            .cmd_rx
            .lock()
            .await
            .take()
            .ok_or_else(|| WsError::Connect("MassiveWsClient already running".into()))?;

        let mut backoff = Duration::from_secs(1);
        let source_label = self.base_url.host_str().unwrap_or("massive").to_string();
        loop {
            match connect_async(self.base_url.as_str()).await {
                Ok((socket, _)) => {
                    backoff = Duration::from_secs(1);
                    self.update_health(|h| {
                        h.connected = true;
                        h.last_status = Some("connected".into());
                    })
                    .await;
                    MARKETDATA_CONNECTS
                        .with_label_values(&[source_label.as_str()])
                        .inc();

                    if let Err(err) = self.run_connection(socket, &mut cmd_rx, &tx).await {
                        warn!("Massive WS connection ended: {err}");
                    }
                }
                Err(e) => {
                    warn!("Massive WS connect error: {e}");
                    self.update_health(|h| {
                        h.connected = false;
                        h.last_status = Some("connect_error".into());
                    })
                    .await;
                    MARKETDATA_CONNECT_ERRORS
                        .with_label_values(&[source_label.as_str()])
                        .inc();
                }
            }

            MARKETDATA_RECONNECTS
                .with_label_values(&[source_label.as_str()])
                .inc();
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
            debug!("reconnecting Massive WS after backoff {backoff:?}");
        }
    }

    async fn run_connection(
        &self,
        socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
        cmd_rx: &mut mpsc::UnboundedReceiver<WsCommand>,
        tx: &mpsc::Sender<StreamEvent>,
    ) -> Result<(), WsError> {
        let (mut write, mut read) = socket.split();
        self.send_auth(&mut write).await?;

        let mut authed = false;
        loop {
            tokio::select! {
                Some(cmd) = cmd_rx.recv() => {
                    if authed {
                        if let Err(e) = self.dispatch_command(&mut write, &cmd).await {
                            warn!("Massive WS command error: {e}");
                            break;
                        }
                    }
                }
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(txt))) => {
                            match decode_frame(&txt) {
                                Ok(batch) => {
                                    self.touch_message().await;
                                    for status in batch.statuses {
                                        if let Some(msg) = status.message.as_deref() {
                                            info!("Massive WS status {}: {msg}", status.status);
                                        } else {
                                            info!("Massive WS status {}", status.status);
                                        }
                                        self.update_health(|h| h.last_status = Some(status.status.clone())).await;
                                        if status.status == "auth_success" {
                                            authed = true;
                                            self.send_full_subscribe(&mut write).await?;
                                        }
                                    }
                                    for evt in batch.events {
                                        if tx.send(evt).await.is_err() {
                                            return Ok(());
                                        }
                                    }
                                }
                                Err(err) => warn!("Massive WS decode error: {err}"),
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = write.send(Message::Pong(p)).await;
                        }
                        Some(Ok(Message::Close(_))) => {
                            self.update_health(|h| h.connected = false).await;
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            warn!("Massive WS stream error: {e}");
                            self.update_health(|h| h.connected = false).await;
                            break;
                        }
                        None => {
                            self.update_health(|h| h.connected = false).await;
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn send_auth(&self, write: &mut WsWrite) -> Result<(), WsError> {
        let payload = json!({"action": "auth", "params": self.api_key});
        write
            .send(Message::Text(payload.to_string()))
            .await
            .map_err(|e| WsError::Stream(e.to_string()))
    }

    async fn send_full_subscribe(&self, write: &mut WsWrite) -> Result<(), WsError> {
        let snapshot = {
            let guard = self.subscriptions.read().await;
            guard.iter().cloned().collect::<Vec<_>>()
        };
        if snapshot.is_empty() {
            return Ok(());
        }
        info!("Massive WS subscribing to {} channels", snapshot.len());
        self.dispatch_command(write, &WsCommand::Subscribe(snapshot))
            .await
    }

    async fn dispatch_command(
        &self,
        write: &mut WsWrite,
        cmd: &WsCommand,
    ) -> Result<(), WsError> {
        match cmd {
            WsCommand::Subscribe(channels) => self.send_subscription(write, "subscribe", channels).await,
            WsCommand::Unsubscribe(channels) => {
                // Massive may ignore this; we still send to keep parity with our state.
                self.send_subscription(write, "unsubscribe", channels).await
            }
        }
    }

    async fn send_subscription(
        &self,
        write: &mut WsWrite,
        action: &str,
        channels: &[String],
    ) -> Result<(), WsError> {
        if channels.is_empty() {
            return Ok(());
        }
        let payload = json!({
            "action": action,
            "params": channels.join(",")
        });
        write
            .send(Message::Text(payload.to_string()))
            .await
            .map_err(|e| WsError::Stream(e.to_string()))
    }

    async fn update_health<F>(&self, f: F)
    where
        F: FnOnce(&mut WsHealth),
    {
        let mut guard = self.health.write().await;
        f(&mut guard);
    }

    async fn touch_message(&self) {
        self.update_health(|h| h.last_message_ns = Some(now_ns())).await;
    }
}

fn decode_frame(txt: &str) -> Result<DecodedFrame, WsError> {
    let val: Value = serde_json::from_str(txt)?;
    let items = match val {
        Value::Array(arr) => arr,
        other => vec![other],
    };
    let mut decoded = DecodedFrame::default();
    for item in items.into_iter() {
        if let Some(ev) = item.get("ev").and_then(|v| v.as_str()) {
            match ev {
                "status" => {
                    if let Some(status) = item.get("status").and_then(|v| v.as_str()) {
                        decoded.statuses.push(StatusEvent {
                            status: status.to_string(),
                            message: item
                                .get("message")
                                .and_then(|v| v.as_str())
                                .map(|s| s.to_string()),
                        });
                    }
                }
                "T" | "XT" => {
                    if let Some(trade) = parse_trade(&item) {
                        decoded.events.push(StreamEvent::Trade(trade));
                    }
                }
                "Q" | "XS" => {
                    if let Some(quote) = parse_quote(&item) {
                        decoded.events.push(StreamEvent::Quote(quote));
                    }
                }
                "AM" => {
                    if let Some(bar) = parse_agg_bar(&item) {
                        decoded.events.push(StreamEvent::AggBar(bar));
                    }
                }
                _ => {
                    debug!("unhandled Massive WS event type: {ev}");
                }
            }
        }
    }
    Ok(decoded)
}

fn parse_trade(val: &Value) -> Option<TradeEvent> {
    let symbol = val.get("sym")?.as_str()?.to_string();
    let price = extract_price(val.get("p")?)?;
    let size = extract_i64(val.get("s")?)?;
    let ts = extract_u64(val.get("t")?)?;
    Some(TradeEvent {
        symbol,
        price,
        qty: size,
        ts_ns: ts,
        side: None,
    })
}

fn parse_quote(val: &Value) -> Option<QuoteEvent> {
    let symbol = val.get("sym")?.as_str()?.to_string();
    let bid_px = extract_price(val.get("bp")?)?;
    let ask_px = extract_price(val.get("ap")?)?;
    let bid_sz = extract_i64(val.get("bs")?)?;
    let ask_sz = extract_i64(val.get("as")?)?;
    let ts = extract_u64(val.get("t")?)?;
    Some(QuoteEvent {
        symbol,
        bid_px,
        bid_sz,
        ask_px,
        ask_sz,
        ts_ns: ts,
    })
}

fn parse_agg_bar(val: &Value) -> Option<Bar> {
    let symbol = val.get("sym")?.as_str()?.to_string();
    let open = extract_price(val.get("o")?)?;
    let high = extract_price(val.get("h")?)?;
    let low = extract_price(val.get("l")?)?;
    let close = extract_price(val.get("c")?)?;
    let volume = val
        .get("v")
        .and_then(extract_u64)
        .unwrap_or_default();
    let ts = val
        .get("t")
        .and_then(extract_u64)
        .unwrap_or_else(now_ns);
    Some(Bar {
        symbol,
        open,
        high,
        low,
        close,
        volume,
        start_ts: ts,
        end_ts: ts,
    })
}

fn extract_price(val: &Value) -> Option<i64> {
    extract_f64(val).map(|p| (p * PRICE_SCALE).round() as i64)
}

fn extract_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

fn extract_i64(val: &Value) -> Option<i64> {
    match val {
        Value::Number(n) => n.as_i64().or_else(|| n.as_u64().map(|v| v as i64)),
        _ => None,
    }
}

fn extract_u64(val: &Value) -> Option<u64> {
    match val {
        Value::Number(n) => n.as_u64().or_else(|| n.as_i64().map(|v| v as u64)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_trade_frame() {
        let txt = r#"[{"ev":"T","sym":"AAPL","p":190.12,"s":10,"t":1700000000000000000}]"#;
        let frame = decode_frame(txt).unwrap();
        assert_eq!(frame.events.len(), 1);
        match &frame.events[0] {
            StreamEvent::Trade(t) => {
                assert_eq!(t.symbol, "AAPL");
                assert_eq!(t.qty, 10);
                assert_eq!(t.price, (190.12 * PRICE_SCALE) as i64);
            }
            _ => panic!("expected trade"),
        }
    }

    #[test]
    fn parses_status_and_auth() {
        let txt =
            r#"[{"ev":"status","status":"connected","message":"Connected Successfully"},{"ev":"status","status":"auth_success","message":"authenticated"}]"#;
        let frame = decode_frame(txt).unwrap();
        assert_eq!(frame.statuses.len(), 2);
        assert!(frame.events.is_empty());
        assert_eq!(frame.statuses[1].status, "auth_success");
    }

    #[test]
    fn parses_agg_bar_and_quote() {
        let txt = r#"[{"ev":"AM","sym":"MSFT","o":10.0,"h":12.0,"l":9.0,"c":11.0,"v":123,"t":99},{"ev":"XS","sym":"BTCUSD","bp":30000.0,"bs":1,"ap":30010.0,"as":2,"t":123}]"#;
        let frame = decode_frame(txt).unwrap();
        assert_eq!(frame.events.len(), 2);
        assert!(matches!(&frame.events[0], StreamEvent::AggBar(_)));
        assert!(matches!(&frame.events[1], StreamEvent::Quote(_)));
    }

    #[test]
    fn agg_bar_defaults_on_missing_fields() {
        let txt = r#"[{"ev":"AM","sym":"MSFT","o":10.0,"h":12.0,"l":9.0,"c":11.0}]"#;
        let frame = decode_frame(txt).unwrap();
        assert_eq!(frame.events.len(), 1);
        match &frame.events[0] {
            StreamEvent::AggBar(b) => {
                assert_eq!(b.volume, 0);
                assert!(b.end_ts > 0);
            }
            _ => panic!("expected agg bar"),
        }
    }
}
