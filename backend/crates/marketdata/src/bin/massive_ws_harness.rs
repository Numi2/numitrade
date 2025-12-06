use std::env;
use std::time::Duration;

use marketdata::{MassiveConfig, MassiveWsClient, StreamEvent};
use tokio::sync::mpsc;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .init();

    let cfg = MassiveConfig::from_env()?;
    let channels_env = env::var("MASSIVE_WS_CHANNELS").unwrap_or_else(|_| {
        env::var("MASSIVE_WS_SYMBOLS").unwrap_or_else(|_| "AM.AAPL,T.AAPL".into())
    });
    let channels: Vec<String> = channels_env
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    if channels.is_empty() {
        anyhow::bail!("no channels provided in MASSIVE_WS_CHANNELS");
    }

    let client = MassiveWsClient::new(&cfg)?;
    client.subscribe(&channels).await?;

    let (tx, mut rx) = mpsc::channel(1024);
    let health_client = client.clone();

    let reader = tokio::spawn(async move {
        while let Some(evt) = rx.recv().await {
            match evt {
                StreamEvent::Trade(t) => info!(
                    "trade {} px={} sz={} ts={}",
                    t.symbol, t.price, t.qty, t.ts_ns
                ),
                StreamEvent::Quote(q) => info!(
                    "quote {} bid={}@{} ask={}@{} ts={}",
                    q.symbol, q.bid_sz, q.bid_px, q.ask_sz, q.ask_px, q.ts_ns
                ),
                StreamEvent::AggBar(b) => info!(
                    "agg {} o={} h={} l={} c={} v={} ts={}",
                    b.symbol, b.open, b.high, b.low, b.close, b.volume, b.end_ts
                ),
                StreamEvent::Index(ix) => info!(
                    "index {} index_px={} mark_px={} ts={}",
                    ix.symbol, ix.index_px, ix.mark_px, ix.ts_ns
                ),
            }
        }
    });

    let runner = tokio::spawn(async move {
        if let Err(e) = client.run(tx).await {
            warn!("Massive WS runner exited: {e}");
        }
    });

    let health_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(5));
        loop {
            ticker.tick().await;
            let h = health_client.health().await;
            info!(
                "health connected={} last_message_ns={:?} last_status={:?}",
                h.connected, h.last_message_ns, h.last_status
            );
        }
    });

    tokio::select! {
        _ = runner => {},
        _ = reader => {},
    }

    health_task.abort();
    Ok(())
}
