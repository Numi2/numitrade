use anyhow::Result;
use shared_book::{BookDelta, Side};
use tokio::{
    sync::mpsc,
    time::{self, Duration, Instant},
};
use tracing::info;
use tracing_subscriber::FmtSubscriber;

#[tokio::main]
async fn main() -> Result<()> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(tracing::Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    let (tx, rx) = mpsc::channel(1024);
    tokio::spawn(mock_feed(tx));
    coalesce_and_log(rx).await;
    Ok(())
}

async fn mock_feed(tx: mpsc::Sender<BookDelta>) {
    let mut price: i64 = 100_000;
    let mut seq: u64 = 1;
    let mut interval = time::interval(Duration::from_millis(5));
    loop {
        interval.tick().await;
        let delta = BookDelta {
            side: if seq % 2 == 0 { Side::Bid } else { Side::Ask },
            price,
            qty: 10 + (seq as i64 % 5),
            seq,
            ts_ns: time::Instant::now().elapsed().as_nanos() as u64,
        };
        price += if seq % 2 == 0 { 10 } else { -7 };
        seq += 1;
        if tx.send(delta).await.is_err() {
            break;
        }
    }
}

async fn coalesce_and_log(mut rx: mpsc::Receiver<BookDelta>) {
    const MAX_BATCH: usize = 32;
    const FLUSH_INTERVAL: Duration = Duration::from_millis(20);
    let mut buf = Vec::with_capacity(MAX_BATCH);
    let mut next_flush = Instant::now() + FLUSH_INTERVAL;

    loop {
        tokio::select! {
            Some(delta) = rx.recv() => {
                buf.push(delta);
                if buf.len() >= MAX_BATCH {
                    emit(&mut buf);
                    next_flush = Instant::now() + FLUSH_INTERVAL;
                }
            }
            _ = time::sleep_until(next_flush) => {
                if !buf.is_empty() {
                    emit(&mut buf);
                }
                next_flush = Instant::now() + FLUSH_INTERVAL;
            }
            else => {
                if !buf.is_empty() {
                    emit(&mut buf);
                }
                break;
            }
        }
    }
}

fn emit(buf: &mut Vec<BookDelta>) {
    if buf.is_empty() {
        return;
    }
    let count = buf.len();
    let first_seq = buf.first().map(|d| d.seq).unwrap_or_default();
    let last_seq = buf.last().map(|d| d.seq).unwrap_or_default();
    let span = tracing::span!(tracing::Level::INFO, "md_fanout_flush");
    let _g = span.enter();
    info!(count, first_seq, last_seq, "flushed coalesced deltas");
    buf.clear();
}
