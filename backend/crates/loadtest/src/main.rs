use anyhow::Result;
use clap::Parser;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use hdrhistogram::Histogram;
use marketdata::{spawn_marketdata, MarketdataConfig, MarketdataMode};
use matcher::{spawn_with_config_and_oracle, PriceOracle};
use order::{build_intent, OrderService, RiskConfig};
use prometheus::{
    register_histogram, register_int_counter, Encoder, Histogram as PromHistogram, IntCounter,
    TextEncoder,
};
use rand::{rngs::StdRng, Rng, SeedableRng};
use shared::{MarketEvent, Side};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use sysinfo::{CpuRefreshKind, MemoryRefreshKind, RefreshKind, System};
use tokio::sync::Mutex;
use tokio::time::{sleep, Instant};
use tracing::{error, info};
use tracing_subscriber::{fmt, EnvFilter};

#[derive(Parser, Debug)]
#[command(name = "numitrade-loadtest")]
struct Opts {
    /// Orders per second to send across all accounts.
    #[arg(long, default_value = "200")]
    orders_per_sec: u32,
    /// Number of accounts to rotate through.
    #[arg(long, default_value = "16")]
    accounts: u32,
    /// Duration to run in seconds.
    #[arg(long, default_value = "15")]
    duration: u64,
    /// Trading symbol to target.
    #[arg(long, default_value = "ZEC-USDC-PERP")]
    symbol: String,
    /// Starting mark price for the simulator (scaled int).
    #[arg(long, default_value = "100_000_000")]
    start_price: i64,
}

#[derive(Default)]
struct LoadMarkOracle {
    mark: AtomicI64,
}

impl LoadMarkOracle {
    fn update(&self, evt: &MarketEvent) {
        match evt {
            MarketEvent::Quote(q) => self
                .mark
                .store((q.bid_px + q.ask_px) / 2, Ordering::Relaxed),
            MarketEvent::Trade(t) => self.mark.store(t.price, Ordering::Relaxed),
            MarketEvent::Index(ix) | MarketEvent::Mark(ix) => {
                self.mark.store(ix.mark_px, Ordering::Relaxed)
            }
        }
    }

    fn latest(&self) -> Option<i64> {
        let px = self.mark.load(Ordering::Relaxed);
        (px > 0).then_some(px)
    }
}

impl PriceOracle for LoadMarkOracle {
    fn mark_price(&self) -> Option<i64> {
        self.latest()
    }
}

static ORDERS_SUBMITTED: once_cell::sync::Lazy<IntCounter> = once_cell::sync::Lazy::new(|| {
    register_int_counter!(
        "orders_submitted_total",
        "Total orders attempted by the load harness"
    )
    .expect("counter registration")
});

static ORDERS_REJECTED: once_cell::sync::Lazy<IntCounter> = once_cell::sync::Lazy::new(|| {
    register_int_counter!("orders_rejected_total", "Total rejects during load harness")
        .expect("counter registration")
});

static ORDER_LATENCY: once_cell::sync::Lazy<PromHistogram> = once_cell::sync::Lazy::new(|| {
    register_histogram!(
        "order_latency_seconds",
        "End-to-end latency from gateway-style submit to ack",
        prometheus::linear_buckets(0.0, 0.005, 20).expect("buckets")
    )
    .expect("histogram registration")
});

#[tokio::main]
async fn main() -> Result<()> {
    fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?))
        .compact()
        .init();

    let opts = Opts::parse();
    info!(?opts, "starting load harness");

    // Ensure matcher persistence writes go to disposable paths.
    std::env::set_var("WAL_PATH", "/tmp/numitrade-loadtest-wal.log");
    std::env::set_var("SNAPSHOT_PATH", "/tmp/numitrade-loadtest-snap.bin");

    let (md_handle, _md_task) = spawn_marketdata(MarketdataConfig::single(
        opts.symbol.clone(),
        MarketdataMode::Simulated {
            start_price: opts.start_price,
        },
    ))
    .await?;

    let mark_oracle = Arc::new(LoadMarkOracle::default());
    let oracle_clone = mark_oracle.clone();
    tokio::spawn(async move {
        let mut rx = md_handle.subscribe_events();
        while let Ok(evt) = rx.recv().await {
            oracle_clone.update(&evt);
        }
    });

    let (matcher, mut delta_rx, mut exec_rx) = spawn_with_config_and_oracle(
        opts.symbol.clone(),
        matcher::Config::from_env(&opts.symbol),
        Some(mark_oracle.clone()),
    );

    // Drain matcher channels to avoid backpressure.
    tokio::spawn(async move { while delta_rx.recv().await.is_some() {} });
    tokio::spawn(async move { while exec_rx.recv().await.is_some() {} });

    let order_service = OrderService::new(matcher, RiskConfig::default());
    run_load(order_service, mark_oracle, opts).await
}

async fn run_load(
    order_service: OrderService,
    oracle: Arc<LoadMarkOracle>,
    opts: Opts,
) -> Result<()> {
    let run_until = Instant::now() + Duration::from_secs(opts.duration);
    let interval_us = (1_000_000f64 / opts.orders_per_sec.max(1) as f64) as u64;
    let lat_hist = Arc::new(Mutex::new(Histogram::<u64>::new(3).expect("histogram")));
    let mut inflight = FuturesUnordered::new();

    while Instant::now() < run_until {
        let o = order_service.clone();
        let oracle = oracle.clone();
        let hist = lat_hist.clone();
        inflight.push(tokio::spawn(async move {
            let mark = oracle.latest().unwrap_or(100_000_000);
            let mut rng = StdRng::from_entropy();
            let side = if rng.gen_bool(0.5) {
                Side::Bid
            } else {
                Side::Ask
            };
            let px_jitter: i64 = rng.gen_range(-50..=50);
            let price = (mark + px_jitter).max(1);
            let client_id = order::new_client_id();
            let intent = build_intent(
                match side {
                    Side::Bid => "bid",
                    Side::Ask => "ask",
                },
                1,
                Some(price),
                Some("gtc"),
                Some("limit"),
                client_id,
                Some(mark),
            )
            .expect("intent");
            ORDERS_SUBMITTED.inc();
            let started = Instant::now();
            match o.submit(intent).await {
                Ok(res) => {
                    let elapsed = started.elapsed();
                    ORDER_LATENCY.observe(elapsed.as_secs_f64());
                    let _ = hist.lock().await.record(elapsed.as_nanos() as u64);
                    if !res.ack.accepted {
                        ORDERS_REJECTED.inc();
                    }
                }
                Err(err) => {
                    ORDERS_REJECTED.inc();
                    error!(error=?err, "submit failed");
                }
            }
        }));

        // Keep concurrency bounded.
        while inflight.len() > (opts.accounts as usize * 4) {
            let _ = inflight.next().await;
        }

        sleep(Duration::from_micros(interval_us)).await;
    }

    while let Some(_) = inflight.next().await {}

    let mut sys = System::new_with_specifics(
        RefreshKind::new()
            .with_cpu(CpuRefreshKind::everything())
            .with_memory(MemoryRefreshKind::new()),
    );
    sys.refresh_all();

    let hist = lat_hist.lock().await;
    let p50 = hist.value_at_quantile(0.50) as f64 / 1_000_000.0;
    let p95 = hist.value_at_quantile(0.95) as f64 / 1_000_000.0;
    let p99 = hist.value_at_quantile(0.99) as f64 / 1_000_000.0;

    let encoder = TextEncoder::new();
    let metric_families = prometheus::gather();
    let mut buf = Vec::new();
    encoder.encode(&metric_families, &mut buf)?;

    info!(
        orders = ORDERS_SUBMITTED.get(),
        rejects = ORDERS_REJECTED.get(),
        p50_ms = p50,
        p95_ms = p95,
        p99_ms = p99,
        cpu_usage = sys.global_cpu_info().cpu_usage(),
        mem_mb = sys.total_memory() / 1024 / 1024,
        "load test complete"
    );
    println!("{}", String::from_utf8_lossy(&buf));
    Ok(())
}
