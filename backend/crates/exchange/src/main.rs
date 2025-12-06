use anyhow::{anyhow, Context, Result};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query,
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post},
    Extension, Json, Router,
};
use chrono::{DateTime, Utc};
use ethers::prelude::*;
use futures::{SinkExt, StreamExt};
use marketdata::{
    spawn_marketdata, DailyOpenCloseParams, GroupedAggsParams, HistoricalAggsParams,
    MarketdataConfig, MarketdataMode, MassiveConfig, MassiveRestClient,
    ReferenceTickerDetailsRequest, ReferenceTickerTypesRequest, ReferenceTickersRequest, RestError,
};
use once_cell::sync::Lazy;
use parking_lot::RwLock;
use prometheus::{register_int_counter_vec, Encoder, IntCounterVec, TextEncoder};
use rand::{distributions::Alphanumeric, Rng};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{postgres::PgPoolOptions, types::BigDecimal, FromRow, Row};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fmt,
    net::SocketAddr,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{broadcast, mpsc},
    time,
};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

const PRICE_SCALE: f64 = 1e8;

fn respond_with(status: StatusCode, body: impl IntoResponse) -> axum::response::Response {
    let mut resp = body.into_response();
    *resp.status_mut() = status;
    resp
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RiskError {
    UnknownInstrument,
    SeriesExpired,
    ReduceOnlyFlat,
    ReduceOnlyWouldIncrease,
    TickSizeViolation,
    QtyStepViolation,
    PriceBandViolation,
    PositionLimitExceeded,
    NotionalLimitExceeded,
    InsufficientMargin,
}

impl RiskError {
    fn code(&self) -> &'static str {
        match self {
            RiskError::UnknownInstrument => "RISK_UNKNOWN_INSTRUMENT",
            RiskError::SeriesExpired => "RISK_SERIES_EXPIRED",
            RiskError::ReduceOnlyFlat => "RISK_REDUCE_ONLY_FLAT",
            RiskError::ReduceOnlyWouldIncrease => "RISK_REDUCE_ONLY_WOULD_INCREASE",
            RiskError::TickSizeViolation => "RISK_TICK_SIZE",
            RiskError::QtyStepViolation => "RISK_QTY_STEP",
            RiskError::PriceBandViolation => "RISK_PRICE_BAND",
            RiskError::PositionLimitExceeded => "RISK_POSITION_LIMIT",
            RiskError::NotionalLimitExceeded => "RISK_NOTIONAL_LIMIT",
            RiskError::InsufficientMargin => "RISK_INSUFFICIENT_MARGIN",
        }
    }

    fn message(&self) -> &'static str {
        match self {
            RiskError::UnknownInstrument => "Unknown instrument",
            RiskError::SeriesExpired => "Series expired",
            RiskError::ReduceOnlyFlat => "Reduce-only orders cannot open from flat",
            RiskError::ReduceOnlyWouldIncrease => "Reduce-only order would increase exposure",
            RiskError::TickSizeViolation => "Price does not align with tick size",
            RiskError::QtyStepViolation => "Quantity does not align with step",
            RiskError::PriceBandViolation => "Price outside allowed band",
            RiskError::PositionLimitExceeded => "Order would exceed position limit",
            RiskError::NotionalLimitExceeded => "Order would exceed notional limit",
            RiskError::InsufficientMargin => "Insufficient margin",
        }
    }
}

#[derive(Debug)]
enum SubmitError {
    ReduceOnlyWouldIncrease,
    Internal(anyhow::Error),
}

impl SubmitError {
    fn code(&self) -> &'static str {
        match self {
            SubmitError::ReduceOnlyWouldIncrease => {
                "ORDER_REJECTED_REDUCE_ONLY_WOULD_INCREASE_POSITION"
            }
            SubmitError::Internal(_) => "SUBMIT_INTERNAL_ERROR",
        }
    }

    fn message(&self) -> &'static str {
        match self {
            SubmitError::ReduceOnlyWouldIncrease => {
                "Reduce-only order would increase or flip exposure"
            }
            SubmitError::Internal(_) => "Internal error submitting order",
        }
    }
}

impl From<anyhow::Error> for SubmitError {
    fn from(err: anyhow::Error) -> Self {
        SubmitError::Internal(err)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?))
        .init();
    let cfg = Config::from_env()?;
    let db = Database::connect(&cfg.database_url).await?;
    db.migrate().await?;

    let provider =
        Provider::<Http>::try_from(cfg.rpc_url.clone())?.interval(Duration::from_millis(250));
    let chain = ChainConnector::new(provider.clone(), cfg.clone(), db.clone()).await?;

    let instruments = InstrumentRegistry::default();
    let (index_tx, _) = broadcast::channel::<marketdata::IndexPrice>(128);
    let (funding_tx, _) = broadcast::channel::<FundingBroadcast>(128);
    let funding_state = FundingState::default();
    let (liquidation_tx, _) = broadcast::channel::<LiquidationEvent>(256);
    let insurance_fund = Arc::new(RwLock::new(0i128));
    let md_symbol = std::env::var("MD_SYMBOL").unwrap_or_else(|_| "DEFAULT".into());
    let md_mode = std::env::var("MD_SOURCE")
        .unwrap_or_else(|_| "sim".into())
        .to_ascii_lowercase();
    let md_cfg = if md_mode == "binance" {
        MarketdataConfig::single(md_symbol.clone(), MarketdataMode::Binance)
    } else if md_mode == "sim" {
        let sim_start_px = std::env::var("SIM_START_PX")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(100_000_000); // 1.0 scaled
        MarketdataConfig::single(
            md_symbol.clone(),
            MarketdataMode::Simulated {
                start_price: sim_start_px,
            },
        )
    } else {
        let cfg = MassiveConfig::from_env()?;
        MarketdataConfig::single(md_symbol.clone(), MarketdataMode::Massive(cfg))
    };
    let (md_handle, _md_task) = spawn_marketdata(md_cfg).await?;
    let price_store = PriceStore::with_provider(md_handle.clone());
    {
        let price_store = price_store.clone();
        let index_tx = index_tx.clone();
        let mut sub = md_handle.subscribe_index();
        tokio::spawn(async move {
            while let Ok(px) = sub.recv().await {
                price_store.update(px.clone());
                let _ = index_tx.send(px);
            }
        });
    }
    let (book_tx, _) = broadcast::channel::<BookBroadcast>(1024);
    let (trade_tx, _) = broadcast::channel::<TradeBroadcast>(1024);
    let (user_tx, _) = broadcast::channel::<UserEvent>(2048);
    let (action_tx, action_rx) = mpsc::channel::<OnchainAction>(1024);
    let matching = MatchingEngine::new(
        db.clone(),
        trade_tx.clone(),
        book_tx.clone(),
        user_tx.clone(),
        action_tx,
    );
    chain.spawn_watchers(book_tx.clone(), trade_tx.clone(), matching.clone());
    chain.spawn_margin_poller(
        Duration::from_millis(cfg.margin_poll_interval_ms),
        user_tx.clone(),
    );
    chain.spawn_action_loop(action_rx);

    let funding_engine = FundingEngine::new(
        db.clone(),
        price_store.clone(),
        instruments.clone(),
        funding_state.clone(),
        funding_tx.clone(),
        Duration::from_secs(
            std::env::var("FUNDING_INTERVAL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3600),
        ),
    );
    funding_engine.spawn();
    let liquidation_engine = LiquidationEngine::new(
        db.clone(),
        matching.clone(),
        price_store.clone(),
        instruments.clone(),
        liquidation_tx.clone(),
        insurance_fund.clone(),
    );
    liquidation_engine.spawn(Duration::from_secs(
        std::env::var("LIQ_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5),
    ));

    let massive_cfg = MassiveConfig::from_env().ok();
    let massive_rest = massive_cfg
        .as_ref()
        .and_then(|cfg| MassiveRestClient::new(cfg).ok());

    let state = Arc::new(AppState {
        db: db.clone(),
        matching: matching.clone(),
        chain,
        instruments: instruments.clone(),
        prices: price_store.clone(),
        index_tx: index_tx.clone(),
        funding_tx: funding_tx.clone(),
        funding_state: funding_state.clone(),
        liquidation_tx: liquidation_tx.clone(),
        book_tx,
        trade_tx,
        user_tx,
        massive_rest,
    });

    let app = build_router(state.clone());
    let service = app.into_make_service();
    info!("starting exchange http on {}", cfg.http_bind);
    let listener = tokio::net::TcpListener::bind(cfg.http_bind).await?;
    axum::serve(listener, service).await?;
    Ok(())
}

#[derive(Clone)]
struct AppState {
    db: Database,
    matching: MatchingEngine,
    chain: ChainConnector,
    instruments: InstrumentRegistry,
    prices: PriceStore,
    index_tx: broadcast::Sender<marketdata::IndexPrice>,
    funding_tx: broadcast::Sender<FundingBroadcast>,
    funding_state: FundingState,
    liquidation_tx: broadcast::Sender<LiquidationEvent>,
    book_tx: broadcast::Sender<BookBroadcast>,
    trade_tx: broadcast::Sender<TradeBroadcast>,
    user_tx: broadcast::Sender<UserEvent>,
    massive_rest: Option<MassiveRestClient>,
}

static FUNDING_RUNS: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "funding_runs_total",
        "Funding settlement executions by instrument",
        &["instrument"]
    )
    .expect("metric registration")
});

static LIQUIDATIONS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    register_int_counter_vec!(
        "liquidations_total",
        "Liquidation outcomes by instrument and outcome",
        &["instrument", "outcome"]
    )
    .expect("metric registration")
});

#[allow(dead_code)]
fn _assert_state_bounds() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<AppState>();
}

fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/v1/auth/api-keys", post(create_api_key))
        .route("/v1/markets", get(list_markets))
        .route("/v1/orderbook", get(get_orderbook))
        .route("/v1/trades", get(list_trades))
        .route("/v1/orders", post(place_order))
        .route("/v1/orders", get(list_orders))
        .route("/v1/orders/open", get(list_open_orders))
        .route("/v1/orders/cancel-all", post(cancel_all_orders))
        .route("/v1/orders/:id", delete(cancel_order))
        .route("/v1/fills", get(list_fills))
        .route("/v1/account", get(account_overview))
        .route("/v1/account/overview", get(account_overview))
        .route("/v1/account/balances", get(account_balances))
        .route("/v1/account/positions", get(account_positions))
        .route("/v1/account/margin", get(account_margin))
        .route("/v1/index", get(get_index_price))
        .route("/v1/funding", get(get_funding))
        .route(
            "/v1/account/api-keys",
            get(list_api_keys).post(create_api_key_authed),
        )
        .route("/v1/account/api-keys/:id", delete(delete_api_key))
        .route("/v1/massive/reference/tickers", get(massive_reference_tickers))
        .route(
            "/v1/massive/reference/tickers/:ticker",
            get(massive_reference_ticker_details),
        )
        .route(
            "/v1/massive/reference/tickers/types",
            get(massive_reference_ticker_types),
        )
        .route("/v1/massive/related/:ticker", get(massive_related_tickers))
        .route(
            "/v1/massive/aggs/:ticker/range/:multiplier/:timespan/:from/:to",
            get(massive_historical_aggs),
        )
        .route("/v1/massive/grouped/:date", get(massive_grouped_aggs))
        .route(
            "/v1/massive/open-close/:ticker/:date",
            get(massive_daily_open_close),
        )
        .route("/ws", get(ws_handler))
        .route("/healthz", get(healthz))
        .route("/metrics", get(metrics_handler))
        .layer(Extension(state))
}

async fn metrics_handler() -> impl IntoResponse {
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    let encoder = TextEncoder::new();
    if let Err(err) = encoder.encode(&metric_families, &mut buffer) {
        error!("metrics encode failed: {err}");
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4"),
    );
    (StatusCode::OK, headers, buffer)
}

// --- Config -------------------------------------------------------------------------------------

#[derive(Clone)]
struct Config {
    database_url: String,
    rpc_url: String,
    http_bind: SocketAddr,
    options_desk: Address,
    vault: Address,
    relayer_key: Wallet<k256::ecdsa::SigningKey>,
    /// How often to poll on-chain margin balances for all users (ms).
    margin_poll_interval_ms: u64,
    /// How long to cache a margin balance lookup (ms).
    margin_cache_ms: u64,
}

impl Config {
    fn from_env() -> Result<Self> {
        let database_url = std::env::var("DATABASE_URL").context("DATABASE_URL missing")?;
        let rpc_url = std::env::var("RPC_URL").context("RPC_URL missing")?;
        let http_bind = std::env::var("HTTP_BIND")
            .unwrap_or_else(|_| "0.0.0.0:8080".into())
            .parse()
            .context("invalid HTTP_BIND")?;
        let options_desk = Address::from_str(
            &std::env::var("OPTIONS_DESK").context("OPTIONS_DESK missing (contract address)")?,
        )?;
        let vault = Address::from_str(
            &std::env::var("VAULT").context("VAULT missing (contract address)")?,
        )?;
        let relayer_key_raw =
            std::env::var("RELAYER_KEY").context("RELAYER_KEY missing (hex privkey)")?;
        let wallet: LocalWallet = relayer_key_raw
            .parse::<LocalWallet>()
            .context("invalid RELAYER_KEY")?
            .with_chain_id(
                std::env::var("CHAIN_ID")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(31337u64),
            );
        let margin_poll_interval_ms = std::env::var("MARGIN_POLL_INTERVAL_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5_000);
        let margin_cache_ms = std::env::var("MARGIN_CACHE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2_000);
        Ok(Self {
            database_url,
            rpc_url,
            http_bind,
            options_desk,
            vault,
            relayer_key: wallet,
            margin_poll_interval_ms,
            margin_cache_ms,
        })
    }
}

// --- Models -------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "TEXT")]
#[serde(rename_all = "UPPERCASE")]
enum Side {
    Buy,
    Sell,
}

impl Side {}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Side::Buy => write!(f, "BUY"),
            Side::Sell => write!(f, "SELL"),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "TEXT")]
#[serde(rename_all = "UPPERCASE")]
enum OrderType {
    Limit,
    Market,
}

impl fmt::Display for OrderType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OrderType::Limit => write!(f, "LIMIT"),
            OrderType::Market => write!(f, "MARKET"),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "TEXT")]
#[serde(rename_all = "UPPERCASE")]
enum TimeInForce {
    Gtc,
    Ioc,
    Fok,
}

impl fmt::Display for TimeInForce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TimeInForce::Gtc => write!(f, "GTC"),
            TimeInForce::Ioc => write!(f, "IOC"),
            TimeInForce::Fok => write!(f, "FOK"),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "TEXT")]
#[serde(rename_all = "UPPERCASE")]
enum OrderStatus {
    Open,
    PartiallyFilled,
    Filled,
    Canceled,
    Rejected,
}

impl fmt::Display for OrderStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OrderStatus::Open => write!(f, "OPEN"),
            OrderStatus::PartiallyFilled => write!(f, "PARTIALLY_FILLED"),
            OrderStatus::Filled => write!(f, "FILLED"),
            OrderStatus::Canceled => write!(f, "CANCELED"),
            OrderStatus::Rejected => write!(f, "REJECTED"),
        }
    }
}

fn parse_side(raw: &str) -> Result<Side> {
    match raw.to_ascii_uppercase().as_str() {
        "BUY" | "BID" => Ok(Side::Buy),
        "SELL" | "ASK" => Ok(Side::Sell),
        _ => Err(anyhow!("invalid side {raw}")),
    }
}

fn parse_order_type(raw: &str) -> Result<OrderType> {
    match raw.to_ascii_uppercase().as_str() {
        "LIMIT" => Ok(OrderType::Limit),
        "MARKET" => Ok(OrderType::Market),
        _ => Err(anyhow!("invalid order type {raw}")),
    }
}

fn parse_tif(raw: &str) -> Result<TimeInForce> {
    match raw.to_ascii_uppercase().as_str() {
        "GTC" => Ok(TimeInForce::Gtc),
        "IOC" => Ok(TimeInForce::Ioc),
        "FOK" => Ok(TimeInForce::Fok),
        _ => Err(anyhow!("invalid tif {raw}")),
    }
}

fn parse_status(raw: &str) -> Result<OrderStatus> {
    match raw.to_ascii_uppercase().as_str() {
        "OPEN" => Ok(OrderStatus::Open),
        "PARTIALLY_FILLED" => Ok(OrderStatus::PartiallyFilled),
        "FILLED" => Ok(OrderStatus::Filled),
        "CANCELED" => Ok(OrderStatus::Canceled),
        "REJECTED" => Ok(OrderStatus::Rejected),
        _ => Err(anyhow!("invalid status {raw}")),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
struct Order {
    id: uuid::Uuid,
    user_id: i64,
    option_id: String,
    side: Side,
    order_type: OrderType,
    price_x8: i64,
    size: i64,
    remaining_size: i64,
    reduce_only: bool,
    status: OrderStatus,
    time_in_force: TimeInForce,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
struct Trade {
    id: uuid::Uuid,
    taker_order_id: uuid::Uuid,
    maker_order_id: uuid::Uuid,
    option_id: String,
    price_x8: i64,
    size: i64,
    taker_side: Side,
    timestamp: DateTime<Utc>,
    taker_user_id: i64,
    maker_user_id: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
struct Series {
    option_id: String,
    underlying_symbol: String,
    expiry: DateTime<Utc>,
    strike_x8: i64,
    is_call: bool,
    status: String,
    max_payoff_x18: Option<i128>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
struct PositionSnapshot {
    user_id: i64,
    option_id: String,
    net_size: i64,
    avg_entry_x8: i64,
    realized_pnl_x8: i128,
    updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
struct BalanceSnapshot {
    user_id: i64,
    margin_x8: i128,
    updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
struct ApiKey {
    id: i64,
    user_id: i64,
    api_key: String,
    api_secret_hash: String,
    label: Option<String>,
    permissions: Vec<String>,
    created_at: DateTime<Utc>,
}

// Public-facing views to match the frontend contract.
#[derive(Debug, Clone, Serialize)]
struct OrderView {
    id: uuid::Uuid,
    #[serde(rename = "optionId")]
    option_id: String,
    side: String,
    price: f64,
    size: f64,
    filled: f64,
    status: String,
    tif: String,
    #[serde(rename = "reduceOnly")]
    reduce_only: bool,
    #[serde(rename = "createdAt")]
    created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
struct FillView {
    id: uuid::Uuid,
    #[serde(rename = "orderId")]
    order_id: uuid::Uuid,
    #[serde(rename = "optionId")]
    option_id: String,
    side: String,
    price: f64,
    size: f64,
    #[serde(rename = "ts")]
    timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
struct PositionView {
    #[serde(rename = "optionId")]
    option_id: String,
    size: f64,
    #[serde(rename = "avgPrice")]
    avg_price: f64,
    pnl: f64,
    mark: Option<f64>,
    side: String,
}

#[derive(Debug, Clone, Serialize)]
struct MarketView {
    #[serde(rename = "optionId")]
    option_id: String,
    symbol: String,
    expiry: i64,
    strike: i64,
    #[serde(rename = "isCall")]
    is_call: bool,
    underlying: String,
    bid: Option<f64>,
    ask: Option<f64>,
    last: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", content = "data")]
enum UserEventPayload {
    Order(Order),
    Trade(Trade),
    Position(PositionSnapshot),
    Balance(BalanceSnapshot),
}

fn price_to_f64(px_x8: i64) -> f64 {
    px_x8 as f64 / PRICE_SCALE
}

fn from_side(side: Side) -> String {
    match side {
        Side::Buy => "buy".into(),
        Side::Sell => "sell".into(),
    }
}

fn from_tif(tif: TimeInForce) -> String {
    match tif {
        TimeInForce::Gtc => "GTC".into(),
        TimeInForce::Ioc => "IOC".into(),
        TimeInForce::Fok => "FOK".into(),
    }
}

fn order_to_view(order: &Order) -> OrderView {
    OrderView {
        id: order.id,
        option_id: order.option_id.clone(),
        side: from_side(order.side),
        price: price_to_f64(order.price_x8),
        size: order.size as f64,
        filled: (order.size - order.remaining_size).max(0) as f64,
        status: order.status.to_string(),
        tif: from_tif(order.time_in_force),
        reduce_only: order.reduce_only,
        created_at: order.created_at,
    }
}

fn trade_to_fill_view(trade: &Trade) -> FillView {
    FillView {
        id: trade.id,
        order_id: trade.taker_order_id,
        option_id: trade.option_id.clone(),
        side: from_side(trade.taker_side),
        price: price_to_f64(trade.price_x8),
        size: trade.size as f64,
        timestamp: trade.timestamp,
    }
}

fn mid_from_book(book: &BookBroadcast) -> Option<f64> {
    match (book.bids.first(), book.asks.first()) {
        (Some((bid, _)), Some((ask, _))) => Some(price_to_f64((bid + ask) / 2)),
        (Some((bid, _)), None) => Some(price_to_f64(*bid)),
        (None, Some((ask, _))) => Some(price_to_f64(*ask)),
        _ => None,
    }
}

fn generate_api_credentials() -> (String, String, String) {
    let api_key: String = rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(24)
        .map(char::from)
        .collect();
    let api_secret: String = rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(40)
        .map(char::from)
        .collect();
    let hash = hex::encode(blake3::hash(api_secret.as_bytes()).as_bytes());
    (api_key, api_secret, hash)
}

#[derive(Debug, Clone, Serialize)]
struct UserEvent {
    user_id: i64,
    payload: UserEventPayload,
}

// --- Auth ---------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct AuthContext {
    user_id: i64,
}

async fn authenticate(db: &Database, headers: &HeaderMap) -> Result<AuthContext, StatusCode> {
    let key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let secret = headers
        .get("x-api-secret")
        .and_then(|v| v.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    match db.fetch_api_key(key, secret).await {
        Ok(api_key) => Ok(AuthContext {
            user_id: api_key.user_id,
        }),
        Err(_) => Err(StatusCode::UNAUTHORIZED),
    }
}

// --- Database -----------------------------------------------------------------------------------

#[derive(Clone)]
struct Database {
    pool: sqlx::Pool<sqlx::Postgres>,
}

impl Database {
    async fn connect(url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new().max_connections(5).connect(url).await?;
        Ok(Self { pool })
    }

    async fn migrate(&self) -> Result<()> {
        // Minimal schema creation for idempotent bootstrap.
        let ddl = r#"
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            wallet_address TEXT UNIQUE NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS api_keys (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id),
            api_key TEXT NOT NULL UNIQUE,
            api_secret_hash TEXT NOT NULL,
            label TEXT,
            permissions TEXT[] NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS label TEXT;
        CREATE TABLE IF NOT EXISTS series (
            option_id TEXT PRIMARY KEY,
            underlying_symbol TEXT NOT NULL,
            expiry TIMESTAMPTZ NOT NULL,
            strike_x8 BIGINT NOT NULL,
            is_call BOOLEAN NOT NULL,
            status TEXT NOT NULL,
            max_payoff_x18 NUMERIC
        );
        CREATE TABLE IF NOT EXISTS orders (
            id UUID PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id),
            option_id TEXT NOT NULL REFERENCES series(option_id),
            side TEXT NOT NULL,
            order_type TEXT NOT NULL,
            price_x8 BIGINT NOT NULL,
            size BIGINT NOT NULL,
            remaining_size BIGINT NOT NULL,
            reduce_only BOOLEAN NOT NULL DEFAULT FALSE,
            status TEXT NOT NULL,
            time_in_force TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        );
        ALTER TABLE orders ADD COLUMN IF NOT EXISTS reduce_only BOOLEAN NOT NULL DEFAULT FALSE;
        CREATE TABLE IF NOT EXISTS trades (
            id UUID PRIMARY KEY,
            taker_order_id UUID NOT NULL,
            maker_order_id UUID NOT NULL,
            option_id TEXT NOT NULL,
            price_x8 BIGINT NOT NULL,
            size BIGINT NOT NULL,
            taker_side TEXT NOT NULL,
            timestamp TIMESTAMPTZ NOT NULL,
            taker_user_id INTEGER NOT NULL REFERENCES users(id),
            maker_user_id INTEGER NOT NULL REFERENCES users(id)
        );
        CREATE TABLE IF NOT EXISTS positions_snapshot (
            user_id INTEGER NOT NULL REFERENCES users(id),
            option_id TEXT NOT NULL REFERENCES series(option_id),
            net_size BIGINT NOT NULL,
            avg_entry_x8 BIGINT NOT NULL,
            realized_pnl_x8 NUMERIC NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY(user_id, option_id)
        );
        CREATE TABLE IF NOT EXISTS balances_cache (
            user_id INTEGER PRIMARY KEY REFERENCES users(id),
            margin_x8 NUMERIC NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        );
        CREATE TABLE IF NOT EXISTS funding_events (
            id UUID PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id),
            option_id TEXT NOT NULL REFERENCES series(option_id),
            rate_bps BIGINT NOT NULL,
            payment_x8 BIGINT NOT NULL,
            ts TIMESTAMPTZ NOT NULL
        );
        "#;
        sqlx::query(ddl).execute(&self.pool).await?;
        Ok(())
    }

    async fn upsert_user(&self, wallet: &str) -> Result<i64> {
        let rec = sqlx::query_scalar::<_, i64>(
            "INSERT INTO users (wallet_address) VALUES ($1)
             ON CONFLICT (wallet_address) DO UPDATE SET wallet_address = EXCLUDED.wallet_address
             RETURNING id",
        )
        .bind(wallet)
        .fetch_one(&self.pool)
        .await?;
        Ok(rec)
    }

    async fn list_users(&self) -> Result<Vec<(i64, String)>> {
        let rows = sqlx::query_as::<_, (i64, String)>("SELECT id, wallet_address FROM users")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows)
    }

    async fn ping(&self) -> Result<()> {
        let _ = sqlx::query("SELECT 1").fetch_one(&self.pool).await?;
        Ok(())
    }

    async fn insert_api_key(
        &self,
        user_id: i64,
        api_key: &str,
        api_secret_hash: &str,
        label: Option<&str>,
        permissions: &[String],
    ) -> Result<ApiKey> {
        let rec = sqlx::query_as::<_, ApiKey>(
            r#"INSERT INTO api_keys (user_id, api_key, api_secret_hash, label, permissions)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, user_id, api_key, api_secret_hash, label, permissions, created_at"#,
        )
        .bind(user_id)
        .bind(api_key)
        .bind(api_secret_hash)
        .bind(label)
        .bind(&permissions[..])
        .fetch_one(&self.pool)
        .await?;
        Ok(rec)
    }

    async fn fetch_api_key(&self, api_key: &str, api_secret: &str) -> Result<ApiKey> {
        let rec = sqlx::query_as::<_, ApiKey>(
            "SELECT id, user_id, api_key, api_secret_hash, label, permissions, created_at FROM api_keys WHERE api_key = $1",
        )
        .bind(api_key)
        .fetch_one(&self.pool)
        .await?;
        let provided = hex::encode(blake3::hash(api_secret.as_bytes()).as_bytes());
        if rec.api_secret_hash == provided {
            Ok(rec)
        } else {
            Err(anyhow!("invalid secret"))
        }
    }

    async fn list_api_keys(&self, user_id: i64) -> Result<Vec<ApiKey>> {
        let rows = sqlx::query_as::<_, ApiKey>(
            "SELECT id, user_id, api_key, api_secret_hash, label, permissions, created_at FROM api_keys WHERE user_id = $1 ORDER BY created_at DESC",
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn delete_api_key(&self, user_id: i64, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM api_keys WHERE id = $1 AND user_id = $2")
            .bind(id)
            .bind(user_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn insert_series(&self, s: &Series) -> Result<()> {
        let max_payoff = s
            .max_payoff_x18
            .as_ref()
            .and_then(|v| BigDecimal::from_str(&v.to_string()).ok());
        sqlx::query(
            r#"INSERT INTO series (option_id, underlying_symbol, expiry, strike_x8, is_call, status, max_payoff_x18)
            VALUES ($1,$2,$3,$4,$5,$6,$7)
            ON CONFLICT(option_id) DO UPDATE SET
                underlying_symbol = EXCLUDED.underlying_symbol,
                expiry = EXCLUDED.expiry,
                strike_x8 = EXCLUDED.strike_x8,
                is_call = EXCLUDED.is_call,
                status = EXCLUDED.status,
                max_payoff_x18 = EXCLUDED.max_payoff_x18"#,
        )
        .bind(&s.option_id)
        .bind(&s.underlying_symbol)
        .bind(s.expiry)
        .bind(s.strike_x8)
        .bind(s.is_call)
        .bind(&s.status)
        .bind(max_payoff)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_series(&self) -> Result<Vec<Series>> {
        let rows = sqlx::query(
            "SELECT option_id, underlying_symbol, expiry, strike_x8, is_call, status, max_payoff_x18 FROM series",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Series {
                option_id: r.get("option_id"),
                underlying_symbol: r.get("underlying_symbol"),
                expiry: r.get("expiry"),
                strike_x8: r.get("strike_x8"),
                is_call: r.get("is_call"),
                status: r.get("status"),
                max_payoff_x18: r
                    .get::<Option<BigDecimal>, _>("max_payoff_x18")
                    .and_then(|d| d.to_string().parse::<i128>().ok()),
            })
            .collect())
    }

    async fn insert_order(&self, order: &Order) -> Result<()> {
        sqlx::query(
            r#"INSERT INTO orders (id,user_id,option_id,side,order_type,price_x8,size,remaining_size,reduce_only,status,time_in_force,created_at,updated_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)"#,
        )
        .bind(order.id)
        .bind(order.user_id)
        .bind(&order.option_id)
        .bind(order.side.to_string())
        .bind(order.order_type.to_string())
        .bind(order.price_x8)
        .bind(order.size)
        .bind(order.remaining_size)
        .bind(order.reduce_only)
        .bind(order.status.to_string())
        .bind(order.time_in_force.to_string())
        .bind(order.created_at)
        .bind(order.updated_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn update_order(&self, order: &Order) -> Result<()> {
        sqlx::query("UPDATE orders SET remaining_size=$2,status=$3,updated_at=$4 WHERE id=$1")
            .bind(order.id)
            .bind(order.remaining_size)
            .bind(order.status.to_string())
            .bind(order.updated_at)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn insert_trade(&self, trade: &Trade) -> Result<()> {
        sqlx::query(
            r#"INSERT INTO trades (id,taker_order_id,maker_order_id,option_id,price_x8,size,taker_side,timestamp,taker_user_id,maker_user_id)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)"#,
        )
        .bind(trade.id)
        .bind(trade.taker_order_id)
        .bind(trade.maker_order_id)
        .bind(&trade.option_id)
        .bind(trade.price_x8)
        .bind(trade.size)
        .bind(trade.taker_side.to_string())
        .bind(trade.timestamp)
        .bind(trade.taker_user_id)
        .bind(trade.maker_user_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn upsert_position(&self, pos: &PositionSnapshot) -> Result<()> {
        let realized = BigDecimal::from_str(&pos.realized_pnl_x8.to_string())
            .unwrap_or_else(|_| BigDecimal::from(0));
        sqlx::query(
            r#"INSERT INTO positions_snapshot (user_id, option_id, net_size, avg_entry_x8, realized_pnl_x8, updated_at)
            VALUES ($1,$2,$3,$4,$5,$6)
            ON CONFLICT(user_id,option_id) DO UPDATE SET
                net_size = EXCLUDED.net_size,
                avg_entry_x8 = EXCLUDED.avg_entry_x8,
                realized_pnl_x8 = EXCLUDED.realized_pnl_x8,
                updated_at = EXCLUDED.updated_at"#,
        )
        .bind(pos.user_id)
        .bind(&pos.option_id)
        .bind(pos.net_size)
        .bind(pos.avg_entry_x8)
        .bind(realized)
        .bind(pos.updated_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_positions(&self, user_id: i64) -> Result<Vec<PositionSnapshot>> {
        let rows = sqlx::query(
            "SELECT user_id, option_id, net_size, avg_entry_x8, realized_pnl_x8, updated_at FROM positions_snapshot WHERE user_id=$1",
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| PositionSnapshot {
                user_id: r.get("user_id"),
                option_id: r.get("option_id"),
                net_size: r.get("net_size"),
                avg_entry_x8: r.get("avg_entry_x8"),
                realized_pnl_x8: r
                    .get::<BigDecimal, _>("realized_pnl_x8")
                    .to_string()
                    .parse::<i128>()
                    .unwrap_or(0),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    async fn get_position(
        &self,
        user_id: i64,
        option_id: &str,
    ) -> Result<Option<PositionSnapshot>> {
        let row = sqlx::query(
            "SELECT user_id, option_id, net_size, avg_entry_x8, realized_pnl_x8, updated_at FROM positions_snapshot WHERE user_id=$1 AND option_id=$2",
        )
        .bind(user_id)
        .bind(option_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| PositionSnapshot {
            user_id: r.get("user_id"),
            option_id: r.get("option_id"),
            net_size: r.get("net_size"),
            avg_entry_x8: r.get("avg_entry_x8"),
            realized_pnl_x8: r
                .get::<BigDecimal, _>("realized_pnl_x8")
                .to_string()
                .parse::<i128>()
                .unwrap_or(0),
            updated_at: r.get("updated_at"),
        }))
    }

    async fn get_wallet(&self, user_id: i64) -> Result<String> {
        let row = sqlx::query_scalar::<_, String>("SELECT wallet_address FROM users WHERE id=$1")
            .bind(user_id)
            .fetch_one(&self.pool)
            .await?;
        Ok(row)
    }

    async fn upsert_balance(&self, user_id: i64, margin_x8: i128) -> Result<()> {
        let margin =
            BigDecimal::from_str(&margin_x8.to_string()).unwrap_or_else(|_| BigDecimal::from(0));
        sqlx::query(
            r#"INSERT INTO balances_cache (user_id, margin_x8, updated_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT(user_id) DO UPDATE SET margin_x8=EXCLUDED.margin_x8, updated_at=EXCLUDED.updated_at"#,
        )
        .bind(user_id)
        .bind(margin)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_balance(&self, user_id: i64) -> Result<Option<BalanceSnapshot>> {
        let row = sqlx::query(
            "SELECT user_id, margin_x8, updated_at FROM balances_cache WHERE user_id=$1",
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| BalanceSnapshot {
            user_id: r.get("user_id"),
            margin_x8: r
                .get::<BigDecimal, _>("margin_x8")
                .to_string()
                .parse::<i128>()
                .unwrap_or(0),
            updated_at: r.get("updated_at"),
        }))
    }

    async fn apply_balance_delta(&self, user_id: i64, delta_x8: i128) -> Result<i128> {
        let current = self
            .get_balance(user_id)
            .await?
            .map(|b| b.margin_x8)
            .unwrap_or(0);
        let new_bal = current + delta_x8;
        self.upsert_balance(user_id, new_bal).await?;
        Ok(new_bal)
    }

    async fn list_all_positions(&self) -> Result<Vec<PositionSnapshot>> {
        let rows = sqlx::query(
            "SELECT user_id, option_id, net_size, avg_entry_x8, realized_pnl_x8, updated_at FROM positions_snapshot",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| PositionSnapshot {
                user_id: r.get("user_id"),
                option_id: r.get("option_id"),
                net_size: r.get("net_size"),
                avg_entry_x8: r.get("avg_entry_x8"),
                realized_pnl_x8: r
                    .get::<BigDecimal, _>("realized_pnl_x8")
                    .to_string()
                    .parse::<i128>()
                    .unwrap_or(0),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    async fn insert_funding_event(
        &self,
        user_id: i64,
        option_id: &str,
        rate_bps: i64,
        payment_x8: i128,
        ts: DateTime<Utc>,
    ) -> Result<()> {
        sqlx::query(
            r#"INSERT INTO funding_events (id,user_id,option_id,rate_bps,payment_x8,ts)
            VALUES ($1,$2,$3,$4,$5,$6)"#,
        )
        .bind(uuid::Uuid::new_v4())
        .bind(user_id)
        .bind(option_id)
        .bind(rate_bps)
        .bind(payment_x8 as i64)
        .bind(ts)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_funding_history(
        &self,
        option_id: &str,
        limit: i64,
    ) -> Result<Vec<(DateTime<Utc>, i64)>> {
        let rows = sqlx::query(
            "SELECT ts, rate_bps FROM funding_events WHERE option_id=$1 ORDER BY ts DESC LIMIT $2",
        )
        .bind(option_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get("ts"), r.get("rate_bps")))
            .collect())
    }

    async fn last_trade_price(&self, option_id: &str) -> Result<Option<i64>> {
        let row = sqlx::query_scalar::<_, i64>(
            "SELECT price_x8 FROM trades WHERE option_id=$1 ORDER BY timestamp DESC LIMIT 1",
        )
        .bind(option_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    async fn list_trades(&self, option_id: &str, limit: i64) -> Result<Vec<Trade>> {
        let rows = sqlx::query(
            "SELECT id,taker_order_id,maker_order_id,option_id,price_x8,size,taker_side,timestamp,taker_user_id,maker_user_id
             FROM trades WHERE option_id=$1 ORDER BY timestamp DESC LIMIT $2",
        )
        .bind(option_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Trade {
                id: r.get("id"),
                taker_order_id: r.get("taker_order_id"),
                maker_order_id: r.get("maker_order_id"),
                option_id: r.get("option_id"),
                price_x8: r.get("price_x8"),
                size: r.get("size"),
                taker_side: parse_side(r.get::<String, _>("taker_side").as_str())
                    .unwrap_or(Side::Buy),
                timestamp: r.get("timestamp"),
                taker_user_id: r.get("taker_user_id"),
                maker_user_id: r.get("maker_user_id"),
            })
            .collect())
    }

    async fn list_trades_for_user(&self, user_id: i64, limit: i64) -> Result<Vec<Trade>> {
        let rows = sqlx::query(
            "SELECT id,taker_order_id,maker_order_id,option_id,price_x8,size,taker_side,timestamp,taker_user_id,maker_user_id
             FROM trades WHERE taker_user_id=$1 OR maker_user_id=$1 ORDER BY timestamp DESC LIMIT $2",
        )
        .bind(user_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Trade {
                id: r.get("id"),
                taker_order_id: r.get("taker_order_id"),
                maker_order_id: r.get("maker_order_id"),
                option_id: r.get("option_id"),
                price_x8: r.get("price_x8"),
                size: r.get("size"),
                taker_side: parse_side(r.get::<String, _>("taker_side").as_str())
                    .unwrap_or(Side::Buy),
                timestamp: r.get("timestamp"),
                taker_user_id: r.get("taker_user_id"),
                maker_user_id: r.get("maker_user_id"),
            })
            .collect())
    }

    async fn list_open_orders(&self, user_id: i64) -> Result<Vec<Order>> {
        let rows = sqlx::query(
            "SELECT id,user_id,option_id,side,order_type,price_x8,size,remaining_size,reduce_only,status,time_in_force,created_at,updated_at
             FROM orders WHERE user_id=$1 AND status IN ('OPEN','PARTIALLY_FILLED')",
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        for r in rows {
            out.push(Order {
                id: r.get("id"),
                user_id: r.get("user_id"),
                option_id: r.get("option_id"),
                side: parse_side(r.get::<String, _>("side").as_str())?,
                order_type: parse_order_type(r.get::<String, _>("order_type").as_str())?,
                price_x8: r.get("price_x8"),
                size: r.get("size"),
                remaining_size: r.get("remaining_size"),
                reduce_only: r.get("reduce_only"),
                status: parse_status(r.get::<String, _>("status").as_str())?,
                time_in_force: parse_tif(r.get::<String, _>("time_in_force").as_str())?,
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            });
        }
        Ok(out)
    }

    async fn list_orders(&self, user_id: i64, limit: i64) -> Result<Vec<Order>> {
        let rows = sqlx::query(
            "SELECT id,user_id,option_id,side,order_type,price_x8,size,remaining_size,reduce_only,status,time_in_force,created_at,updated_at
             FROM orders WHERE user_id=$1 ORDER BY created_at DESC LIMIT $2",
        )
        .bind(user_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        for r in rows {
            out.push(Order {
                id: r.get("id"),
                user_id: r.get("user_id"),
                option_id: r.get("option_id"),
                side: parse_side(r.get::<String, _>("side").as_str())?,
                order_type: parse_order_type(r.get::<String, _>("order_type").as_str())?,
                price_x8: r.get("price_x8"),
                size: r.get("size"),
                remaining_size: r.get("remaining_size"),
                reduce_only: r.get("reduce_only"),
                status: parse_status(r.get::<String, _>("status").as_str())?,
                time_in_force: parse_tif(r.get::<String, _>("time_in_force").as_str())?,
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            });
        }
        Ok(out)
    }
}

// --- Matching Engine ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct OrderEntry {
    order: Order,
}

#[derive(Debug, Default)]
struct OrderBook {
    bids: BTreeMap<i64, VecDeque<OrderEntry>>, // price -> queue, highest first
    asks: BTreeMap<i64, VecDeque<OrderEntry>>, // price -> queue, lowest first
    last_seq: u64,
}

#[derive(Debug, Clone, Serialize)]
struct BookBroadcast {
    option_id: String,
    bids: Vec<(i64, i64)>,
    asks: Vec<(i64, i64)>,
    seq: u64,
}

#[derive(Debug, Clone, Serialize)]
struct TradeBroadcast {
    trade: Trade,
}

#[derive(Debug, Clone, Serialize)]
struct FundingBroadcast {
    option_id: String,
    rate_bps: i64,
    next_ts: DateTime<Utc>,
    ts: DateTime<Utc>,
}

#[derive(Clone)]
struct MatchingEngine {
    books: Arc<RwLock<HashMap<String, Arc<RwLock<OrderBook>>>>>,
    db: Database,
    trade_tx: broadcast::Sender<TradeBroadcast>,
    book_tx: broadcast::Sender<BookBroadcast>,
    user_tx: broadcast::Sender<UserEvent>,
    action_tx: mpsc::Sender<OnchainAction>,
}

#[derive(Debug, Clone, Copy)]
struct ReduceOnlyGuard {
    pos_sign: i64,
    remaining: i64,
}

impl ReduceOnlyGuard {
    fn new(current_net: i64) -> std::result::Result<Self, SubmitError> {
        if current_net == 0 {
            return Err(SubmitError::ReduceOnlyWouldIncrease);
        }
        Ok(Self {
            pos_sign: current_net.signum(),
            remaining: current_net.abs(),
        })
    }

    fn constrain(
        &mut self,
        taker_side: Side,
        requested: i64,
    ) -> std::result::Result<Option<i64>, SubmitError> {
        let delta_sign = if taker_side == Side::Buy { 1 } else { -1 };
        if delta_sign == self.pos_sign {
            return Err(SubmitError::ReduceOnlyWouldIncrease);
        }
        if self.remaining == 0 {
            return Ok(None);
        }
        let allowed = self.remaining.min(requested);
        self.remaining -= allowed;
        Ok(Some(allowed))
    }
}

impl MatchingEngine {
    fn new(
        db: Database,
        trade_tx: broadcast::Sender<TradeBroadcast>,
        book_tx: broadcast::Sender<BookBroadcast>,
        user_tx: broadcast::Sender<UserEvent>,
        action_tx: mpsc::Sender<OnchainAction>,
    ) -> Self {
        Self {
            books: Arc::new(RwLock::new(HashMap::new())),
            db,
            trade_tx,
            book_tx,
            user_tx,
            action_tx,
        }
    }

    fn get_book(&self, option_id: &str) -> Arc<RwLock<OrderBook>> {
        let mut books = self.books.write();
        books
            .entry(option_id.to_string())
            .or_insert_with(|| Arc::new(RwLock::new(OrderBook::default())))
            .clone()
    }

    fn emit_user(&self, user_id: i64, payload: UserEventPayload) {
        let _ = self.user_tx.send(UserEvent { user_id, payload });
    }

    async fn submit(&self, mut order: Order) -> std::result::Result<Vec<Trade>, SubmitError> {
        if order.reduce_only && !matches!(order.time_in_force, TimeInForce::Ioc) {
            order.time_in_force = TimeInForce::Ioc;
        }
        let mut reduce_guard = if order.reduce_only {
            let pos = self
                .db
                .get_position(order.user_id, &order.option_id)
                .await
                .map_err(SubmitError::from)?
                .unwrap_or(PositionSnapshot {
                    user_id: order.user_id,
                    option_id: order.option_id.clone(),
                    net_size: 0,
                    avg_entry_x8: 0,
                    realized_pnl_x8: 0,
                    updated_at: Utc::now(),
                });
            let guard = ReduceOnlyGuard::new(pos.net_size)?;
            if order.remaining_size > guard.remaining {
                return Err(SubmitError::ReduceOnlyWouldIncrease);
            }
            Some(guard)
        } else {
            None
        };
        self.db
            .insert_order(&order)
            .await
            .map_err(SubmitError::from)?;
        self.emit_user(order.user_id, UserEventPayload::Order(order.clone()));
        let book = self.get_book(&order.option_id);
        let (fills, maker_updates, trades_to_persist, order) = {
            let mut book_guard = book.write();
            let mut fills = Vec::new();
            let mut maker_updates: Vec<Order> = Vec::new();
            let mut trades_to_persist: Vec<(Trade, Side)> = Vec::new();
            let mut remaining = order.remaining_size;
            let taker_side = order.side;
            let now = Utc::now();

            let matching_side = match order.side {
                Side::Buy => &mut book_guard.asks,
                Side::Sell => &mut book_guard.bids,
            };

            while remaining > 0 {
                let (candidate_price, queue) = match order.side {
                    Side::Buy => match matching_side.iter_mut().next() {
                        Some((price, queue)) => {
                            if order.order_type == OrderType::Limit && *price > order.price_x8 {
                                break;
                            }
                            (*price, queue)
                        }
                        None => break,
                    },
                    Side::Sell => match matching_side.iter_mut().next_back() {
                        Some((price, queue)) => {
                            if order.order_type == OrderType::Limit && *price < order.price_x8 {
                                break;
                            }
                            (*price, queue)
                        }
                        None => break,
                    },
                };

                if let Some(mut maker_entry) = queue.pop_front() {
                    let mut take_qty = remaining.min(maker_entry.order.remaining_size);
                    if let Some(ref mut guard) = reduce_guard {
                        match guard.constrain(order.side, take_qty)? {
                            Some(allowed) => {
                                take_qty = allowed;
                            }
                            None => {
                                queue.push_front(maker_entry);
                                break;
                            }
                        }
                    }
                    remaining -= take_qty;
                    maker_entry.order.remaining_size -= take_qty;

                    let price = if order.order_type == OrderType::Market {
                        candidate_price
                    } else {
                        order.price_x8
                    };

                    let trade = Trade {
                        id: uuid::Uuid::new_v4(),
                        taker_order_id: order.id,
                        maker_order_id: maker_entry.order.id,
                        option_id: order.option_id.clone(),
                        price_x8: price,
                        size: take_qty,
                        taker_side,
                        timestamp: now,
                        taker_user_id: order.user_id,
                        maker_user_id: maker_entry.order.user_id,
                    };

                    fills.push(trade.clone());
                    maker_entry.order.status = if maker_entry.order.remaining_size == 0 {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::PartiallyFilled
                    };
                    maker_entry.order.updated_at = now;
                    maker_updates.push(maker_entry.order.clone());
                    trades_to_persist.push((trade.clone(), maker_entry.order.side));

                    if maker_entry.order.remaining_size > 0 {
                        queue.push_front(maker_entry);
                    }
                } else {
                    break;
                }

                let prune_empty = match order.side {
                    Side::Buy => matching_side
                        .first_key_value()
                        .map(|(_, q)| q.is_empty())
                        .unwrap_or(false),
                    Side::Sell => matching_side
                        .last_key_value()
                        .map(|(_, q)| q.is_empty())
                        .unwrap_or(false),
                };
                if prune_empty {
                    matching_side.remove(&candidate_price);
                }

                if matches!(order.time_in_force, TimeInForce::Ioc | TimeInForce::Fok) {
                    break;
                }
            }

            order.remaining_size = remaining;
            order.status = match remaining {
                0 => OrderStatus::Filled,
                r if r < order.size => OrderStatus::PartiallyFilled,
                _ => match order.time_in_force {
                    TimeInForce::Ioc | TimeInForce::Fok => OrderStatus::Canceled,
                    TimeInForce::Gtc => OrderStatus::Open,
                },
            };
            order.updated_at = now;

            if order.status == OrderStatus::Open || order.status == OrderStatus::PartiallyFilled {
                let book_side = match order.side {
                    Side::Buy => &mut book_guard.bids,
                    Side::Sell => &mut book_guard.asks,
                };
                book_side
                    .entry(order.price_x8)
                    .or_default()
                    .push_back(OrderEntry {
                        order: order.clone(),
                    });
            }

            book_guard.last_seq += 1;
            self.publish_book(&order.option_id, &book_guard);
            (fills, maker_updates, trades_to_persist, order)
        };

        for upd in maker_updates.iter() {
            self.db.update_order(upd).await?;
            self.emit_user(upd.user_id, UserEventPayload::Order(upd.clone()));
        }

        self.db.update_order(&order).await?;
        self.emit_user(order.user_id, UserEventPayload::Order(order.clone()));

        for (trade, maker_side) in trades_to_persist {
            self.db.insert_trade(&trade).await?;
            self.update_positions_for_trade(&trade, maker_side).await?;
            self.emit_user(order.user_id, UserEventPayload::Trade(trade.clone()));
            self.emit_user(trade.maker_user_id, UserEventPayload::Trade(trade.clone()));
            let _ = self.trade_tx.send(TradeBroadcast {
                trade: trade.clone(),
            });
            self.enqueue_onchain(&trade).await?;
        }
        Ok(fills)
    }

    async fn cancel(&self, option_id: &str, order_id: uuid::Uuid) -> Result<OrderAckResp> {
        let book = self.get_book(option_id);
        let cancelled = {
            let mut book_guard = book.write();
            let mut cancelled: Option<Order> = None;
            for (_price, queue) in book_guard.bids.iter_mut() {
                if let Some(idx) = queue.iter().position(|o| {
                    o.order.id == order_id
                        && matches!(
                            o.order.status,
                            OrderStatus::Open | OrderStatus::PartiallyFilled
                        )
                }) {
                    let mut entry = queue.remove(idx).unwrap();
                    entry.order.status = OrderStatus::Canceled;
                    entry.order.updated_at = Utc::now();
                    book_guard.last_seq += 1;
                    self.publish_book(option_id, &book_guard);
                    cancelled = Some(entry.order.clone());
                    break;
                }
            }
            if cancelled.is_none() {
                for (_price, queue) in book_guard.asks.iter_mut() {
                    if let Some(idx) = queue.iter().position(|o| {
                        o.order.id == order_id
                            && matches!(
                                o.order.status,
                                OrderStatus::Open | OrderStatus::PartiallyFilled
                            )
                    }) {
                        let mut entry = queue.remove(idx).unwrap();
                        entry.order.status = OrderStatus::Canceled;
                        entry.order.updated_at = Utc::now();
                        book_guard.last_seq += 1;
                        self.publish_book(option_id, &book_guard);
                        cancelled = Some(entry.order.clone());
                        break;
                    }
                }
            }
            cancelled
        };

        if let Some(order) = cancelled {
            self.db.update_order(&order).await?;
            self.emit_user(order.user_id, UserEventPayload::Order(order.clone()));
            return Ok(OrderAckResp {
                order_id,
                status: order.status,
            });
        }
        Err(anyhow!("order not found"))
    }

    fn publish_book(&self, option_id: &str, book: &OrderBook) {
        let depth = 20;
        let bids = book
            .bids
            .iter()
            .rev()
            .take(depth)
            .map(|(p, q)| (*p, q.iter().map(|o| o.order.remaining_size).sum()))
            .collect::<Vec<_>>();
        let asks = book
            .asks
            .iter()
            .take(depth)
            .map(|(p, q)| (*p, q.iter().map(|o| o.order.remaining_size).sum()))
            .collect::<Vec<_>>();
        let _ = self.book_tx.send(BookBroadcast {
            option_id: option_id.to_string(),
            bids,
            asks,
            seq: book.last_seq,
        });
    }

    fn snapshot(&self, option_id: &str, depth: usize) -> Option<BookBroadcast> {
        let books = self.books.read();
        let book = books.get(option_id)?;
        let book_guard = book.read();
        let bids = book_guard
            .bids
            .iter()
            .rev()
            .take(depth)
            .map(|(p, q)| (*p, q.iter().map(|o| o.order.remaining_size).sum()))
            .collect::<Vec<_>>();
        let asks = book_guard
            .asks
            .iter()
            .take(depth)
            .map(|(p, q)| (*p, q.iter().map(|o| o.order.remaining_size).sum()))
            .collect::<Vec<_>>();
        Some(BookBroadcast {
            option_id: option_id.to_string(),
            bids,
            asks,
            seq: book_guard.last_seq,
        })
    }

    async fn enqueue_onchain(&self, trade: &Trade) -> Result<()> {
        self.action_tx
            .send(OnchainAction::Trade(trade.clone()))
            .await
            .map_err(|e| anyhow!("action queue full: {e}"))
    }

    async fn update_positions_for_trade(&self, trade: &Trade, maker_side: Side) -> Result<()> {
        self.apply_fill(
            trade.taker_user_id,
            &trade.option_id,
            trade.taker_side,
            trade.price_x8,
            trade.size,
        )
        .await?;
        self.apply_fill(
            trade.maker_user_id,
            &trade.option_id,
            maker_side,
            trade.price_x8,
            trade.size,
        )
        .await
    }

    async fn apply_fill(
        &self,
        user_id: i64,
        option_id: &str,
        side: Side,
        price: i64,
        size: i64,
    ) -> Result<()> {
        let pos = self
            .db
            .get_position(user_id, option_id)
            .await?
            .unwrap_or(PositionSnapshot {
                user_id,
                option_id: option_id.to_string(),
                net_size: 0,
                avg_entry_x8: 0,
                realized_pnl_x8: 0,
                updated_at: Utc::now(),
            });
        let mut updated = self.apply_fill_in_memory(pos, side, price, size)?;
        updated.updated_at = Utc::now();
        self.db.upsert_position(&updated).await?;
        self.emit_user(user_id, UserEventPayload::Position(updated));
        Ok(())
    }

    fn apply_fill_in_memory(
        &self,
        mut pos: PositionSnapshot,
        side: Side,
        price: i64,
        size: i64,
    ) -> Result<PositionSnapshot> {
        let delta = if matches!(side, Side::Buy) {
            size
        } else {
            -size
        };
        if pos.net_size == 0 || pos.net_size.signum() == delta.signum() {
            let new_net = pos.net_size + delta;
            let new_avg = ((pos.avg_entry_x8 as i128 * pos.net_size as i128)
                + (price as i128 * delta as i128))
                / (new_net as i128);
            pos.net_size = new_net;
            pos.avg_entry_x8 = new_avg as i64;
        } else {
            let closing = pos.net_size.abs().min(delta.abs()) as i128;
            let pnl = if pos.net_size > 0 {
                (price as i128 - pos.avg_entry_x8 as i128) * closing
            } else {
                (pos.avg_entry_x8 as i128 - price as i128) * closing
            };
            let prev_net = pos.net_size;
            pos.realized_pnl_x8 += pnl;
            pos.net_size += delta;
            if pos.net_size == 0 {
                pos.avg_entry_x8 = 0;
            } else if prev_net.signum() != pos.net_size.signum() {
                pos.avg_entry_x8 = price;
            }
        }
        Ok(pos)
    }
}

#[derive(Debug, Serialize)]
struct OrderAckResp {
    order_id: uuid::Uuid,
    status: OrderStatus,
}

#[derive(Clone, Debug)]
struct InstrumentSpec {
    symbol: String,
    tick_size: i64,
    qty_step: i64,
    min_price: i64,
    max_price: i64,
    max_position_size: i64,
    max_notional: i128,
    initial_margin_ratio: f64,
    maintenance_margin_ratio: f64,
}

#[derive(Clone)]
struct InstrumentRegistry {
    specs: HashMap<String, InstrumentSpec>,
    default: InstrumentSpec,
}

impl Default for InstrumentRegistry {
    fn default() -> Self {
        let default = InstrumentSpec {
            symbol: "DEFAULT".into(),
            tick_size: 100_000, // 0.001
            qty_step: 1,
            min_price: 100_000,            // 0.001
            max_price: 10_000_000_000_000, // 100_000
            max_position_size: 1_000_000,
            max_notional: 1_000_000_000_000_000, // 10^6 * 10^8
            initial_margin_ratio: 0.10,          // 10%
            maintenance_margin_ratio: 0.05,      // 5%
        };
        let mut specs = HashMap::new();
        specs.insert(default.symbol.clone(), default.clone());
        Self { specs, default }
    }
}

impl InstrumentRegistry {
    fn get(&self, symbol: &str) -> Option<InstrumentSpec> {
        if let Some(spec) = self.specs.get(symbol) {
            return Some(spec.clone());
        }
        let mut fallback = self.default.clone();
        fallback.symbol = symbol.to_string();
        Some(fallback)
    }

    #[allow(dead_code)]
    fn all(&self) -> Vec<InstrumentSpec> {
        self.specs.values().cloned().collect()
    }
}

#[derive(Clone)]
struct PriceStore {
    latest: Arc<RwLock<HashMap<String, marketdata::IndexPrice>>>,
    provider: Option<marketdata::MarketdataHandle>,
}

impl Default for PriceStore {
    fn default() -> Self {
        Self {
            latest: Arc::new(RwLock::new(HashMap::new())),
            provider: None,
        }
    }
}

impl PriceStore {
    fn new(provider: Option<marketdata::MarketdataHandle>) -> Self {
        Self {
            provider,
            ..Self::default()
        }
    }

    fn with_provider(provider: marketdata::MarketdataHandle) -> Self {
        Self::new(Some(provider))
    }

    fn update(&self, px: marketdata::IndexPrice) {
        let mut g = self.latest.write();
        g.insert(px.symbol.clone(), px);
    }

    fn mark_px_cached(&self, symbol: &str) -> Option<marketdata::IndexPrice> {
        self.latest.read().get(symbol).cloned()
    }

    async fn best_mark_px(&self, symbol: &str) -> Option<i64> {
        if let Some(px) = self.mark_px_cached(symbol) {
            if px.mark_px > 0 {
                return Some(px.mark_px);
            }
            if px.index_px > 0 {
                return Some(px.index_px);
            }
        }
        if let Some(provider) = &self.provider {
            if let Ok(sample) = provider.get_latest_price(symbol).await {
                let mid = if sample.bid > 0 && sample.ask > 0 {
                    (sample.bid + sample.ask) / 2
                } else {
                    sample.bid.max(sample.ask)
                };
                if mid > 0 {
                    return Some(mid);
                }
            }
        }
        None
    }
}

// --- Risk --------------------------------------------------------------------------------------

#[derive(Clone)]
struct RiskEngine {
    db: Database,
    chain: ChainConnector,
    matching: MatchingEngine,
    instruments: InstrumentRegistry,
    prices: PriceStore,
}

#[derive(Clone)]
struct FundingState {
    next_funding_time: Arc<RwLock<HashMap<String, DateTime<Utc>>>>,
    current_rate_bps: Arc<RwLock<HashMap<String, i64>>>,
}

impl Default for FundingState {
    fn default() -> Self {
        Self {
            next_funding_time: Arc::new(RwLock::new(HashMap::new())),
            current_rate_bps: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl FundingState {
    fn set(&self, option_id: &str, rate_bps: i64, next: DateTime<Utc>) {
        self.current_rate_bps
            .write()
            .insert(option_id.to_string(), rate_bps);
        self.next_funding_time
            .write()
            .insert(option_id.to_string(), next);
    }

    fn get(&self, option_id: &str) -> Option<(i64, DateTime<Utc>)> {
        let rate = self.current_rate_bps.read().get(option_id).cloned()?;
        let next = self.next_funding_time.read().get(option_id).cloned()?;
        Some((rate, next))
    }
}

#[derive(Clone)]
struct FundingEngine {
    db: Database,
    prices: PriceStore,
    instruments: InstrumentRegistry,
    funding_state: FundingState,
    funding_tx: broadcast::Sender<FundingBroadcast>,
    interval: Duration,
}

impl FundingEngine {
    fn compute_rate_bps(mark: i128, index: i128) -> i64 {
        if index == 0 {
            return 0;
        }
        ((mark - index) * 10_000 / index).clamp(-500, 500) as i64
    }

    fn compute_payment(mark: i128, size: i64, rate_bps: i64) -> i128 {
        (mark * size as i128 * rate_bps as i128) / 10_000i128
    }

    fn new(
        db: Database,
        prices: PriceStore,
        instruments: InstrumentRegistry,
        funding_state: FundingState,
        funding_tx: broadcast::Sender<FundingBroadcast>,
        interval: Duration,
    ) -> Self {
        Self {
            db,
            prices,
            instruments,
            funding_state,
            funding_tx,
            interval,
        }
    }

    fn spawn(self) {
        tokio::spawn(async move {
            let mut ticker = time::interval(self.interval);
            loop {
                ticker.tick().await;
                if let Err(err) = self.settle_once().await {
                    warn!("funding settle failed: {err}");
                }
            }
        });
    }

    async fn settle_once(&self) -> Result<()> {
        let positions = self.db.list_all_positions().await?;
        let mut grouped: HashMap<String, Vec<PositionSnapshot>> = HashMap::new();
        for p in positions {
            grouped.entry(p.option_id.clone()).or_default().push(p);
        }
        let now = Utc::now();
        for (option_id, pos_list) in grouped {
            let Some(_spec) = self.instruments.get(&option_id) else {
                continue;
            };
            let Some(px) = self.prices.mark_px_cached(&option_id) else {
                continue;
            };
            let index = px.index_px as i128;
            if index == 0 {
                continue;
            }
            let mark = px.mark_px as i128;
            let rate_bps = Self::compute_rate_bps(mark, index);
            let next_time = now + chrono::Duration::from_std(self.interval).unwrap_or_default();
            self.funding_state.set(&option_id, rate_bps, next_time);
            let broadcast = FundingBroadcast {
                option_id: option_id.clone(),
                rate_bps,
                next_ts: next_time,
                ts: now,
            };
            let _ = self.funding_tx.send(broadcast);
            let mut total_payment_x8: i128 = 0;
            let mut payer_cnt = 0usize;
            let mut receiver_cnt = 0usize;
            FUNDING_RUNS.with_label_values(&[option_id.as_str()]).inc();
            for pos in pos_list {
                if pos.net_size == 0 {
                    continue;
                }
                let payment_x8 = Self::compute_payment(mark, pos.net_size, rate_bps);
                // longs pay if rate positive
                let balance_delta = -payment_x8;
                if payment_x8 != 0 {
                    if payment_x8 > 0 {
                        payer_cnt += 1;
                    } else {
                        receiver_cnt += 1;
                    }
                }
                total_payment_x8 = total_payment_x8.saturating_add(payment_x8);
                let _ = self
                    .db
                    .apply_balance_delta(pos.user_id, balance_delta)
                    .await;
                let _ = self
                    .db
                    .insert_funding_event(pos.user_id, &option_id, rate_bps, payment_x8, now)
                    .await;
            }
            FUNDING_RUNS.with_label_values(&[option_id.as_str()]).inc();
            info!(
                option_id,
                rate_bps,
                positions = payer_cnt + receiver_cnt,
                payer_cnt,
                receiver_cnt,
                net_payment_x8 = total_payment_x8,
                "funding settled"
            );
        }
        Ok(())
    }
}

#[derive(Clone)]
struct LiquidationEngine {
    db: Database,
    matching: MatchingEngine,
    prices: PriceStore,
    instruments: InstrumentRegistry,
    liq_tx: broadcast::Sender<LiquidationEvent>,
    insurance_fund: Arc<RwLock<i128>>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum AccountHealth {
    Healthy,
    MarginCall,
    Liquidating,
    Bankrupt,
}

#[derive(Debug, Clone, Serialize)]
struct LiquidationEvent {
    user_id: i64,
    option_id: String,
    side: String,
    size: i64,
    equity_x8: i128,
    maintenance_x8: i128,
    #[serde(rename = "ts")]
    timestamp: DateTime<Utc>,
    bankruptcy: bool,
    #[serde(rename = "insuranceUsed")]
    insurance_used_x8: i128,
}

impl LiquidationEngine {
    fn maintenance_for(spec: &InstrumentSpec, mark: i128, net_size: i64) -> i128 {
        let notion = (net_size.abs() as i128) * mark;
        ((notion as f64) * spec.maintenance_margin_ratio).ceil() as i128
    }

    fn new(
        db: Database,
        matching: MatchingEngine,
        prices: PriceStore,
        instruments: InstrumentRegistry,
        liq_tx: broadcast::Sender<LiquidationEvent>,
        insurance_fund: Arc<RwLock<i128>>,
    ) -> Self {
        Self {
            db,
            matching,
            prices,
            instruments,
            liq_tx,
            insurance_fund,
        }
    }

    fn spawn(self, interval: Duration) {
        tokio::spawn(async move {
            let mut ticker = time::interval(interval);
            loop {
                ticker.tick().await;
                if let Err(err) = self.check_and_liquidate().await {
                    warn!("liquidation check failed: {err}");
                }
            }
        });
    }

    fn classify(equity: i128, maintenance: i128) -> AccountHealth {
        if equity < 0 {
            return AccountHealth::Bankrupt;
        }
        if equity < maintenance {
            return AccountHealth::Liquidating;
        }
        if equity < maintenance * 2 {
            return AccountHealth::MarginCall;
        }
        AccountHealth::Healthy
    }

    fn emit(
        &self,
        user_id: i64,
        option_id: &str,
        side: Side,
        size: i64,
        equity: i128,
        maintenance: i128,
        bankruptcy: bool,
        insurance_used_x8: i128,
    ) {
        let ev = LiquidationEvent {
            user_id,
            option_id: option_id.to_string(),
            side: from_side(side),
            size,
            equity_x8: equity,
            maintenance_x8: maintenance,
            timestamp: Utc::now(),
            bankruptcy,
            insurance_used_x8,
        };
        info!(
            user_id,
            option_id,
            side = ev.side,
            size,
            bankruptcy,
            insurance_used_x8 = ev.insurance_used_x8,
            "liquidation event"
        );
        let _ = self.liq_tx.send(ev);
        let outcome = if bankruptcy { "bankrupt" } else { "closed" };
        LIQUIDATIONS_TOTAL
            .with_label_values(&[option_id, outcome])
            .inc();
    }

    fn cover_bankruptcy(fund: &Arc<RwLock<i128>>, deficit_x8: i128) -> i128 {
        if deficit_x8 <= 0 {
            return 0;
        }
        let mut guard = fund.write();
        let coverage = deficit_x8.min(*guard);
        *guard -= coverage;
        coverage
    }

    async fn check_and_liquidate(&self) -> Result<()> {
        let positions = self.db.list_all_positions().await?;
        let mut per_user: HashMap<i64, Vec<PositionSnapshot>> = HashMap::new();
        for p in positions {
            per_user.entry(p.user_id).or_default().push(p);
        }
        for (user_id, pos_list) in per_user {
            let balance = self
                .db
                .get_balance(user_id)
                .await
                .ok()
                .flatten()
                .map(|b| b.margin_x8)
                .unwrap_or(0);
            let mut equity = balance;
            let mut maintenance = 0i128;
            for pos in &pos_list {
                if pos.net_size == 0 {
                    continue;
                }
                let Some(spec) = self.instruments.get(&pos.option_id) else {
                    continue;
                };
                let Some(px) = self.prices.mark_px_cached(&pos.option_id) else {
                    continue;
                };
                let mark = px.mark_px as i128;
                let pnl = (pos.net_size as i128) * (mark - pos.avg_entry_x8 as i128);
                equity += pnl;
                maintenance += Self::maintenance_for(&spec, mark, pos.net_size);
            }
            let health = Self::classify(equity, maintenance);
            if matches!(health, AccountHealth::Liquidating | AccountHealth::Bankrupt) {
                for pos in pos_list {
                    if pos.net_size == 0 {
                        continue;
                    }
                    let side = if pos.net_size > 0 {
                        Side::Sell
                    } else {
                        Side::Buy
                    };
                    let size = pos.net_size.abs();
                    let price = self
                        .prices
                        .mark_px_cached(&pos.option_id)
                        .map(|p| p.mark_px)
                        .unwrap_or(0)
                        .max(1);
                    let order = Order {
                        id: uuid::Uuid::new_v4(),
                        user_id,
                        option_id: pos.option_id.clone(),
                        side,
                        order_type: OrderType::Market,
                        price_x8: price,
                        size,
                        remaining_size: size,
                        reduce_only: true,
                        status: OrderStatus::Open,
                        time_in_force: TimeInForce::Ioc,
                        created_at: Utc::now(),
                        updated_at: Utc::now(),
                    };
                    if let Err(err) = self.matching.submit(order).await {
                        warn!("liquidation submission failed: {}", err.message());
                        LIQUIDATIONS_TOTAL
                            .with_label_values(&[&pos.option_id, "submit_failed"])
                            .inc();
                    } else {
                        self.emit(
                            user_id,
                            &pos.option_id,
                            side,
                            pos.net_size.abs(),
                            equity,
                            maintenance,
                            false,
                            0,
                        );
                    }
                }
                if matches!(health, AccountHealth::Bankrupt) {
                    let deficit = -equity;
                    let insurance = Self::cover_bankruptcy(&self.insurance_fund, deficit);
                    if insurance > 0 {
                        if let Err(e) = self.db.apply_balance_delta(user_id, insurance).await {
                            warn!("insurance credit failed: {e}");
                        }
                    }
                    self.emit(
                        user_id,
                        "ALL",
                        Side::Buy,
                        0,
                        equity + insurance,
                        maintenance,
                        true,
                        insurance,
                    );
                }
            }
        }
        Ok(())
    }
}

impl RiskEngine {
    fn validate_contract_rules(
        spec: &InstrumentSpec,
        price_x8: i64,
        size: i64,
        new_net: i64,
    ) -> std::result::Result<(), RiskError> {
        if size % spec.qty_step != 0 {
            return Err(RiskError::QtyStepViolation);
        }
        if price_x8 % spec.tick_size != 0 {
            return Err(RiskError::TickSizeViolation);
        }
        if price_x8 < spec.min_price || price_x8 > spec.max_price {
            return Err(RiskError::PriceBandViolation);
        }
        if new_net.abs() > spec.max_position_size {
            return Err(RiskError::PositionLimitExceeded);
        }
        let notional_after = (price_x8 as i128) * (new_net.abs() as i128);
        if notional_after > spec.max_notional {
            return Err(RiskError::NotionalLimitExceeded);
        }
        Ok(())
    }

    fn validate_margin(
        equity_x8: i128,
        unrealized_x8: i128,
        notional_after_x8: i128,
        required_short_margin_x8: i128,
        spec: &InstrumentSpec,
    ) -> std::result::Result<(), RiskError> {
        let init_margin_req = ((notional_after_x8 as f64) * spec.initial_margin_ratio).ceil()
            as i128
            + required_short_margin_x8;
        let maintenance_margin_req = ((notional_after_x8 as f64) * spec.maintenance_margin_ratio)
            .ceil() as i128
            + required_short_margin_x8;
        let equity_after = equity_x8 + unrealized_x8 - init_margin_req;
        if equity_after < 0 {
            return Err(RiskError::InsufficientMargin);
        }
        let equity_after_maint = equity_x8 + unrealized_x8 - maintenance_margin_req;
        if equity_after_maint < 0 {
            return Err(RiskError::InsufficientMargin);
        }
        Ok(())
    }

    fn required_short_margin(series: &Series, new_net: i64) -> i128 {
        if new_net < 0 {
            let abs = (-(new_net as i128)).abs();
            let max_payoff = series
                .max_payoff_x18
                .unwrap_or((series.strike_x8 as i128) * 10i128);
            (abs * max_payoff) / 10_000_000_000i128
        } else {
            0
        }
    }

    fn validate_reduce_only(pos_net: i64, side: Side, size: i64) -> Result<(), RiskError> {
        if pos_net == 0 {
            return Err(RiskError::ReduceOnlyFlat);
        }
        let delta = if side == Side::Buy { size } else { -size };
        if pos_net.signum() == delta.signum() {
            return Err(RiskError::ReduceOnlyWouldIncrease);
        }
        if delta.abs() > pos_net.abs() {
            return Err(RiskError::ReduceOnlyWouldIncrease);
        }
        Ok(())
    }

    async fn resolve_mark_price(&self, option_id: &str, limit_price: i64) -> i64 {
        if let Some(mark) = self.prices.best_mark_px(option_id).await {
            return mark;
        }
        if let Ok(Some(chain_mark)) = self.chain.mark_price(option_id).await {
            return chain_mark;
        }
        if let Some(mid) = self.matching.snapshot(option_id, 1).and_then(|b| {
            match (b.bids.first(), b.asks.first()) {
                (Some((bid, _)), Some((ask, _))) => Some((bid + ask) / 2),
                (Some((bid, _)), None) => Some(*bid),
                (None, Some((ask, _))) => Some(*ask),
                _ => None,
            }
        }) {
            return mid;
        }
        limit_price.max(1)
    }

    fn ensure_order_checks(
        spec: &InstrumentSpec,
        series: &Series,
        position: &PositionSnapshot,
        side: Side,
        size: i64,
        limit_price_x8: i64,
        mark_price_x8: i64,
        reduce_only: bool,
        equity_x8: i128,
    ) -> std::result::Result<(), RiskError> {
        let delta = if side == Side::Buy { size } else { -size };
        if reduce_only {
            Self::validate_reduce_only(position.net_size, side, size)?;
        }
        let new_net = position.net_size + delta;
        let effective_price = if limit_price_x8 > 0 {
            limit_price_x8
        } else {
            mark_price_x8
        };
        Self::validate_contract_rules(spec, effective_price, size, new_net)?;
        let unrealized =
            (position.net_size as i128) * ((mark_price_x8 - position.avg_entry_x8) as i128);
        let notional_after = (mark_price_x8 as i128) * (new_net.abs() as i128);
        let required_short_margin_x8 = Self::required_short_margin(series, new_net);
        Self::validate_margin(
            equity_x8,
            unrealized,
            notional_after,
            required_short_margin_x8,
            spec,
        )
    }

    async fn ensure_order(
        &self,
        user_id: i64,
        option_id: &str,
        side: Side,
        size: i64,
        price: i64,
        reduce_only: bool,
    ) -> std::result::Result<(), RiskError> {
        let series_list = self
            .db
            .list_series()
            .await
            .map_err(|_| RiskError::UnknownInstrument)?;
        let series = series_list
            .into_iter()
            .find(|s| s.option_id == option_id)
            .ok_or(RiskError::UnknownInstrument)?;
        if Utc::now() > series.expiry {
            return Err(RiskError::SeriesExpired);
        }
        let spec = self
            .instruments
            .get(option_id)
            .ok_or(RiskError::UnknownInstrument)?;
        let equity = self
            .chain
            .margin_balance(user_id)
            .await
            .map_err(|_| RiskError::InsufficientMargin)?;
        let pos = self
            .db
            .get_position(user_id, option_id)
            .await
            .map_err(|_| RiskError::InsufficientMargin)?
            .unwrap_or(PositionSnapshot {
                user_id,
                option_id: option_id.to_string(),
                net_size: 0,
                avg_entry_x8: 0,
                realized_pnl_x8: 0,
                updated_at: Utc::now(),
            });
        let mark_price_x8 = self.resolve_mark_price(option_id, price).await;
        Self::ensure_order_checks(
            &spec,
            &series,
            &pos,
            side,
            size,
            price,
            mark_price_x8,
            reduce_only,
            equity,
        )?;
        Ok(())
    }
}

// --- Chain Connector ---------------------------------------------------------------------------

#[derive(Clone)]
struct ChainConnector {
    desk: OptionsDesk<SignerMiddleware<Provider<Http>, Wallet<k256::ecdsa::SigningKey>>>,
    vault: CollateralVault<SignerMiddleware<Provider<Http>, Wallet<k256::ecdsa::SigningKey>>>,
    db: Database,
    margin_cache: Arc<RwLock<HashMap<i64, (i128, Instant)>>>,
    margin_cache_ttl: Duration,
}

#[derive(Debug, Clone)]
enum OnchainAction {
    Trade(Trade),
}

impl ChainConnector {
    async fn new(provider: Provider<Http>, cfg: Config, db: Database) -> Result<Self> {
        let signer = Arc::new(SignerMiddleware::new(
            provider.clone(),
            cfg.relayer_key.clone(),
        ));
        let desk = OptionsDesk::new(cfg.options_desk, signer.clone());
        let vault = CollateralVault::new(cfg.vault, signer.clone());
        Ok(Self {
            desk,
            vault,
            db,
            margin_cache: Arc::new(RwLock::new(HashMap::new())),
            margin_cache_ttl: Duration::from_millis(cfg.margin_cache_ms),
        })
    }

    fn spawn_watchers(
        &self,
        _book_tx: broadcast::Sender<BookBroadcast>,
        _trade_tx: broadcast::Sender<TradeBroadcast>,
        _matching: MatchingEngine,
    ) {
        let db = self.db.clone();
        let desk = self.desk.clone();
        tokio::spawn(async move {
            // SeriesCreated watcher
            let filter = desk.series_created_filter().from_block(0u64);
            let stream_res = filter.stream().await;
            if let Ok(mut stream) = stream_res {
                while let Some(evt) = stream.next().await {
                    match evt {
                        Ok(filter) => {
                            let strike_x18: i128 = filter.strike_x18.as_u128() as i128;
                            let series = Series {
                                option_id: filter.series_id.to_string(),
                                underlying_symbol: format!("{:?}", filter.asset),
                                expiry: DateTime::<Utc>::from_timestamp(filter.expiry as i64, 0)
                                    .unwrap_or_else(|| {
                                        DateTime::<Utc>::from_timestamp(0, 0)
                                            .expect("unix epoch timestamp is valid")
                                    }),
                                strike_x8: (strike_x18 / 10i128.pow(10)) as i64,
                                is_call: filter.is_call,
                                status: "active".into(),
                                max_payoff_x18: Some(filter.max_payoff_x18.as_u128() as i128),
                            };
                            if let Err(err) = db.insert_series(&series).await {
                                warn!("series insert failed: {err}");
                            }
                        }
                        Err(err) => warn!("series stream error: {err}"),
                    }
                }
            }
        });
    }

    fn spawn_margin_poller(&self, interval: Duration, user_tx: broadcast::Sender<UserEvent>) {
        let db = self.db.clone();
        let connector = self.clone();
        tokio::spawn(async move {
            let mut ticker = time::interval(interval);
            loop {
                ticker.tick().await;
                match db.list_users().await {
                    Ok(users) => {
                        for (user_id, _) in users {
                            match connector.margin_balance(user_id).await {
                                Ok(bal) => {
                                    let snap = BalanceSnapshot {
                                        user_id,
                                        margin_x8: bal,
                                        updated_at: Utc::now(),
                                    };
                                    if let Err(err) = db.upsert_balance(user_id, bal).await {
                                        warn!("balance cache upsert failed: {err}");
                                    }
                                    let _ = user_tx.send(UserEvent {
                                        user_id,
                                        payload: UserEventPayload::Balance(snap),
                                    });
                                }
                                Err(err) => warn!("margin poll failed for {user_id}: {err}"),
                            }
                        }
                    }
                    Err(err) => warn!("list users for poll failed: {err}"),
                }
            }
        });
    }

    fn spawn_action_loop(&self, mut rx: mpsc::Receiver<OnchainAction>) {
        let desk = self.desk.clone();
        let db = self.db.clone();
        tokio::spawn(async move {
            while let Some(action) = rx.recv().await {
                match action {
                    OnchainAction::Trade(trade) => {
                        let size_delta = if trade.taker_side == Side::Buy {
                            trade.size as i128
                        } else {
                            -(trade.size as i128)
                        };
                        let trader_addr = match db.get_wallet(trade.taker_user_id).await {
                            Ok(w) => match w.parse::<Address>() {
                                Ok(a) => a,
                                Err(_) => {
                                    warn!("invalid wallet for user {}", trade.taker_user_id);
                                    continue;
                                }
                            },
                            Err(err) => {
                                warn!("wallet lookup failed: {err}");
                                continue;
                            }
                        };
                        if let Err(err) = desk
                            .trade(
                                trader_addr,
                                U256::from_dec_str(&trade.option_id)
                                    .unwrap_or_else(|_| U256::from(0)),
                                I256::from_dec_str(&size_delta.to_string())
                                    .unwrap_or_else(|_| I256::from(0)),
                                U256::from(trade.price_x8 as u128),
                                false,
                            )
                            .send()
                            .await
                        {
                            warn!("onchain trade submit failed: {err}");
                        }
                    }
                }
            }
        });
    }

    async fn margin_balance(&self, user_id: i64) -> Result<i128> {
        {
            let cache = self.margin_cache.read();
            if let Some((bal, ts)) = cache.get(&user_id) {
                if ts.elapsed() <= self.margin_cache_ttl {
                    return Ok(*bal);
                }
            }
        }
        if let Some(db_bal) = self.db.get_balance(user_id).await.ok().flatten() {
            let mut cache = self.margin_cache.write();
            cache.insert(user_id, (db_bal.margin_x8, Instant::now()));
            return Ok(db_bal.margin_x8);
        }
        let wallet = self.db.get_wallet(user_id).await?;
        let addr = wallet
            .parse::<Address>()
            .map_err(|_| anyhow!("invalid wallet for user"))?;
        let bal = self.vault.margin_balance(addr).call().await?;
        let parsed = bal.to_string().parse::<i128>().unwrap_or(0);
        {
            let mut cache = self.margin_cache.write();
            cache.insert(user_id, (parsed, Instant::now()));
        }
        Ok(parsed)
    }

    async fn mark_price(&self, option_id: &str) -> Result<Option<i64>> {
        self.db.last_trade_price(option_id).await
    }
}

abigen!(
    OptionsDesk,
    r#"[
        event SeriesCreated(uint256 indexed seriesId, bytes32 asset, uint256 strikeX18, uint64 expiry, bool isCall, uint256 maxPayoffX18)
        function trade(address trader, uint256 seriesId, int256 sizeDelta, uint256 priceX18, bool isMaker) external returns (int256)
    ]"#;
    CollateralVault,
    r#"[
        function marginBalance(address trader) external view returns (int256)
    ]"#;
);

// --- API Handlers -----------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateKeyReq {
    wallet_address: String,
    label: Option<String>,
    permissions: Option<Vec<String>>,
}

#[derive(Serialize)]
struct CreateKeyResp {
    api_key: String,
    api_secret: String,
}

async fn create_api_key(
    Extension(state): Extension<Arc<AppState>>,
    Json(req): Json<CreateKeyReq>,
) -> impl IntoResponse {
    let perms = req
        .permissions
        .unwrap_or_else(|| vec!["read".into(), "trade".into()]);
    match do_create_api_key(&state, &req.wallet_address, req.label.as_deref(), perms).await {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => {
            error!("api key create failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "failed"})),
            )
                .into_response()
        }
    }
}

async fn do_create_api_key(
    state: &AppState,
    wallet: &str,
    label: Option<&str>,
    permissions: Vec<String>,
) -> Result<CreateKeyResp> {
    let user_id = state.db.upsert_user(wallet).await?;
    let api_key: String = rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(24)
        .map(char::from)
        .collect();
    let api_secret: String = rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(40)
        .map(char::from)
        .collect();
    let hash = hex::encode(blake3::hash(api_secret.as_bytes()).as_bytes());
    state
        .db
        .insert_api_key(user_id, &api_key, &hash, label, &permissions)
        .await?;
    info!(
        user_id,
        label = label.unwrap_or(""),
        perms = permissions.join(","),
        "api key created"
    );
    Ok(CreateKeyResp {
        api_key,
        api_secret,
    })
}

async fn list_markets(Extension(state): Extension<Arc<AppState>>) -> impl IntoResponse {
    match state.db.list_series().await {
        Ok(series) => {
            let mut out = Vec::new();
            for s in series {
                let snap = state.matching.snapshot(&s.option_id, 1);
                let bid = snap
                    .as_ref()
                    .and_then(|b| b.bids.first().map(|(p, _)| price_to_f64(*p)));
                let ask = snap
                    .as_ref()
                    .and_then(|b| b.asks.first().map(|(p, _)| price_to_f64(*p)));
                let last = state
                    .db
                    .last_trade_price(&s.option_id)
                    .await
                    .ok()
                    .flatten()
                    .map(price_to_f64);
                out.push(MarketView {
                    option_id: s.option_id.clone(),
                    symbol: format!(
                        "{} {}",
                        s.underlying_symbol,
                        if s.is_call { "C" } else { "P" }
                    ),
                    expiry: s.expiry.timestamp(),
                    strike: s.strike_x8,
                    is_call: s.is_call,
                    underlying: s.underlying_symbol.clone(),
                    bid,
                    ask,
                    last,
                });
            }
            respond_with(StatusCode::OK, Json(out))
        }
        Err(err) => {
            error!("list markets failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
struct OrderbookQuery {
    #[serde(rename = "optionId")]
    option_id: String,
    depth: Option<usize>,
}

async fn get_orderbook(
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<OrderbookQuery>,
) -> impl IntoResponse {
    let depth = q.depth.unwrap_or(10).max(1);
    if let Some(snap) = state.matching.snapshot(&q.option_id, depth) {
        #[derive(Serialize)]
        struct Level {
            price: f64,
            size: f64,
        }
        #[derive(Serialize)]
        struct BookView {
            bids: Vec<Level>,
            asks: Vec<Level>,
            seq: u64,
        }
        let bids = snap
            .bids
            .into_iter()
            .map(|(p, q)| Level {
                price: price_to_f64(p),
                size: q as f64,
            })
            .collect();
        let asks = snap
            .asks
            .into_iter()
            .map(|(p, q)| Level {
                price: price_to_f64(p),
                size: q as f64,
            })
            .collect();
        (
            StatusCode::OK,
            Json(BookView {
                bids,
                asks,
                seq: snap.seq,
            }),
        )
            .into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"book not found"})),
        )
            .into_response()
    }
}

#[derive(Deserialize)]
struct TradesQuery {
    #[serde(rename = "optionId")]
    option_id: String,
    limit: Option<i64>,
}

#[derive(Deserialize)]
struct OrdersQuery {
    limit: Option<i64>,
}

#[derive(Deserialize, Default)]
struct ReferenceTickersHttpQuery {
    ticker: Option<String>,
    #[serde(rename = "type")]
    ticker_type: Option<String>,
    market: Option<String>,
    exchange: Option<String>,
    cusip: Option<String>,
    cik: Option<String>,
    date: Option<String>,
    search: Option<String>,
    active: Option<bool>,
    #[serde(rename = "ticker.gte")]
    ticker_gte: Option<String>,
    #[serde(rename = "ticker.gt")]
    ticker_gt: Option<String>,
    #[serde(rename = "ticker.lte")]
    ticker_lte: Option<String>,
    #[serde(rename = "ticker.lt")]
    ticker_lt: Option<String>,
    order: Option<String>,
    limit: Option<u32>,
    sort: Option<String>,
}

#[derive(Deserialize, Default)]
struct TickerDetailsHttpQuery {
    date: Option<String>,
}

#[derive(Deserialize, Default)]
struct TickerTypesHttpQuery {
    asset_class: Option<String>,
    locale: Option<String>,
}

#[derive(Deserialize, Default)]
struct HistoricalAggsHttpQuery {
    adjusted: Option<bool>,
    sort: Option<String>,
    limit: Option<u32>,
}

#[derive(Deserialize, Default)]
struct GroupedAggsHttpQuery {
    adjusted: Option<bool>,
    #[serde(rename = "include_otc")]
    include_otc: Option<bool>,
}

#[derive(Deserialize, Default)]
struct DailyOpenCloseHttpQuery {
    adjusted: Option<bool>,
}

async fn list_trades(
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<TradesQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(50).min(500);
    match state.db.list_trades(&q.option_id, limit).await {
        Ok(trades) => {
            #[derive(Serialize)]
            struct TradeView {
                id: uuid::Uuid,
                #[serde(rename = "optionId")]
                option_id: String,
                side: String,
                px: f64,
                sz: f64,
                ts: DateTime<Utc>,
            }
            let mapped: Vec<TradeView> = trades
                .into_iter()
                .map(|t| TradeView {
                    id: t.id,
                    option_id: t.option_id,
                    side: from_side(t.taker_side),
                    px: price_to_f64(t.price_x8),
                    sz: t.size as f64,
                    ts: t.timestamp,
                })
                .collect();
            respond_with(StatusCode::OK, Json(mapped))
        }
        Err(err) => {
            error!("list trades failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

async fn list_orders(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<OrdersQuery>,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let limit = q.limit.unwrap_or(200).min(500);
    match state.db.list_orders(auth.user_id, limit).await {
        Ok(orders) => respond_with(StatusCode::OK, Json(orders)),
        Err(err) => {
            error!("list orders failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
struct NewOrder {
    #[serde(rename = "optionId")]
    option_id: String,
    side: String,
    #[serde(rename = "type")]
    order_type: Option<String>,
    price: Option<String>,
    size: String,
    time_in_force: Option<String>,
    #[serde(default)]
    reduce_only: Option<bool>,
}

#[derive(Serialize)]
struct PlaceOrderResp {
    order_id: uuid::Uuid,
    status: OrderStatus,
    fills: Vec<Trade>,
}

async fn place_order(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<NewOrder>,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let side = match req.side.to_ascii_lowercase().as_str() {
        "buy" => Side::Buy,
        "sell" => Side::Sell,
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("invalid side {other}")})),
            )
                .into_response()
        }
    };
    let order_type = match req
        .order_type
        .as_deref()
        .unwrap_or("limit")
        .to_ascii_lowercase()
        .as_str()
    {
        "limit" => OrderType::Limit,
        "market" => OrderType::Market,
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("invalid type {other}")})),
            )
                .into_response()
        }
    };
    let mut tif = match req
        .time_in_force
        .as_deref()
        .unwrap_or("gtc")
        .to_ascii_lowercase()
        .as_str()
    {
        "gtc" => TimeInForce::Gtc,
        "ioc" => TimeInForce::Ioc,
        "fok" => TimeInForce::Fok,
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("invalid tif {other}")})),
            )
                .into_response()
        }
    };
    if req.reduce_only.unwrap_or(false) && matches!(tif, TimeInForce::Gtc) {
        // Reduce-only orders should not rest on the book; treat as IOC to avoid future exposure increase.
        tif = TimeInForce::Ioc;
    }
    let price_x8 = req
        .price
        .as_deref()
        .unwrap_or("0")
        .parse::<f64>()
        .map(|p| (p * PRICE_SCALE) as i64)
        .unwrap_or(0);
    let size = req.size.parse::<i64>().unwrap_or(0);
    if size <= 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"size must be positive"})),
        )
            .into_response();
    }
    let order = Order {
        id: uuid::Uuid::new_v4(),
        user_id: auth.user_id,
        option_id: req.option_id.clone(),
        side,
        order_type,
        price_x8,
        size,
        remaining_size: size,
        reduce_only: req.reduce_only.unwrap_or(false),
        status: OrderStatus::Open,
        time_in_force: tif,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let order_id = order.id;
    let risk = RiskEngine {
        db: state.db.clone(),
        chain: state.chain.clone(),
        matching: state.matching.clone(),
        instruments: state.instruments.clone(),
        prices: state.prices.clone(),
    };
    if let Err(err) = risk
        .ensure_order(
            auth.user_id,
            &order.option_id,
            order.side,
            size,
            price_x8,
            order.reduce_only,
        )
        .await
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error_code": err.code(), "error": err.message()})),
        )
            .into_response();
    }
    match state.matching.submit(order).await {
        Ok(fills) => (
            StatusCode::OK,
            Json(PlaceOrderResp {
                order_id,
                status: match fills.iter().map(|f| f.size).sum::<i64>() {
                    0 => OrderStatus::Open,
                    s if s >= size => OrderStatus::Filled,
                    _ => OrderStatus::PartiallyFilled,
                },
                fills,
            }),
        )
            .into_response(),
        Err(SubmitError::ReduceOnlyWouldIncrease) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error_code": SubmitError::ReduceOnlyWouldIncrease.code(),
                "error": SubmitError::ReduceOnlyWouldIncrease.message()
            })),
        )
            .into_response(),
        Err(SubmitError::Internal(err)) => {
            error!("submit failed: {err:?}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"submit_failed"})),
            )
                .into_response()
        }
    }
}

async fn cancel_order(
    Path(id): Path<uuid::Uuid>,
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let open_orders = match state.db.list_open_orders(auth.user_id).await {
        Ok(o) => o,
        Err(err) => {
            error!("list open failed: {err}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response();
        }
    };
    if let Some(order) = open_orders.into_iter().find(|o| o.id == id) {
        match state.matching.cancel(&order.option_id, order.id).await {
            Ok(ack) => respond_with(StatusCode::OK, Json(ack)),
            Err(err) => (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("{err}")})),
            )
                .into_response(),
        }
    } else {
        respond_with(StatusCode::NOT_FOUND, Json(json!({"error":"not_found"})))
    }
}

async fn list_open_orders(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    match state.db.list_open_orders(auth.user_id).await {
        Ok(orders) => {
            let mapped: Vec<OrderView> = orders.into_iter().map(|o| order_to_view(&o)).collect();
            respond_with(StatusCode::OK, Json(mapped))
        }
        Err(err) => {
            error!("list open failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
struct CancelAllQuery {
    #[serde(rename = "optionId")]
    option_id: Option<String>,
}

async fn cancel_all_orders(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<CancelAllQuery>,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let open_orders = match state.db.list_open_orders(auth.user_id).await {
        Ok(o) => o,
        Err(err) => {
            error!("list open failed: {err}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response();
        }
    };
    let mut cancelled = Vec::new();
    for order in open_orders {
        if let Some(ref opt) = q.option_id {
            if &order.option_id != opt {
                continue;
            }
        }
        match state.matching.cancel(&order.option_id, order.id).await {
            Ok(_) => cancelled.push(order.id),
            Err(err) => warn!("cancel failed for {}: {err}", order.id),
        }
    }
    respond_with(StatusCode::OK, Json(json!({ "cancelled": cancelled })))
}

async fn list_fills(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    match state.db.list_trades_for_user(auth.user_id, 200).await {
        Ok(trades) => {
            let fills: Vec<FillView> = trades.iter().map(trade_to_fill_view).collect();
            respond_with(StatusCode::OK, Json(fills))
        }
        Err(err) => {
            error!("list fills failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

async fn build_positions(
    state: &AppState,
    user_id: i64,
    series: &[Series],
) -> (Vec<PositionView>, i128) {
    let positions_raw = state.db.get_positions(user_id).await.unwrap_or_default();
    let mut init_req: i128 = 0;
    let mut positions = Vec::new();
    for pos in positions_raw {
        if pos.net_size < 0 {
            if let Some(s) = series.iter().find(|s| s.option_id == pos.option_id) {
                let max_payoff = s.max_payoff_x18.unwrap_or((s.strike_x8 as i128) * 10i128);
                init_req += (-(pos.net_size as i128)) * max_payoff / 10_000_000_000i128;
            }
        }
        let book_mark = state
            .matching
            .snapshot(&pos.option_id, 1)
            .and_then(|b| mid_from_book(&b));
        let mark = state
            .chain
            .mark_price(&pos.option_id)
            .await
            .ok()
            .flatten()
            .map(price_to_f64)
            .or(book_mark);
        let avg = price_to_f64(pos.avg_entry_x8);
        let size_f = pos.net_size as f64;
        let pnl_realized = pos.realized_pnl_x8 as f64 / PRICE_SCALE;
        let unrealized = match mark {
            Some(m) => (m - avg) * size_f,
            None => 0.0,
        };
        positions.push(PositionView {
            option_id: pos.option_id.clone(),
            size: size_f,
            avg_price: avg,
            pnl: pnl_realized + unrealized,
            mark,
            side: if size_f >= 0.0 {
                "long".into()
            } else {
                "short".into()
            },
        });
    }
    (positions, init_req)
}

async fn account_overview(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let equity_x8 = state.chain.margin_balance(auth.user_id).await.unwrap_or(0);
    let series = state.db.list_series().await.unwrap_or_default();
    let (positions, init_req) = build_positions(&state, auth.user_id, &series).await;
    let margin_used = init_req as f64 / PRICE_SCALE;
    let equity = equity_x8 as f64 / PRICE_SCALE;
    let free = equity - margin_used;
    let orders = state
        .db
        .list_open_orders(auth.user_id)
        .await
        .unwrap_or_default();
    let fills = state
        .db
        .list_trades_for_user(auth.user_id, 100)
        .await
        .unwrap_or_default();
    let order_views: Vec<OrderView> = orders.iter().map(order_to_view).collect();
    let fill_views: Vec<FillView> = fills.iter().map(trade_to_fill_view).collect();
    (
        StatusCode::OK,
        Json(json!({
            "equity": equity,
            "freeCollateral": free,
            "marginUsed": margin_used,
            "maintenanceMargin": margin_used,
            "positions": positions,
            "orders": order_views,
            "fills": fill_views,
        })),
    )
        .into_response()
}

async fn account_balances(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    match state.chain.margin_balance(auth.user_id).await {
        Ok(bal) => {
            let _ = state.db.upsert_balance(auth.user_id, bal).await;
    respond_with(StatusCode::OK, Json(json!({"equity_x8": bal})))
        }
        Err(err) => {
            warn!("balance fetch failed, falling back to cache: {err}");
            if let Ok(Some(cached)) = state.db.get_balance(auth.user_id).await {
                return (
                    StatusCode::OK,
                    Json(json!({"equity_x8": cached.margin_x8, "cached_at": cached.updated_at})),
                )
                    .into_response();
            }
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

async fn account_positions(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let series = state.db.list_series().await.unwrap_or_default();
    let (positions, _) = build_positions(&state, auth.user_id, &series).await;
    respond_with(StatusCode::OK, Json(positions))
}

async fn account_margin(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let equity = state.chain.margin_balance(auth.user_id).await.unwrap_or(0);
    let positions = state
        .db
        .get_positions(auth.user_id)
        .await
        .unwrap_or_default();
    let series = state.db.list_series().await.unwrap_or_default();
    let mut init_req: i128 = 0;
    for pos in positions {
        if pos.net_size < 0 {
            if let Some(s) = series.iter().find(|s| s.option_id == pos.option_id) {
                let max_payoff = s.max_payoff_x18.unwrap_or((s.strike_x8 as i128) * 10i128);
                init_req += (-(pos.net_size as i128)) * max_payoff / 10_000_000_000i128;
            }
        }
    }
    respond_with(StatusCode::OK, Json(json!({"equity_x8": equity, "initial_requirement_x8": init_req, "maintenance_requirement_x8": init_req})))
}

#[derive(Deserialize)]
struct CreateAuthedKeyReq {
    label: Option<String>,
    permissions: Option<Vec<String>>,
}

#[derive(Serialize)]
struct ApiKeyListItem {
    id: i64,
    #[serde(rename = "apiKey")]
    api_key: String,
    label: Option<String>,
    #[serde(rename = "createdAt")]
    created_at: DateTime<Utc>,
}

async fn create_api_key_authed(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<CreateAuthedKeyReq>,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    let perms = body
        .permissions
        .unwrap_or_else(|| vec!["read".into(), "trade".into()]);
    let (api_key, api_secret, hash) = generate_api_credentials();
    match state
        .db
        .insert_api_key(auth.user_id, &api_key, &hash, body.label.as_deref(), &perms)
        .await
    {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({ "apiKey": api_key, "apiSecret": api_secret })),
        )
            .into_response(),
        Err(err) => {
            error!("api key create authed failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
struct IndexQuery {
    #[serde(rename = "optionId")]
    option_id: String,
}

#[derive(Serialize)]
struct IndexView {
    #[serde(rename = "optionId")]
    option_id: String,
    #[serde(rename = "indexPx")]
    index_px: f64,
    #[serde(rename = "markPx")]
    mark_px: f64,
    #[serde(rename = "ts")]
    ts: u64,
}

async fn get_index_price(
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<IndexQuery>,
) -> impl IntoResponse {
    if let Some(px) = state.prices.mark_px_cached(&q.option_id) {
        return (
            StatusCode::OK,
            Json(IndexView {
                option_id: q.option_id.clone(),
                index_px: price_to_f64(px.index_px),
                mark_px: price_to_f64(px.mark_px),
                ts: px.ts_ns,
            }),
        )
            .into_response();
    }
    (
        StatusCode::NOT_FOUND,
        Json(json!({"error":"index_not_available"})),
    )
        .into_response()
}

#[derive(Deserialize)]
struct FundingQuery {
    #[serde(rename = "optionId")]
    option_id: String,
    #[serde(default)]
    limit: Option<i64>,
}

#[derive(Serialize)]
struct FundingView {
    #[serde(rename = "optionId")]
    option_id: String,
    #[serde(rename = "rateBps")]
    rate_bps: i64,
    #[serde(rename = "nextTs")]
    next_ts: DateTime<Utc>,
    #[serde(rename = "history")]
    history: Vec<(DateTime<Utc>, i64)>,
}

async fn get_funding(
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<FundingQuery>,
) -> impl IntoResponse {
    if let Some((rate, next)) = state.funding_state.get(&q.option_id) {
        let hist = state
            .db
            .list_funding_history(&q.option_id, q.limit.unwrap_or(50))
            .await
            .unwrap_or_default();
        return (
            StatusCode::OK,
            Json(FundingView {
                option_id: q.option_id.clone(),
                rate_bps: rate,
                next_ts: next,
                history: hist,
            }),
        )
            .into_response();
    }
    (
        StatusCode::NOT_FOUND,
        Json(json!({"error":"funding_not_available"})),
    )
        .into_response()
}

async fn list_api_keys(
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    match state.db.list_api_keys(auth.user_id).await {
        Ok(keys) => {
            let items: Vec<ApiKeyListItem> = keys
                .into_iter()
                .map(|k| ApiKeyListItem {
                    id: k.id,
                    api_key: k.api_key,
                    label: k.label,
                    created_at: k.created_at,
                })
                .collect();
            respond_with(StatusCode::OK, Json(items))
        }
        Err(err) => {
            error!("list api keys failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

async fn delete_api_key(
    Path(id): Path<i64>,
    Extension(state): Extension<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = match authenticate(&state.db, &headers).await {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            )
                .into_response()
        }
    };
    match state.db.delete_api_key(auth.user_id, id).await {
        Ok(_) => {
            info!(user_id = auth.user_id, key_id = id, "api key deleted");
            respond_with(StatusCode::OK, Json(json!({"ok":true})))
        }
        Err(err) => {
            error!("delete api key failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"failed"})),
            )
                .into_response()
        }
    }
}

fn massive_client(state: &AppState) -> Result<MassiveRestClient, axum::response::Response> {
    state
        .massive_rest
        .clone()
        .ok_or_else(|| {
            respond_with(
                StatusCode::FAILED_DEPENDENCY,
                Json(json!({"error": "massive_config_missing"})),
            )
        })
}

fn rest_error_response(err: RestError) -> axum::response::Response {
    match err {
        RestError::HttpStatus { status, message } => {
            let status = StatusCode::from_u16(status.as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            respond_with(status, Json(json!({"error": message})))
        }
        RestError::RateLimited { retry_after } => {
            let mut resp = respond_with(
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({"error": "rate_limited", "retry_after_secs": retry_after.map(|d| d.as_secs())})),
            );
            if let Some(ra) = retry_after {
                if let Ok(val) = HeaderValue::from_str(&ra.as_secs().to_string()) {
                    resp.headers_mut()
                        .insert(axum::http::header::RETRY_AFTER, val);
                }
            }
            resp
        }
        RestError::Transport(e) => respond_with(
            StatusCode::BAD_GATEWAY,
            Json(json!({"error": "transport", "detail": e.to_string()})),
        ),
        RestError::Decode(e) => respond_with(
            StatusCode::BAD_GATEWAY,
            Json(json!({"error": "decode_failed", "detail": e.to_string()})),
        ),
    }
}

async fn massive_reference_tickers(
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<ReferenceTickersHttpQuery>,
) -> impl IntoResponse {
    let client = match massive_client(&state) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let req = ReferenceTickersRequest {
        ticker: q.ticker,
        ticker_type: q.ticker_type,
        market: q.market,
        exchange: q.exchange,
        cusip: q.cusip,
        cik: q.cik,
        date: q.date,
        search: q.search,
        active: q.active,
        ticker_gte: q.ticker_gte,
        ticker_gt: q.ticker_gt,
        ticker_lte: q.ticker_lte,
        ticker_lt: q.ticker_lt,
        order: q.order,
        limit: q.limit,
        sort: q.sort,
    };
    match client.reference_tickers(req).await {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => rest_error_response(err),
    }
}

async fn massive_reference_ticker_details(
    Path(ticker): Path<String>,
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<TickerDetailsHttpQuery>,
) -> impl IntoResponse {
    let client = match massive_client(&state) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let req = ReferenceTickerDetailsRequest { date: q.date };
    match client.reference_ticker_details(&ticker, req).await {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => rest_error_response(err),
    }
}

async fn massive_reference_ticker_types(
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<TickerTypesHttpQuery>,
) -> impl IntoResponse {
    let client = match massive_client(&state) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let req = ReferenceTickerTypesRequest {
        asset_class: q.asset_class,
        locale: q.locale,
    };
    match client.reference_ticker_types(req).await {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => rest_error_response(err),
    }
}

async fn massive_related_tickers(
    Path(ticker): Path<String>,
    Extension(state): Extension<Arc<AppState>>,
) -> impl IntoResponse {
    let client = match massive_client(&state) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    match client.related_tickers(&ticker).await {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => rest_error_response(err),
    }
}

async fn massive_historical_aggs(
    Path((ticker, multiplier, timespan, from, to)): Path<(String, u32, String, String, String)>,
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<HistoricalAggsHttpQuery>,
) -> impl IntoResponse {
    let client = match massive_client(&state) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let params = HistoricalAggsParams {
        adjusted: q.adjusted,
        sort: q.sort,
        limit: q.limit,
    };
    match client
        .historical_aggs_with(&ticker, multiplier, &timespan, &from, &to, params)
        .await
    {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => rest_error_response(err),
    }
}

async fn massive_grouped_aggs(
    Path(date): Path<String>,
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<GroupedAggsHttpQuery>,
) -> impl IntoResponse {
    let client = match massive_client(&state) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let params = GroupedAggsParams {
        adjusted: q.adjusted,
        include_otc: q.include_otc,
    };
    match client.grouped_aggs_with(&date, params).await {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => rest_error_response(err),
    }
}

async fn massive_daily_open_close(
    Path((ticker, date)): Path<(String, String)>,
    Extension(state): Extension<Arc<AppState>>,
    Query(q): Query<DailyOpenCloseHttpQuery>,
) -> impl IntoResponse {
    let client = match massive_client(&state) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let params = DailyOpenCloseParams {
        adjusted: q.adjusted,
    };
    match client.daily_open_close(&ticker, &date, params).await {
        Ok(resp) => respond_with(StatusCode::OK, Json(resp)),
        Err(err) => rest_error_response(err),
    }
}

async fn healthz(Extension(state): Extension<Arc<AppState>>) -> impl IntoResponse {
    match state.db.ping().await {
        Ok(_) => respond_with(StatusCode::OK, "ok"),
        Err(err) => {
            error!("healthz failed: {err}");
            respond_with(StatusCode::SERVICE_UNAVAILABLE, "unhealthy")
        }
    }
}

// --- WebSocket ---------------------------------------------------------------------------------

#[derive(Deserialize)]
struct WsQuery {
    channel: Option<String>,
    channels: Option<String>,
    option_id: Option<String>,
    api_key: Option<String>,
    api_secret: Option<String>,
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(q): Query<WsQuery>,
    Extension(state): Extension<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_ws(socket, q, state))
}

async fn handle_ws(stream: WebSocket, q: WsQuery, state: Arc<AppState>) {
    let mut channels: Vec<String> = Vec::new();
    if let Some(list) = q.channels.as_deref() {
        channels.extend(
            list.split(',')
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string()),
        );
    }
    if channels.is_empty() {
        if let Some(single) = q.channel.clone() {
            channels.push(single);
        }
    }
    if channels.is_empty() {
        return;
    }

    let book_filters: HashSet<String> = channels
        .iter()
        .filter_map(|c| c.strip_prefix("book.").map(|v| v.to_string()))
        .collect();
    let trade_filters: HashSet<String> = channels
        .iter()
        .filter_map(|c| c.strip_prefix("trades.").map(|v| v.to_string()))
        .collect();
    let ticker_filters: HashSet<String> = channels
        .iter()
        .filter_map(|c| c.strip_prefix("ticker.").map(|v| v.to_string()))
        .collect();
    let funding_filters: HashSet<String> = channels
        .iter()
        .filter_map(|c| c.strip_prefix("funding.").map(|v| v.to_string()))
        .collect();
    let liquidation_filters: HashSet<String> = channels
        .iter()
        .filter_map(|c| c.strip_prefix("liquidations.").map(|v| v.to_string()))
        .collect();
    let wants_funding = !funding_filters.is_empty() || channels.iter().any(|c| c == "funding");
    let wants_liquidations =
        !liquidation_filters.is_empty() || channels.iter().any(|c| c == "liquidations");
    let index_filters: HashSet<String> = channels
        .iter()
        .filter_map(|c| c.strip_prefix("index.").map(|v| v.to_string()))
        .collect();
    let wants_index_channel = !index_filters.is_empty() || channels.iter().any(|c| c == "index");
    let wants_user_orders = channels.iter().any(|c| c == "user.orders");
    let wants_user_fills = channels.iter().any(|c| c == "user.fills");

    let needs_user = wants_user_fills || wants_user_orders;
    let user_auth = if needs_user {
        match (q.api_key.as_deref(), q.api_secret.as_deref()) {
            (Some(k), Some(s)) => match state.db.fetch_api_key(k, s).await {
                Ok(a) => Some(a),
                Err(_) => None,
            },
            _ => None,
        }
    } else {
        None
    };
    if needs_user && user_auth.is_none() {
        return;
    }

    let subscribe_book = !book_filters.is_empty() || q.option_id.is_some();
    let subscribe_trades =
        !trade_filters.is_empty() || !ticker_filters.is_empty() || q.option_id.is_some();
    let subscribe_index = wants_index_channel || q.option_id.is_some();
    let subscribe_funding = wants_funding || q.option_id.is_some();
    let subscribe_liquidations = wants_liquidations || q.option_id.is_some();

    let (mut tx, mut rx) = stream.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();

    if subscribe_book {
        let mut sub = state.book_tx.subscribe();
        let filters = book_filters.clone();
        let fallback = q.option_id.clone();
        let out = out_tx.clone();
        tokio::spawn(async move {
            while let Ok(book) = sub.recv().await {
                if let Some(ref opt) = fallback {
                    if &book.option_id != opt {
                        continue;
                    }
                }
                if !filters.is_empty() && !filters.contains(&book.option_id) {
                    continue;
                }
                #[derive(Serialize)]
                struct Level {
                    price: f64,
                    size: f64,
                }
                let bids: Vec<Level> = book
                    .bids
                    .iter()
                    .map(|(p, q)| Level {
                        price: price_to_f64(*p),
                        size: *q as f64,
                    })
                    .collect();
                let asks: Vec<Level> = book
                    .asks
                    .iter()
                    .map(|(p, q)| Level {
                        price: price_to_f64(*p),
                        size: *q as f64,
                    })
                    .collect();
                let payload = json!({
                    "channel": format!("book.{}", book.option_id),
                    "book": { "bids": bids, "asks": asks, "seq": book.seq }
                });
                let _ = out.send(Message::Text(payload.to_string()));
            }
        });
    }

    if subscribe_trades {
        let mut sub = state.trade_tx.subscribe();
        let trades = trade_filters.clone();
        let tickers = ticker_filters.clone();
        let fallback = q.option_id.clone();
        let out = out_tx.clone();
        tokio::spawn(async move {
            while let Ok(evt) = sub.recv().await {
                let opt = evt.trade.option_id.clone();
                if let Some(ref o) = fallback {
                    if o != &opt {
                        continue;
                    }
                }
                if !trades.is_empty() && !trades.contains(&opt) && !tickers.contains(&opt) {
                    continue;
                }
                if trades.is_empty() || trades.contains(&opt) || fallback.is_some() {
                    let opt_trade = opt.clone();
                    let trade_msg = json!({
                        "channel": format!("trades.{}", opt_trade),
                        "trade": {
                            "id": evt.trade.id,
                            "optionId": opt_trade.clone(),
                            "side": from_side(evt.trade.taker_side),
                            "price": price_to_f64(evt.trade.price_x8),
                            "size": evt.trade.size,
                            "ts": evt.trade.timestamp,
                        }
                    });
                    let _ = out.send(Message::Text(trade_msg.to_string()));
                }
                if tickers.is_empty() || tickers.contains(&opt) || fallback.is_some() {
                    let opt_ticker = opt.clone();
                    let ticker_msg = json!({
                        "channel": format!("ticker.{}", opt_ticker),
                        "ticker": {
                            "last": price_to_f64(evt.trade.price_x8),
                            "optionId": opt_ticker,
                            "ts": evt.trade.timestamp,
                        }
                    });
                    let _ = out.send(Message::Text(ticker_msg.to_string()));
                }
            }
        });
    }

    if subscribe_index {
        let mut sub = state.index_tx.subscribe();
        let filters = index_filters.clone();
        let fallback = q.option_id.clone();
        let out = out_tx.clone();
        tokio::spawn(async move {
            while let Ok(px) = sub.recv().await {
                if let Some(ref opt) = fallback {
                    if &px.symbol != opt {
                        continue;
                    }
                }
                if !filters.is_empty() && !filters.contains(&px.symbol) {
                    continue;
                }
                let payload = json!({
                    "channel": format!("index.{}", px.symbol),
                    "index": {
                        "indexPx": price_to_f64(px.index_px),
                        "markPx": price_to_f64(px.mark_px),
                        "ts": px.ts_ns,
                    }
                });
                let _ = out.send(Message::Text(payload.to_string()));
            }
        });
    }

    if subscribe_funding {
        let mut sub = state.funding_tx.subscribe();
        let filters = funding_filters.clone();
        let fallback = q.option_id.clone();
        let out = out_tx.clone();
        tokio::spawn(async move {
            while let Ok(ev) = sub.recv().await {
                if let Some(ref opt) = fallback {
                    if &ev.option_id != opt {
                        continue;
                    }
                }
                if !filters.is_empty() && !filters.contains(&ev.option_id) {
                    continue;
                }
                let payload = json!({
                    "channel": format!("funding.{}", ev.option_id),
                    "funding": {
                        "rateBps": ev.rate_bps,
                        "nextTs": ev.next_ts,
                        "ts": ev.ts,
                        "optionId": ev.option_id,
                    }
                });
                let _ = out.send(Message::Text(payload.to_string()));
            }
        });
    }

    if subscribe_liquidations {
        let mut sub = state.liquidation_tx.subscribe();
        let filters = liquidation_filters.clone();
        let fallback = q.option_id.clone();
        let out = out_tx.clone();
        tokio::spawn(async move {
            while let Ok(ev) = sub.recv().await {
                if let Some(ref opt) = fallback {
                    if &ev.option_id != opt && ev.option_id != "ALL" {
                        continue;
                    }
                }
                if !filters.is_empty() && !filters.contains(&ev.option_id) {
                    continue;
                }
                let payload = json!({
                    "channel": format!("liquidations.{}", ev.option_id),
                    "liquidation": ev,
                });
                let _ = out.send(Message::Text(payload.to_string()));
            }
        });
    }

    if needs_user {
        let mut sub = state.user_tx.subscribe();
        let out = out_tx.clone();
        let user_id = user_auth.unwrap().user_id;
        tokio::spawn(async move {
            while let Ok(evt) = sub.recv().await {
                if evt.user_id != user_id {
                    continue;
                }
                match evt.payload {
                    UserEventPayload::Order(o) if wants_user_orders => {
                        let payload = json!({
                            "channel": "user.orders",
                            "order": order_to_view(&o)
                        });
                        let _ = out.send(Message::Text(payload.to_string()));
                    }
                    UserEventPayload::Trade(t) if wants_user_fills => {
                        let payload = json!({
                            "channel": "user.fills",
                            "fill": trade_to_fill_view(&t)
                        });
                        let _ = out.send(Message::Text(payload.to_string()));
                    }
                    _ => {}
                }
            }
        });
    }

    loop {
        tokio::select! {
            Some(msg) = out_rx.recv() => {
                if tx.send(msg).await.is_err() {
                    break;
                }
            }
            _ = rx.next() => {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_apply_fill_long_to_flat() {
        let db = Database {
            pool: PgPoolOptions::new()
                .max_connections(1)
                .connect_lazy("postgres://user:pass@localhost/db")
                .expect("lazy connect"),
        };
        let (trade_tx, _) = broadcast::channel(1);
        let (book_tx, _) = broadcast::channel(1);
        let (user_tx, _) = broadcast::channel(1);
        let (action_tx, _rx) = mpsc::channel(1);
        let matcher = MatchingEngine::new(db, trade_tx, book_tx, user_tx, action_tx);
        let pos = PositionSnapshot {
            user_id: 1,
            option_id: "1".into(),
            net_size: 10,
            avg_entry_x8: 100,
            realized_pnl_x8: 0,
            updated_at: Utc::now(),
        };
        // validate helper logic independently of DB
        let mut updated = matcher
            .apply_fill_in_memory(pos.clone(), Side::Sell, 110, 10)
            .expect("apply");
        assert_eq!(updated.net_size, 0);
        assert_eq!(updated.realized_pnl_x8, (110 - 100) as i128 * 10);

        updated = matcher
            .apply_fill_in_memory(pos.clone(), Side::Sell, 90, 5)
            .expect("apply");
        assert_eq!(updated.net_size, 5);
        assert_eq!(updated.avg_entry_x8, 100);
        assert_eq!(updated.realized_pnl_x8, (90 - 100) as i128 * 5);
    }

    #[test]
    fn reduce_only_accepts_closing() {
        assert!(matches!(
            RiskEngine::validate_reduce_only(10, Side::Sell, 5),
            Ok(())
        ));
        assert!(matches!(
            RiskEngine::validate_reduce_only(-10, Side::Buy, 10),
            Ok(())
        ));
    }

    #[test]
    fn reduce_only_rejects_flat() {
        assert!(matches!(
            RiskEngine::validate_reduce_only(0, Side::Sell, 1),
            Err(RiskError::ReduceOnlyFlat)
        ));
    }

    #[test]
    fn reduce_only_rejects_increase_or_flip() {
        assert!(matches!(
            RiskEngine::validate_reduce_only(5, Side::Buy, 1),
            Err(RiskError::ReduceOnlyWouldIncrease)
        ));
        assert!(matches!(
            RiskEngine::validate_reduce_only(5, Side::Sell, 10),
            Err(RiskError::ReduceOnlyWouldIncrease)
        ));
    }

    #[test]
    fn reduce_only_guard_enforces_current_position() {
        let mut guard = ReduceOnlyGuard::new(10).expect("guard");
        // closing part of a long with sells is allowed and capped.
        assert_eq!(guard.constrain(Side::Sell, 5).unwrap(), Some(5));
        assert_eq!(guard.constrain(Side::Sell, 10).unwrap(), Some(5));
        assert_eq!(guard.constrain(Side::Sell, 1).unwrap(), None);
    }

    #[test]
    fn reduce_only_guard_rejects_flat_or_wrong_direction() {
        assert!(matches!(
            ReduceOnlyGuard::new(0),
            Err(SubmitError::ReduceOnlyWouldIncrease)
        ));
        let mut guard = ReduceOnlyGuard::new(-5).expect("guard");
        assert!(matches!(
            guard.constrain(Side::Sell, 1),
            Err(SubmitError::ReduceOnlyWouldIncrease)
        ));
    }

    fn default_spec(symbol: &str) -> InstrumentSpec {
        InstrumentRegistry::default().get(symbol).unwrap()
    }

    fn future_series(symbol: &str) -> Series {
        Series {
            option_id: symbol.into(),
            underlying_symbol: "BTC".into(),
            expiry: Utc::now() + chrono::Duration::days(1),
            strike_x8: 100_000_000,
            is_call: true,
            status: "active".into(),
            max_payoff_x18: Some(1_000_000_000_000_000_000),
        }
    }

    fn flat_position(symbol: &str) -> PositionSnapshot {
        PositionSnapshot {
            user_id: 1,
            option_id: symbol.into(),
            net_size: 0,
            avg_entry_x8: 0,
            realized_pnl_x8: 0,
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn contract_rules_violate_tick_and_step() {
        let spec = default_spec("TEST");
        let series = future_series("TEST");
        let pos = flat_position("TEST");
        let equity = 1_000_000_000i128;
        let err = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            spec.qty_step,
            spec.tick_size + 1,
            spec.min_price,
            false,
            equity,
        )
        .unwrap_err();
        assert_eq!(err, RiskError::TickSizeViolation);

        let mut step_spec = default_spec("TEST");
        step_spec.qty_step = 5;
        let err = RiskEngine::ensure_order_checks(
            &step_spec,
            &series,
            &pos,
            Side::Buy,
            step_spec.qty_step + 1,
            step_spec.tick_size,
            step_spec.min_price,
            false,
            equity,
        )
        .unwrap_err();
        assert_eq!(err, RiskError::QtyStepViolation);
    }

    #[test]
    fn contract_rules_price_band_and_limits() {
        let mut spec = default_spec("TEST");
        // Increase the minimum so we can test below-band prices while keeping positive ticks.
        spec.min_price = spec.tick_size * 2;
        let series = future_series("TEST");
        let pos = flat_position("TEST");
        let equity = 10_000_000_000i128;

        let below_band = spec.min_price - spec.tick_size;
        let err = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            spec.qty_step,
            below_band,
            spec.min_price,
            false,
            equity,
        )
        .unwrap_err();
        assert_eq!(err, RiskError::PriceBandViolation);

        let above_band = spec.max_price + spec.tick_size;
        let err = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            spec.qty_step,
            above_band,
            spec.min_price,
            false,
            equity,
        )
        .unwrap_err();
        assert_eq!(err, RiskError::PriceBandViolation);

        let mut pos_limit = pos.clone();
        pos_limit.net_size = spec.max_position_size;
        let err = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos_limit,
            Side::Buy,
            spec.qty_step,
            spec.min_price,
            spec.min_price,
            false,
            equity,
        )
        .unwrap_err();
        assert_eq!(err, RiskError::PositionLimitExceeded);

        let notional_busting_size =
            (spec.max_notional / spec.max_price as i128) as i64 + spec.qty_step;
        let err = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            notional_busting_size,
            spec.max_price,
            spec.max_price,
            false,
            equity,
        )
        .unwrap_err();
        assert_eq!(err, RiskError::NotionalLimitExceeded);
    }

    #[test]
    fn margin_validation_passes_and_fails() {
        let spec = default_spec("DEFAULT");
        let equity = 1_000_000_000i128; // 10 units with PRICE_SCALE 1e8
        let unrealized = 0;
        let price = spec.min_price as i128;
        let size = 1i128;
        assert!(RiskEngine::validate_margin(equity, unrealized, price * size, 0, &spec).is_ok());

        let required = (spec.max_notional as f64 * spec.initial_margin_ratio).ceil() as i128;
        assert!(matches!(
            RiskEngine::validate_margin(equity, unrealized, spec.max_notional, 0, &spec),
            Err(RiskError::InsufficientMargin)
        ));
        assert!(required > equity);
    }

    #[test]
    fn ensure_order_accepts_valid_order() {
        let spec = default_spec("TEST");
        let series = future_series("TEST");
        let pos = flat_position("TEST");
        let equity = 1_000_000_000_000i128;
        assert!(RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            spec.qty_step * 10,
            spec.min_price,
            spec.min_price,
            false,
            equity
        )
        .is_ok());
    }

    #[test]
    fn reduce_only_rejects_flat_for_market_and_limit() {
        let spec = default_spec("TEST");
        let series = future_series("TEST");
        let pos = flat_position("TEST");
        let equity = 1_000_000_000i128;
        let limit_price = spec.min_price;
        // Limit reduce-only from flat should fail.
        let res = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            spec.qty_step,
            limit_price,
            limit_price,
            true,
            equity,
        );
        assert!(matches!(res, Err(RiskError::ReduceOnlyFlat)));
        // Market-style reduce-only (limit price 0 uses mark) should also fail.
        let res_market = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Sell,
            spec.qty_step,
            0,
            limit_price,
            true,
            equity,
        );
        assert!(matches!(res_market, Err(RiskError::ReduceOnlyFlat)));
    }

    #[derive(Clone)]
    struct DummyProvider {
        mark: i64,
    }

    #[async_trait::async_trait]
    impl marketdata::MarketDataProvider for DummyProvider {
        fn subscribe_events(&self) -> broadcast::Receiver<shared::MarketEvent> {
            let (_tx, rx) = broadcast::channel(1);
            rx
        }

        fn subscribe_index(&self) -> broadcast::Receiver<marketdata::IndexPrice> {
            let (_tx, rx) = broadcast::channel(1);
            rx
        }

        async fn get_latest_price(
            &self,
            _symbol: &str,
        ) -> Result<marketdata::SpotPriceSample, marketdata::ProviderError> {
            Ok(marketdata::SpotPriceSample {
                exchange: "dummy".into(),
                bid: self.mark,
                ask: self.mark,
                ts_ns: 0,
            })
        }

        async fn get_snapshot(
            &self,
            symbol: &str,
        ) -> Result<marketdata::MarketSnapshot, marketdata::ProviderError> {
            Ok(marketdata::MarketSnapshot {
                symbol: symbol.to_string(),
                last_trade: None,
                quote: None,
                ts_ns: 0,
            })
        }

        async fn get_intraday_bars(
            &self,
            _symbol: &str,
            _from: DateTime<Utc>,
            _to: DateTime<Utc>,
            _resolution: &str,
        ) -> Result<Vec<marketdata::Bar>, marketdata::ProviderError> {
            Ok(Vec::new())
        }

        async fn backfill_from_flatfiles(
            &self,
            _date_range: std::ops::RangeInclusive<chrono::NaiveDate>,
            _symbols: &[String],
        ) -> Result<(), marketdata::ProviderError> {
            Ok(())
        }

        fn name(&self) -> &'static str {
            "dummy"
        }
    }

    #[tokio::test]
    async fn ensure_order_uses_mark_from_provider_for_margin() {
        let provider = Arc::new(DummyProvider { mark: 200_000_000 });
        let price_store = PriceStore::with_provider(provider);
        let mark = price_store
            .best_mark_px("TEST")
            .await
            .expect("mark from provider");
        let spec = default_spec("TEST");
        let series = future_series("TEST");
        let pos = flat_position("TEST");
        // margin requirement at 10% of notional; equity is intentionally low.
        let result = RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            spec.qty_step * 10,
            0,
            mark,
            false,
            100_000_000i128,
        );
        assert!(matches!(result, Err(RiskError::InsufficientMargin)));
    }

    #[test]
    fn funding_rate_and_payments() {
        let rate_pos = FundingEngine::compute_rate_bps(110_000_000, 100_000_000);
        assert!(rate_pos > 0);
        let rate_neg = FundingEngine::compute_rate_bps(90_000_000, 100_000_000);
        assert!(rate_neg < 0);
        let pay = FundingEngine::compute_payment(100_000_000, 10, rate_pos);
        assert!(pay > 0);
    }

    #[test]
    fn liquidation_maintenance_calc() {
        let spec = InstrumentRegistry::default().get("DEFAULT").unwrap();
        let maint = LiquidationEngine::maintenance_for(&spec, 100_000_000, 10);
        assert!(maint > 0);
    }

    #[test]
    fn account_health_states() {
        assert_eq!(
            LiquidationEngine::classify(1_000, 100),
            AccountHealth::Healthy
        );
        assert_eq!(
            LiquidationEngine::classify(150, 100),
            AccountHealth::MarginCall
        );
        assert_eq!(
            LiquidationEngine::classify(50, 100),
            AccountHealth::Liquidating
        );
        assert_eq!(
            LiquidationEngine::classify(-1, 100),
            AccountHealth::Bankrupt
        );
    }

    #[test]
    fn insurance_fund_covers_up_to_available() {
        let fund = Arc::new(RwLock::new(100));
        let covered = LiquidationEngine::cover_bankruptcy(&fund, 150);
        assert_eq!(covered, 100);
        assert_eq!(*fund.read(), 0);
        let covered_zero = LiquidationEngine::cover_bankruptcy(&fund, 50);
        assert_eq!(covered_zero, 0);
    }

    #[test]
    fn funding_zero_and_symmetric() {
        let mark = 100_000_000i128;
        let rate_zero = FundingEngine::compute_rate_bps(mark, mark);
        assert_eq!(rate_zero, 0);
        let rate = 100; // 1%
        let long_pay = FundingEngine::compute_payment(mark, 10, rate);
        let short_pay = FundingEngine::compute_payment(mark, -10, rate);
        assert_eq!(long_pay, -short_pay);
        let bigger_short = FundingEngine::compute_payment(mark, -20, rate);
        assert!(bigger_short.abs() > short_pay.abs());
    }

    #[test]
    fn funding_two_accounts_conserves_value() {
        let mark = 100_000_000i128;
        let index = 95_000_000i128;
        let rate = FundingEngine::compute_rate_bps(mark, index);
        assert!(rate > 0);
        let long_size = 10;
        let short_size = -long_size;
        let long_pay = FundingEngine::compute_payment(mark, long_size, rate);
        let short_pay = FundingEngine::compute_payment(mark, short_size, rate);
        assert_eq!(long_pay, -short_pay);
        assert!(long_pay > 0); // longs pay when mark > index
    }

    #[test]
    fn funding_rate_clamps_extreme_moves() {
        let huge_spike = FundingEngine::compute_rate_bps(1_000_000_000, 1);
        assert_eq!(huge_spike, 500);
        let crash = FundingEngine::compute_rate_bps(1, 1_000_000_000);
        assert_eq!(crash, -500);
    }

    #[test]
    fn funding_rate_zero_when_index_missing() {
        let zero_rate = FundingEngine::compute_rate_bps(100, 0);
        assert_eq!(zero_rate, 0);
    }

    #[test]
    fn liquidation_health_recovers_after_flatten() {
        let spec = default_spec("DEFAULT");
        let mark = 100_000_000i128;
        let maint = LiquidationEngine::maintenance_for(&spec, mark, 10);
        let equity = maint - 1;
        assert_eq!(
            LiquidationEngine::classify(equity, maint),
            AccountHealth::Liquidating
        );
        // After flattening positions maintenance drops to zero and equity is healthy again.
        assert_eq!(
            LiquidationEngine::classify(equity, 0),
            AccountHealth::Healthy
        );
    }

    #[tokio::test]
    async fn golden_path_risk_fill_funding_liq_consistent() {
        let db = Database {
            pool: PgPoolOptions::new()
                .max_connections(1)
                .connect_lazy("postgres://user:pass@localhost/db")
                .expect("lazy connect"),
        };
        let (trade_tx, _) = broadcast::channel(1);
        let (book_tx, _) = broadcast::channel(1);
        let (user_tx, _) = broadcast::channel(1);
        let (action_tx, _rx) = mpsc::channel(1);
        let matcher = MatchingEngine::new(db, trade_tx, book_tx, user_tx, action_tx);

        let spec = default_spec("TEST");
        let series = future_series("TEST");
        let mut pos = flat_position("TEST");
        let equity = 1_000_000_000i128;
        let limit_price = spec.min_price;
        let mark = spec.min_price + spec.tick_size;

        // Risk checks pass for a normal buy that opens a position.
        RiskEngine::ensure_order_checks(
            &spec,
            &series,
            &pos,
            Side::Buy,
            spec.qty_step * 2,
            limit_price,
            mark,
            false,
            equity,
        )
        .expect("risk ok");

        pos = matcher
            .apply_fill_in_memory(pos, Side::Buy, limit_price, spec.qty_step * 2)
            .expect("fill");
        assert_eq!(pos.net_size, spec.qty_step * 2);
        assert_eq!(pos.avg_entry_x8, limit_price);

        // Mark up move gives unrealized PnL, funding charges longs, and account stays healthy.
        let unrealized = (pos.net_size as i128) * (mark as i128 - pos.avg_entry_x8 as i128);
        let rate = FundingEngine::compute_rate_bps(mark as i128, limit_price as i128);
        let payment = FundingEngine::compute_payment(mark as i128, pos.net_size, rate);
        assert!(payment > 0);
        assert_eq!(
            FundingEngine::compute_payment(mark as i128, -pos.net_size, rate),
            -payment
        );
        let equity_after = equity + unrealized - payment;
        let maintenance = LiquidationEngine::maintenance_for(&spec, mark as i128, pos.net_size);
        assert_eq!(
            LiquidationEngine::classify(equity_after, maintenance),
            AccountHealth::Healthy
        );
    }
}
