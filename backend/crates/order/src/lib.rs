use matcher::{CancelAllResult, LimitOrder, OrderType, SubmitResult, Tif};
use serde::{Deserialize, Serialize};
use shared::{now_ns, AppError, Result, Side};
use shared_book::Side as BookSide;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    pub max_qty: i64,
    pub max_notional: i128,
    /// Optional price band in basis points around a reference price.
    pub price_band_bps: Option<u32>,
    /// Minimum price increment.
    pub tick_size: i64,
    /// Minimum quantity step.
    pub qty_step: i64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_qty: 1_000_000,
            max_notional: 100_000_000_000,
            price_band_bps: Some(5_000), // +/- 50%
            tick_size: 1,
            qty_step: 1,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIntent {
    pub side: Side,
    pub qty: i64,
    pub price: Option<i64>,
    pub tif: Option<Tif>,
    pub order_type: Option<OrderType>,
    pub client_id: u64,
    pub reference_price: Option<i64>,
    pub tp: Option<i64>,
    pub sl: Option<i64>,
    pub trader: Option<u64>,
    pub reduce_only: bool,
}

#[derive(Clone)]
pub struct RiskEngine {
    cfg: RiskConfig,
}

impl RiskEngine {
    pub fn new(cfg: RiskConfig) -> Self {
        Self { cfg }
    }

    pub fn validate(&self, intent: &OrderIntent) -> Result<LimitOrder> {
        if intent.qty <= 0 {
            return Err(AppError::Message("qty must be positive".into()));
        }
        if intent.qty % self.cfg.qty_step != 0 {
            return Err(AppError::Message("qty not on step".into()));
        }
        if intent.qty.abs() > self.cfg.max_qty {
            return Err(AppError::Message("qty above limit".into()));
        }
        let order_type = intent.order_type.unwrap_or(OrderType::Limit);
        let tif = intent.tif.unwrap_or(Tif::Gtc);
        let price = match order_type {
            OrderType::Limit => intent
                .price
                .filter(|p| *p > 0)
                .ok_or_else(|| AppError::Message("limit orders require positive price".into()))?,
            OrderType::Market => intent.price.unwrap_or(0),
        };
        if order_type == OrderType::Limit && price % self.cfg.tick_size != 0 {
            return Err(AppError::Message("price not on tick".into()));
        }
        if let Some(band_bps) = self.cfg.price_band_bps {
            if let Some(reference) = intent.reference_price {
                let upper = reference + (reference * band_bps as i64) / 10_000;
                let lower = reference - (reference * band_bps as i64) / 10_000;
                if order_type == OrderType::Limit && (price > upper || price < lower) {
                    return Err(AppError::Message("price outside band".into()));
                }
            }
        }
        if order_type == OrderType::Limit {
            let notional = (price as i128).saturating_mul(intent.qty as i128).abs();
            if notional > self.cfg.max_notional {
                return Err(AppError::Message("notional above limit".into()));
            }
        }
        Ok(LimitOrder {
            side: to_book_side(intent.side.clone()),
            price,
            qty: intent.qty,
            order_type,
            tif,
            client_id: intent.client_id,
            trader: intent.trader.unwrap_or(intent.client_id),
            tp: intent.tp,
            sl: intent.sl,
            reduce_only: intent.reduce_only,
        })
    }
}

/// Bridge between gateway and matcher with risk checks.
#[derive(Clone)]
pub struct OrderService {
    matcher: matcher::MatcherHandle,
    risk: RiskEngine,
}

impl OrderService {
    pub fn new(matcher: matcher::MatcherHandle, risk: RiskConfig) -> Self {
        Self {
            matcher,
            risk: RiskEngine::new(risk),
        }
    }

    pub async fn submit(&self, intent: OrderIntent) -> Result<SubmitResult> {
        let order = self.risk.validate(&intent)?;
        self.matcher
            .submit(order)
            .await
            .map_err(|e| AppError::Message(e.to_string()))
    }

    pub async fn cancel(&self, order_id: u64) -> Result<matcher::OrderAck> {
        self.matcher
            .cancel(order_id)
            .await
            .map_err(|e| AppError::Message(e.to_string()))
    }

    pub async fn replace(&self, order_id: u64, intent: OrderIntent) -> Result<SubmitResult> {
        let mut order = self.risk.validate(&intent)?;
        // keep original client id
        order.client_id = intent.client_id;
        self.matcher
            .replace(order_id, order)
            .await
            .map_err(|e| AppError::Message(e.to_string()))
    }

    pub async fn cancel_all(&self) -> Result<CancelAllResult> {
        self.matcher
            .cancel_all()
            .await
            .map_err(|e| AppError::Message(e.to_string()))
    }
}

fn to_book_side(side: Side) -> BookSide {
    match side {
        Side::Bid => BookSide::Bid,
        Side::Ask => BookSide::Ask,
    }
}

pub fn new_client_id() -> u64 {
    // fit into u64 for matcher compatibility
    (shared::IdGen::new().next() & u64::MAX as u128) as u64
}

pub fn ts_now() -> u64 {
    now_ns()
}

/// Convenience for building intents from simple inputs.
pub fn build_intent(
    side_raw: &str,
    qty: i64,
    price: Option<i64>,
    tif_raw: Option<&str>,
    order_type_raw: Option<&str>,
    client_id: u64,
    reference_price: Option<i64>,
) -> Result<OrderIntent> {
    let side = match side_raw.to_ascii_lowercase().as_str() {
        "ask" | "sell" => Side::Ask,
        "bid" | "buy" => Side::Bid,
        other => return Err(AppError::Message(format!("invalid side '{other}'"))),
    };
    let tif = match tif_raw.unwrap_or("gtc").to_ascii_lowercase().as_str() {
        "gtc" | "" => Some(Tif::Gtc),
        "ioc" => Some(Tif::Ioc),
        "fok" => Some(Tif::Fok),
        other => return Err(AppError::Message(format!("invalid tif '{other}'"))),
    };
    let order_type = match order_type_raw
        .unwrap_or("limit")
        .to_ascii_lowercase()
        .as_str()
    {
        "limit" | "" => Some(OrderType::Limit),
        "market" => Some(OrderType::Market),
        other => return Err(AppError::Message(format!("invalid order_type '{other}'"))),
    };
    Ok(OrderIntent {
        side,
        qty,
        price,
        tif,
        order_type,
        client_id,
        reference_price,
        tp: None,
        sl: None,
        trader: None,
        reduce_only: false,
    })
}

pub fn map_exec(ev: &matcher::ExecEvent) -> shared::Exec {
    shared::Exec {
        order_id: ev.order_id,
        client_id: ev.client_id,
        side: match ev.side {
            shared_book::Side::Bid => Side::Bid,
            shared_book::Side::Ask => Side::Ask,
        },
        qty: ev.qty,
        price: ev.price,
        ts_ns: ev.ts_ns,
        seq: ev.seq,
    }
}

pub fn map_ack(ack: &matcher::OrderAck, client_id: u64) -> shared::OrderAck {
    shared::OrderAck {
        order_id: ack.order_id,
        client_id,
        accepted: ack.accepted,
        reason: ack.reason.map(|r| format!("{r:?}")),
        ts_ns: ts_now(),
    }
}
