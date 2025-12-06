use anyhow::{anyhow, Result};
use crc32fast::Hasher;
use serde::{Deserialize, Serialize};

pub const HEADER_LEN: usize = 16; // type (u16) + len (u16) + seq (u64) + crc (u32)
pub const PROTOCOL_VERSION: u16 = 1;

// Fixed-width order-entry protocol payload sizes (bytes).
pub const ORDER_CMD_LEN: usize = 32;
pub const ORDER_ACK_LEN: usize = 24;
pub const EXEC_EVENT_LEN: usize = 48;

pub const CONTROL_ORDER_LEN: usize = 24; // version + kind + flags + side + pad + price + qty
pub const CONTROL_ERROR_LEN: usize = 16; // version + kind + flags + code + detail + seq
pub const CONTROL_RESYNC_LEN: usize = 16; // version + kind + flags + code + detail + seq

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u16)]
pub enum MsgType {
    Snapshot = 1,
    Delta = 2,
    Control = 3,
    OrderAck = 4,
    Exec = 5,
    OrderCmd = 6,
}

impl MsgType {
    pub fn from_u16(v: u16) -> Result<Self> {
        match v {
            1 => Ok(MsgType::Snapshot),
            2 => Ok(MsgType::Delta),
            3 => Ok(MsgType::Control),
            4 => Ok(MsgType::OrderAck),
            5 => Ok(MsgType::Exec),
            6 => Ok(MsgType::OrderCmd),
            other => Err(anyhow!("unknown msg type {}", other)),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct FrameHeader {
    pub msg_type: MsgType,
    pub len: u16,
    pub seq: u64,
    pub crc: u32,
}

impl FrameHeader {
    pub fn encode_into(&self, buf: &mut [u8]) -> Result<()> {
        if buf.len() < HEADER_LEN {
            return Err(anyhow!("buffer too small for header"));
        }
        buf[0..2].copy_from_slice(&(self.msg_type as u16).to_le_bytes());
        buf[2..4].copy_from_slice(&self.len.to_le_bytes());
        buf[4..12].copy_from_slice(&self.seq.to_le_bytes());
        buf[12..16].copy_from_slice(&self.crc.to_le_bytes());
        Ok(())
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        if buf.len() < HEADER_LEN {
            return Err(anyhow!("buffer too small for header"));
        }
        let msg_type = u16::from_le_bytes([buf[0], buf[1]]);
        let len = u16::from_le_bytes([buf[2], buf[3]]);
        let seq = u64::from_le_bytes(buf[4..12].try_into()?);
        let crc = u32::from_le_bytes(buf[12..16].try_into()?);
        Ok(FrameHeader {
            msg_type: MsgType::from_u16(msg_type)?,
            len,
            seq,
            crc,
        })
    }
}

pub fn compute_crc(data: &[u8]) -> u32 {
    let mut h = Hasher::new();
    h.update(data);
    h.finalize()
}

/// Encode a frame with header and CRC.
pub fn encode_frame(msg_type: MsgType, seq: u64, body: &[u8]) -> Vec<u8> {
    let mut buf = vec![0u8; HEADER_LEN + body.len()];
    let crc = compute_crc(body);
    let header = FrameHeader {
        msg_type,
        len: body.len() as u16,
        seq,
        crc,
    };
    header
        .encode_into(&mut buf[..HEADER_LEN])
        .expect("header encode");
    buf[HEADER_LEN..].copy_from_slice(body);
    buf[12..16].copy_from_slice(&crc.to_le_bytes());
    buf
}

/// Decode a raw frame buffer, verifying header length and CRC.
/// Returns the parsed header and a slice to the body.
pub fn parse_frame(buf: &[u8]) -> Result<(FrameHeader, &[u8])> {
    if buf.len() < HEADER_LEN {
        return Err(anyhow!("buffer too small for header"));
    }
    let header = FrameHeader::decode(&buf[..HEADER_LEN])?;
    let body_len = header.len as usize;
    if buf.len() < HEADER_LEN + body_len {
        return Err(anyhow!(
            "frame body length mismatch: expected {} bytes, have {}",
            body_len,
            buf.len().saturating_sub(HEADER_LEN)
        ));
    }
    let body = &buf[HEADER_LEN..HEADER_LEN + body_len];
    let crc = compute_crc(body);
    if crc != header.crc {
        return Err(anyhow!("crc mismatch"));
    }
    Ok((header, body))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum ControlKind {
    Order = 1,
    Error = 2,
    Resync = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u16)]
pub enum ControlError {
    UnsupportedVersion = 1,
    CrcFailure = 2,
    GapDetected = 3,
    InvalidLength = 4,
    InvalidType = 5,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlOrder {
    pub version: u16,
    pub side: Side,
    pub price: i64,
    pub qty: i64,
}

pub fn decode_control_order(body: &[u8]) -> Result<ControlOrder> {
    if body.len() < CONTROL_ORDER_LEN {
        return Err(anyhow!("control order body too short: {}", body.len()));
    }
    let version = u16::from_le_bytes(body[0..2].try_into()?);
    let kind = body[2];
    if kind != ControlKind::Order as u8 {
        return Err(anyhow!("unexpected control kind {}", kind));
    }
    let side = match body[4] {
        0 => Side::Bid,
        1 => Side::Ask,
        other => return Err(anyhow!("invalid side {}", other)),
    };
    let price = i64::from_le_bytes(body[8..16].try_into()?);
    let qty = i64::from_le_bytes(body[16..24].try_into()?);
    Ok(ControlOrder {
        version,
        side,
        price,
        qty,
    })
}

pub fn encode_control_error(seq: u64, code: ControlError, detail: u16) -> Vec<u8> {
    let mut body = vec![0u8; CONTROL_ERROR_LEN];
    body[0..2].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    body[2] = ControlKind::Error as u8;
    body[3] = 0;
    body[4..6].copy_from_slice(&(code as u16).to_le_bytes());
    body[6..8].copy_from_slice(&detail.to_le_bytes());
    body[8..16].copy_from_slice(&seq.to_le_bytes());
    encode_frame(MsgType::Control, seq, &body)
}

pub fn encode_control_resync(seq: u64, code: ControlError, expected_next: u64) -> Vec<u8> {
    let mut body = vec![0u8; CONTROL_RESYNC_LEN];
    body[0..2].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    body[2] = ControlKind::Resync as u8;
    body[3] = 0;
    body[4..6].copy_from_slice(&(code as u16).to_le_bytes());
    body[6..8].copy_from_slice(&0u16.to_le_bytes()); // reserved detail
    body[8..16].copy_from_slice(&expected_next.to_le_bytes());
    encode_frame(MsgType::Control, seq, &body)
}

// ---- Order entry wire protocol -----------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OrderCmdKind {
    Submit = 1,
    Cancel = 2,
    Replace = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WireOrderType {
    Limit = 1,
    Market = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WireTif {
    Gtc = 1,
    Ioc = 2,
    Fok = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum AckCode {
    Ok = 0,
    CommandQueueFull = 1,
    DeltaQueueFull = 2,
    InvalidQty = 3,
    Risk = 4,
    PersistenceFailed = 5,
    InsufficientLiquidity = 6,
    UnsupportedVersion = 7,
    InvalidKind = 8,
    InvalidLength = 9,
    InvalidType = 10,
    InvalidPrice = 11,
    PriceGuard = 12,
    ReduceOnly = 13,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderCommand {
    pub version: u16,
    pub kind: OrderCmdKind,
    pub flags: u8,
    pub tif: WireTif,
    pub order_type: WireOrderType,
    pub side: Side,
    pub order_id: u64, // for cancel/replace; 0 for submit
    pub price: i64,
    pub qty: i64,
}

pub fn decode_order_command(body: &[u8]) -> Result<OrderCommand> {
    if body.len() < ORDER_CMD_LEN {
        return Err(anyhow!("order cmd body too short: {}", body.len()));
    }
    let version = u16::from_le_bytes(body[0..2].try_into()?);
    let kind_raw = body[2];
    let flags = body[3];
    let tif = match body[4] {
        1 => WireTif::Gtc,
        2 => WireTif::Ioc,
        3 => WireTif::Fok,
        other => return Err(anyhow!("invalid tif {}", other)),
    };
    let order_type = match body[5] {
        1 => WireOrderType::Limit,
        2 => WireOrderType::Market,
        other => return Err(anyhow!("invalid order type {}", other)),
    };
    let side = match body[6] {
        0 => Side::Bid,
        1 => Side::Ask,
        other => return Err(anyhow!("invalid side {}", other)),
    };
    let kind = match kind_raw {
        1 => OrderCmdKind::Submit,
        2 => OrderCmdKind::Cancel,
        3 => OrderCmdKind::Replace,
        other => return Err(anyhow!("invalid order cmd kind {}", other)),
    };
    let order_id = u64::from_le_bytes(body[8..16].try_into()?);
    let price = i64::from_le_bytes(body[16..24].try_into()?);
    let qty = i64::from_le_bytes(body[24..32].try_into()?);
    Ok(OrderCommand {
        version,
        kind,
        flags,
        tif,
        order_type,
        side,
        order_id,
        price,
        qty,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderAckWire {
    pub accepted: bool,
    pub code: AckCode,
    pub order_id: u64,
    pub detail: u64,
}

pub fn encode_order_ack(seq: u64, ack: &OrderAckWire) -> Vec<u8> {
    let mut body = [0u8; ORDER_ACK_LEN];
    body[0..2].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    let flags: u16 = if ack.accepted { 1 } else { 0 };
    body[2..4].copy_from_slice(&flags.to_le_bytes());
    body[4..6].copy_from_slice(&(ack.code as u16).to_le_bytes());
    body[6..8].copy_from_slice(&0u16.to_le_bytes()); // reserved
    body[8..16].copy_from_slice(&ack.order_id.to_le_bytes());
    body[16..24].copy_from_slice(&ack.detail.to_le_bytes());
    encode_frame(MsgType::OrderAck, seq, &body)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecWire {
    pub side: Side,
    pub order_type: WireOrderType,
    pub tif: WireTif,
    pub order_id: u64,
    pub client_id: u64,
    pub price: i64,
    pub qty: i64,
    pub ts_ns: u64,
    pub seq: u64,
}

pub fn encode_exec(exec: &ExecWire) -> Vec<u8> {
    let mut body = [0u8; EXEC_EVENT_LEN];
    body[0..2].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    body[2] = match exec.side {
        Side::Bid => 0,
        Side::Ask => 1,
    };
    body[3] = exec.order_type as u8;
    body[4] = exec.tif as u8;
    body[5] = 0; // reserved
    body[6..8].copy_from_slice(&0u16.to_le_bytes()); // reserved/padding
    body[8..16].copy_from_slice(&exec.order_id.to_le_bytes());
    body[16..24].copy_from_slice(&exec.client_id.to_le_bytes());
    body[24..32].copy_from_slice(&exec.price.to_le_bytes());
    body[32..40].copy_from_slice(&exec.qty.to_le_bytes());
    body[40..48].copy_from_slice(&exec.ts_ns.to_le_bytes());
    encode_frame(MsgType::Exec, exec.seq, &body)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Bid,
    Ask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: i64,
    pub qty: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub seq: u64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookDelta {
    pub side: Side,
    pub price: i64,
    pub qty: i64,
    pub seq: u64,
    pub ts_ns: u64,
}

#[derive(Debug, Clone, Default)]
pub struct BookSide {
    pub prices: Vec<i64>,
    pub qtys: Vec<i64>,
}

impl BookSide {
    pub fn upsert(&mut self, price: i64, qty: i64) {
        match self.prices.binary_search(&price) {
            Ok(idx) => {
                if qty == 0 {
                    self.prices.remove(idx);
                    self.qtys.remove(idx);
                } else {
                    self.qtys[idx] = qty;
                }
            }
            Err(idx) => {
                if qty > 0 {
                    self.prices.insert(idx, price);
                    self.qtys.insert(idx, qty);
                }
            }
        }
    }

    pub fn len(&self) -> usize {
        self.prices.len()
    }

    pub fn is_empty(&self) -> bool {
        self.prices.is_empty()
    }

    pub fn level(&self, idx: usize) -> Option<PriceLevel> {
        self.prices.get(idx).and_then(|p| {
            self.qtys
                .get(idx)
                .map(|q| PriceLevel { price: *p, qty: *q })
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct OrderBook {
    pub symbol: String,
    pub bids: BookSide,
    pub asks: BookSide,
    pub seq: u64,
    pub ts_ns: u64,
}

impl OrderBook {
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            bids: BookSide::default(),
            asks: BookSide::default(),
            seq: 0,
            ts_ns: 0,
        }
    }

    pub fn apply_snapshot(&mut self, snap: BookSnapshot) {
        self.bids = Self::build_side(true, &snap.bids);
        self.asks = Self::build_side(false, &snap.asks);
        self.seq = snap.seq;
        self.ts_ns = snap.ts_ns;
    }

    pub fn apply_delta(&mut self, d: &BookDelta) -> bool {
        if d.seq <= self.seq {
            return false;
        }
        match d.side {
            Side::Bid => self.bids.upsert(d.price, d.qty),
            Side::Ask => self.asks.upsert(d.price, d.qty),
        }
        self.seq = d.seq;
        self.ts_ns = d.ts_ns;
        true
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        if self.bids.prices.is_empty() {
            None
        } else {
            let idx = self.bids.prices.len() - 1;
            self.bids.level(idx)
        }
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks.level(0)
    }

    fn build_side(desc: bool, levels: &[PriceLevel]) -> BookSide {
        let mut sorted = levels.to_vec();
        if desc {
            sorted.sort_by(|a, b| b.price.cmp(&a.price));
        } else {
            sorted.sort_by(|a, b| a.price.cmp(&b.price));
        }
        let mut prices = Vec::with_capacity(sorted.len());
        let mut qtys = Vec::with_capacity(sorted.len());
        for lvl in sorted {
            prices.push(lvl.price);
            qtys.push(lvl.qty);
        }
        BookSide { prices, qtys }
    }
}

#[derive(Debug, Default)]
pub struct MergeEngine {
    pub book: OrderBook,
}

impl MergeEngine {
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            book: OrderBook::new(symbol),
        }
    }

    pub fn ingest_snapshot(&mut self, snap: BookSnapshot) {
        self.book.apply_snapshot(snap);
    }

    pub fn apply_deltas(&mut self, deltas: &[BookDelta]) -> usize {
        let mut applied = 0;
        for d in deltas {
            if self.book.apply_delta(d) {
                applied += 1;
            }
        }
        applied
    }
}

#[cfg(feature = "wasm")]
mod wasm_api {
    use super::*;
    use wasm_bindgen::prelude::*;

    #[wasm_bindgen]
    pub struct WasmBook {
        engine: MergeEngine,
    }

    #[wasm_bindgen]
    impl WasmBook {
        #[wasm_bindgen(constructor)]
        pub fn new(symbol: String) -> WasmBook {
            WasmBook {
                engine: MergeEngine::new(symbol),
            }
        }

        #[wasm_bindgen]
        pub fn apply_snapshot(&mut self, bids: Box<[i64]>, asks: Box<[i64]>, seq: u64, ts_ns: u64) {
            let bid_levels = bids
                .chunks_exact(2)
                .map(|c| PriceLevel {
                    price: c[0],
                    qty: c[1],
                })
                .collect::<Vec<_>>();
            let ask_levels = asks
                .chunks_exact(2)
                .map(|c| PriceLevel {
                    price: c[0],
                    qty: c[1],
                })
                .collect::<Vec<_>>();
            self.engine.book.apply_snapshot(BookSnapshot {
                bids: bid_levels,
                asks: ask_levels,
                seq,
                ts_ns,
            });
        }

        #[wasm_bindgen]
        pub fn apply_delta(&mut self, side: u8, price: i64, qty: i64, seq: u64, ts_ns: u64) {
            let side = if side == 0 { Side::Bid } else { Side::Ask };
            let _ = self.engine.book.apply_delta(&BookDelta {
                side,
                price,
                qty,
                seq,
                ts_ns,
            });
        }

        #[wasm_bindgen]
        pub fn best_bid(&self) -> Option<Box<[i64]>> {
            self.engine
                .book
                .best_bid()
                .map(|lvl| vec![lvl.price, lvl.qty].into_boxed_slice())
        }

        #[wasm_bindgen]
        pub fn best_ask(&self) -> Option<Box<[i64]>> {
            self.engine
                .book
                .best_ask()
                .map(|lvl| vec![lvl.price, lvl.qty].into_boxed_slice())
        }

        #[wasm_bindgen]
        pub fn top_bids(&self, depth: usize) -> Box<[i64]> {
            collect_side(&self.engine.book.bids, true, depth)
        }

        #[wasm_bindgen]
        pub fn top_asks(&self, depth: usize) -> Box<[i64]> {
            collect_side(&self.engine.book.asks, false, depth)
        }
    }

    fn collect_side(side: &BookSide, desc: bool, depth: usize) -> Box<[i64]> {
        let mut out: Vec<i64> = Vec::with_capacity(depth * 2);
        if desc {
            for idx in (0..side.len()).rev().take(depth) {
                if let Some(lvl) = side.level(idx) {
                    out.push(lvl.price);
                    out.push(lvl.qty);
                }
            }
        } else {
            for idx in 0..side.len().min(depth) {
                if let Some(lvl) = side.level(idx) {
                    out.push(lvl.price);
                    out.push(lvl.qty);
                }
            }
        }
        out.into_boxed_slice()
    }
}
