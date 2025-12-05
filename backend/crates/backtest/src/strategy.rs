use anyhow::{anyhow, Result};
use matcher::{OrderType, Tif};
use serde::{Deserialize, Serialize};
use wasmtime::{
    Config, Engine, Instance, Linker, Module, ResourceLimiter, Store, StoreLimits,
    StoreLimitsBuilder,
};
use wasmtime_wasi::{sync::WasiCtxBuilder, WasiCtx};

use crate::{PositionState, SimEngine};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub symbol: String,
    pub side: shared::Side,
    pub qty: i64,
    pub price: Option<i64>,
    pub tif: Tif,
    pub order_type: OrderType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyContextView {
    pub now_ns: u64,
    pub positions: Vec<(String, PositionState)>,
}

pub trait Strategy: Send {
    fn on_init(&mut self, _ctx: &StrategyContextView) -> Result<Vec<OrderRequest>> {
        Ok(Vec::new())
    }
    fn on_bar(
        &mut self,
        _ctx: &StrategyContextView,
        _bar: &marketdata::BarRecord,
    ) -> Result<Vec<OrderRequest>> {
        Ok(Vec::new())
    }
    fn on_tick(
        &mut self,
        _ctx: &StrategyContextView,
        _trade: &marketdata::TradeRecord,
    ) -> Result<Vec<OrderRequest>> {
        Ok(Vec::new())
    }
}

pub struct NativeStrategy {
    inner: Box<dyn Strategy>,
}

impl NativeStrategy {
    pub fn new(inner: Box<dyn Strategy>) -> Self {
        Self { inner }
    }

    pub fn handle_bar(
        &mut self,
        engine: &SimEngine,
        bar: &marketdata::BarRecord,
    ) -> Result<Vec<OrderRequest>> {
        let ctx = StrategyContextView {
            now_ns: engine.clock().now(),
            positions: engine.positions(),
        };
        self.inner.on_bar(&ctx, bar)
    }
}

struct WasmState {
    ctx: WasiCtx,
    limits: StoreLimits,
}

pub struct WasmStrategy {
    store: Store<WasmState>,
    instance: Instance,
    memory: wasmtime::Memory,
    on_bar: Option<wasmtime::TypedFunc<(i32, i32), i32>>,
    limits: StrategyLimits,
    fuel_left: u64,
}

#[derive(Debug, Clone)]
pub struct StrategyLimits {
    pub max_memory: usize,
    pub max_fuel: u64,
}

impl Default for StrategyLimits {
    fn default() -> Self {
        Self {
            max_memory: 16 * 1024 * 1024,
            max_fuel: 50_000_000,
        }
    }
}

impl WasmStrategy {
    pub fn new(bytes: &[u8], limits: StrategyLimits) -> Result<Self> {
        let mut config = Config::new();
        config.wasm_memory64(false);
        let engine = Engine::new(&config)?;
        let module = Module::new(&engine, bytes)?;
        let mut linker = Linker::new(&engine);
        wasmtime_wasi::sync::add_to_linker(&mut linker, |s: &mut WasmState| &mut s.ctx)?;
        let wasi = WasiCtxBuilder::new()
            .inherit_stdout()
            .inherit_stderr()
            .build();
        let limits_clone = limits.clone();
        let store_limits = StoreLimitsBuilder::new()
            .memory_size(limits_clone.max_memory)
            .instances(10)
            .tables(10)
            .build();
        let mut store = Store::new(
            &engine,
            WasmState {
                ctx: wasi,
                limits: store_limits,
            },
        );
        store.limiter(|state| &mut state.limits as &mut dyn ResourceLimiter);
        let instance = linker.instantiate(&mut store, &module)?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| anyhow!("wasm module missing memory export"))?;
        let on_bar = instance
            .get_typed_func::<(i32, i32), i32>(&mut store, "on_bar")
            .ok();
        let fuel_left = limits.max_fuel;
        Ok(Self {
            store,
            instance,
            memory,
            on_bar,
            limits,
            fuel_left,
        })
    }

    pub fn handle_bar(
        &mut self,
        ctx: &StrategyContextView,
        bar: &marketdata::BarRecord,
    ) -> Result<Vec<OrderRequest>> {
        let Some(on_bar) = self.on_bar.clone() else {
            return Ok(Vec::new());
        };
        let payload = serde_json::to_vec(&(ctx, bar))?;
        let len = payload.len() as i32;
        let ptr = self.write_bytes(&payload)?;
        let resp_ptr = on_bar.call(&mut self.store, (ptr, len))?;
        let resp = self.read_string(resp_ptr)?;
        let orders: Vec<OrderRequest> = serde_json::from_str(&resp)?;
        Ok(orders)
    }

    fn write_bytes(&mut self, data: &[u8]) -> Result<i32> {
        let len = data.len() as i32;
        let ptr = self
            .instance
            .get_typed_func::<i32, i32>(&mut self.store, "alloc")
            .map_err(|_| anyhow!("alloc function missing"))?
            .call(&mut self.store, len)?;
        let view = self.memory.data_mut(&mut self.store);
        let start = ptr as usize;
        let end = start + len as usize;
        view.get_mut(start..end)
            .ok_or_else(|| anyhow!("alloc returned out-of-range pointer"))?
            .copy_from_slice(data);
        Ok(ptr)
    }

    fn read_string(&mut self, ptr: i32) -> Result<String> {
        let len_func = self
            .instance
            .get_typed_func::<i32, i32>(&mut self.store, "len")
            .map_err(|_| anyhow!("len function missing"))?;
        let len = len_func.call(&mut self.store, ptr)?;
        let view = self.memory.data(&self.store);
        let start = ptr as usize;
        let end = start + len as usize;
        let bytes = view
            .get(start..end)
            .ok_or_else(|| anyhow!("returned slice out of range"))?;
        Ok(std::str::from_utf8(bytes)?.to_string())
    }
}
